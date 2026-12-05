//! Sample-writer worker: drains the poll-result channel, persists samples,
//! and updates the in-memory snapshot.

use parking_lot::Mutex;
use rusqlite::Connection;
use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

use crate::engine::registry::SampleBatch;
use crate::engine::snapshot::Snapshot;
use crate::health::CollectorHealth;
use crate::types::*;

/// A batch that takes longer than this to write is reported.
const SLOW_BATCH: Duration = Duration::from_secs(2);
/// At most one slow-batch report per this interval.
const SLOW_REPORT_EVERY: Duration = Duration::from_secs(60);

/// One `read_span` row per read layout, reused by every cycle that reads it.
///
/// A row per cycle grew the table to tens of millions of rows in the field,
/// all copies of a handful of layouts. Keyed by (PLC, poll group, DB, offset,
/// length); the row is checked before reuse, since retention deletes a span
/// once no sample refers to it. The check covers the whole layout, not just
/// the id: SQLite hands a deleted top id out again, and an id cached by a
/// batch that rolled back may never have been written.
#[derive(Default)]
pub(crate) struct SpanIds(HashMap<(i64, i64, i64, i64, i64), i64>);

impl SpanIds {
    fn id_for(
        &mut self,
        conn: &Connection,
        key: (i64, i64, i64, i64, i64),
    ) -> rusqlite::Result<i64> {
        let (plc_id, poll_group_id, db_num, byte_offset, byte_len) = key;
        if let Some(&id) = self.0.get(&key) {
            let exists = conn
                .prepare_cached(
                    "SELECT 1 FROM read_span WHERE id = ?1 AND plc_id = ?2
                     AND poll_group_id = ?3 AND db_num = ?4 AND byte_offset = ?5
                     AND byte_len = ?6",
                )?
                .exists(rusqlite::params![
                    id,
                    plc_id,
                    poll_group_id,
                    db_num,
                    byte_offset,
                    byte_len
                ])?;
            if exists {
                return Ok(id);
            }
        }
        conn.prepare_cached(
            "INSERT INTO read_span (plc_id, poll_group_id, db_num, byte_offset, byte_len, active)
             VALUES (?1, ?2, ?3, ?4, ?5, 1)",
        )?
        .execute(rusqlite::params![
            plc_id,
            poll_group_id,
            db_num,
            byte_offset,
            byte_len
        ])?;
        let id = conn.last_insert_rowid();
        self.0.insert(key, id);
        Ok(id)
    }
}

fn write_samples(
    conn: &Connection,
    spans: &mut SpanIds,
    batch: &SampleBatch,
) -> Result<(), anyhow::Error> {
    // Retention runs on a separate connection. Keep the cycle, spans, samples,
    // rollups and events atomic so orphan-span cleanup cannot observe the
    // interval after a span insert but before its sample insert, nor delete a
    // reused span between its check and the samples that refer to it.
    let tx = conn.unchecked_transaction()?;
    let result = write_samples_inner(&tx, spans, batch);
    match result {
        Ok(()) => {
            tx.commit()?;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

fn write_samples_inner(
    conn: &Connection,
    spans: &mut SpanIds,
    batch: &SampleBatch,
) -> Result<(), anyhow::Error> {
    let ci = &batch.cycle_info;

    // Update PLC runtime status (last_ok_ts / last_error / connectivity)
    if ci.ok {
        conn.execute(
            "UPDATE plc SET last_ok_ts = ?1, last_error = NULL,
                            connectivity = 'online'
             WHERE id = ?2",
            rusqlite::params![ci.finished_ts, ci.plc_id],
        )?;
    } else if let Some(ref err) = ci.error {
        conn.execute(
            "UPDATE plc SET last_error = ?1, connectivity = 'offline'
             WHERE id = ?2",
            rusqlite::params![err, ci.plc_id],
        )?;
    }

    // Find the active dataset for this PLC. Datasets are not directly
    // linked to poll groups in the schema; the active dataset for the
    // PLC is the one to attach new cycles to. If there is no active
    // dataset, the sample-writer skips the write (pollers only produce
    // data while a collection is running).
    let dataset_id_opt: Option<i64> = conn
        .query_row(
            "SELECT id FROM dataset
             WHERE plc_id = ?1 AND state = 'active'
             ORDER BY id DESC LIMIT 1",
            rusqlite::params![ci.plc_id],
            |row| row.get(0),
        )
        .ok();
    let dataset_id = match dataset_id_opt {
        Some(id) => id,
        None => {
            debug!(
                "no active dataset for plc_id={} poll_group_id={}, skipping cycle write",
                ci.plc_id, ci.poll_group_id
            );
            return Ok(());
        }
    };

    // The poller's in-memory `seq` resets to 0 whenever it is respawned (e.g.
    // after a config-apply). poll_cycle has UNIQUE(dataset_id, poll_group_id,
    // seq), so reusing the poller seq collides across restarts within the same
    // dataset. Allocate a monotonic seq per (dataset, poll_group) at write time
    // instead — safe because a single sample-writer thread serializes inserts.
    let seq: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM poll_cycle
             WHERE dataset_id = ?1 AND poll_group_id = ?2",
            rusqlite::params![dataset_id, ci.poll_group_id],
            |r| r.get(0),
        )
        .unwrap_or(ci.seq as i64);

    conn.execute(
        "INSERT INTO poll_cycle
            (plc_id, poll_group_id, seq, started_ts, finished_ts,
             target_ms, actual_ms, ok, error, dataset_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        rusqlite::params![
            ci.plc_id,
            ci.poll_group_id,
            seq,
            ci.started_ts,
            ci.finished_ts,
            ci.target_ms as i64,
            ci.actual_ms,
            ci.ok as i32,
            ci.error,
            dataset_id,
        ],
    )?;
    let cycle_id = conn.last_insert_rowid();

    // Only spans that stored samples refer to: one for every physical read
    // left millions of orphaned rows behind failed and on-change cycles.
    let mut span_rowids: HashMap<i64, i64> = HashMap::new();
    let referenced_spans: std::collections::HashSet<i64> =
        batch.samples.iter().filter_map(|s| s.span_id).collect();
    for s in &batch.spans {
        if !referenced_spans.contains(&s.span_id) {
            continue;
        }
        let key = (
            ci.plc_id,
            ci.poll_group_id,
            s.db_num as i64,
            s.byte_offset as i64,
            s.byte_len as i64,
        );
        span_rowids.insert(s.span_id, spans.id_for(conn, key)?);
    }

    if !batch.samples.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO sample
                (ts, tag_id, vi, vf, span_id, dataset_id, cycle_id)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )?;
        for s in &batch.samples {
            let span_rowid = s.span_id.and_then(|sid| span_rowids.get(&sid).copied());
            stmt.execute(rusqlite::params![
                s.ts, s.tag_id, s.vi, s.vf, span_rowid, dataset_id, cycle_id,
            ])?;
        }
    }

    // Rollup rows from min_max_rollup / delta_rollup hooks
    if !batch.rollups.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO sample_rollup
                (dataset_id, tag_id, plc_id, poll_group_id,
                 window_start_ts, window_end_ts, sample_count,
                 first_vi, last_vi, min_vi, max_vi, delta_vi,
                 first_vf, last_vf, min_vf, max_vf, delta_vf)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
        )?;
        for r in &batch.rollups {
            let p = &r.payload;
            stmt.execute(rusqlite::params![
                dataset_id,
                r.tag_id,
                ci.plc_id,
                ci.poll_group_id,
                p.window_start_ts,
                p.window_end_ts,
                p.sample_count,
                p.first_vi,
                p.last_vi,
                p.min_vi,
                p.max_vi,
                p.delta_vi,
                p.first_vf,
                p.last_vf,
                p.min_vf,
                p.max_vf,
                p.delta_vf,
            ])?;
        }
    }

    // State intervals from state_duration hook
    if !batch.state_intervals.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO event_marker
                (dataset_id, plc_id, cycle_id, ts, kind, severity, tag_id, value_i, details_json)
             VALUES (?1, ?2, ?3, ?4, 'state_duration', 'info', ?5, ?6, ?7)",
        )?;
        for iv in &batch.state_intervals {
            let details = serde_json::json!({
                "start_ts": iv.start_ts,
                "end_ts": iv.end_ts,
                "duration_ms": iv.duration_ms,
            });
            stmt.execute(rusqlite::params![
                dataset_id,
                ci.plc_id,
                cycle_id,
                iv.end_ts,
                iv.tag_id,
                iv.state,
                details.to_string(),
            ])?;
        }
    }

    // Mark localized bad tags (architecture.md: tag.bad = 1 with class+detail)
    // Then schedule a config apply so the plan is rebuilt without them.
    if !batch.bad_tags.is_empty() {
        for b in &batch.bad_tags {
            let newly_bad = conn.execute(
                "UPDATE tag SET bad = 1, bad_class = ?1, bad_detail = ?2, last_error_ts = ?3
                 WHERE id = ?4 AND bad = 0",
                rusqlite::params![b.bad_class.to_string(), b.detail, ci.finished_ts, b.tag_id],
            )?;
            // Until the rebuilt plan drops the tag, every cycle reports it
            // again. Scheduling the apply each time would keep pushing its
            // debounce deadline back, so the plan would never be rebuilt.
            if newly_bad == 0 {
                continue;
            }
            // Schedule plan rebuild for this tag's PLC + poll group
            let _ = crate::db::config_apply::schedule(
                conn,
                ApplyScope::Tag,
                Some(ci.plc_id),
                None,
                None,
                Some(b.tag_id),
                &format!("bad_tag id={}", b.tag_id),
                crate::db::config_apply::PLAN_COOLDOWN_MS,
                Some(
                    &serde_json::json!({
                        "bad_class": b.bad_class.to_string(),
                        "detail": b.detail,
                    })
                    .to_string(),
                ),
            );
        }
    }

    // Derived event markers
    if !batch.event_markers.is_empty() {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO event_marker
                (dataset_id, plc_id, cycle_id, ts, kind, severity, tag_id, value_i, details_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        )?;
        for em in &batch.event_markers {
            stmt.execute(rusqlite::params![
                dataset_id,
                ci.plc_id,
                cycle_id,
                em.ts,
                em.kind,
                em.severity,
                em.tag_id,
                em.value_i,
                em.details_json,
            ])?;
        }
    }

    let mut last = conn.prepare_cached(
        "UPDATE tag SET last_value_i = COALESCE(?1, last_value_i),
                        last_value_f = COALESCE(?2, last_value_f),
                        last_ts = COALESCE(?3, last_ts)
         WHERE id = ?4",
    )?;
    for s in &batch.samples {
        last.execute(rusqlite::params![s.vi, s.vf, s.ts, s.tag_id])?;
    }

    Ok(())
}

/// Why the inner writer loop returned.
enum WriterExit {
    /// `running` went false — a normal shutdown.
    Stopped,
    /// Every `Sender` was dropped. Only reachable at shutdown, since the
    /// server holds one for the process lifetime.
    Disconnected,
}

/// Restart-supervising entry point for the sample-writer.
///
/// This thread is the single consumer of every poller's output: if it stops,
/// all pollers block, then exit on a closed channel, and collection ends with
/// no error anywhere except one `warn!`. That is what happened in the field on
/// 2026-07-19 — 22 days of silence while the HTTP API kept answering.
///
/// So the loop below owns the `Receiver` and never gives it up while the
/// server is running. A panic in `write_samples` (a malformed row, an
/// unexpected `None`, a poisoned assumption) unwinds into `catch_unwind` here
/// and the loop resumes, rather than taking the whole pipeline with it. The
/// channel therefore cannot close under the pollers' feet, and the restart is
/// visible in `/v1/status` as `writer_restarts`.
pub(crate) fn sample_writer(
    db: Arc<Mutex<Connection>>,
    rx: Receiver<SampleBatch>,
    running: Arc<AtomicBool>,
    snapshot: Arc<Snapshot>,
    health: Arc<CollectorHealth>,
) {
    info!("sample-writer started");
    health.writer_started();

    // Cache tag metadata so we can update the in-memory snapshot without
    // hitting SQLite on every poll cycle. Populated lazily from the DB.
    // Map: tag_id -> (plc_id, name, address, data_type)
    // Kept outside the restart loop: it is a pure cache, so a panic mid-update
    // costs at most a re-read, and rebuilding it on every restart would mean
    // one query per tag right when the writer is already struggling.
    let mut tag_cache: HashMap<i64, (i64, String, String, DataType)> = HashMap::new();
    let mut spans = SpanIds::default();

    let mut restarts: u32 = 0;
    while running.load(Ordering::Relaxed) {
        let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
            writer_loop(
                &db,
                &rx,
                &running,
                &snapshot,
                &health,
                &mut tag_cache,
                &mut spans,
            )
        }));

        match outcome {
            Ok(WriterExit::Stopped) => break,
            Ok(WriterExit::Disconnected) => {
                // Nothing left to receive from, and no new senders can appear.
                warn!("sample-writer: all senders dropped, stopping");
                break;
            }
            Err(_) => {
                restarts = restarts.saturating_add(1);
                health.writer_restarted();
                // Bounded backoff: a panic that reproduces on the next batch
                // would otherwise spin. The batch that caused it is already
                // consumed, so the restart usually makes progress.
                let delay = Duration::from_millis((200u64 << restarts.min(5)).min(5_000));
                error!(
                    "sample-writer: panicked while writing (restart {restarts}), \
                     resuming in {delay:?}"
                );
                std::thread::sleep(delay);
            }
        }
    }

    // Final drain: whatever the pollers already sent is still worth storing.
    while let Ok(batch) = rx.try_recv() {
        let conn = db.lock();
        if let Err(e) = write_samples(&conn, &mut spans, &batch) {
            error!("sample-writer: drain write error: {e}");
        }
        update_snapshot_from_batch(&snapshot, &conn, &mut tag_cache, &batch);
    }

    health.writer_stopped();
    info!("sample-writer stopped");
}

/// The actual receive/write loop. Returns instead of looping forever so the
/// supervisor above can tell a requested shutdown from a panic.
fn writer_loop(
    db: &Arc<Mutex<Connection>>,
    rx: &Receiver<SampleBatch>,
    running: &Arc<AtomicBool>,
    snapshot: &Arc<Snapshot>,
    health: &Arc<CollectorHealth>,
    tag_cache: &mut HashMap<i64, (i64, String, String, DataType)>,
    spans: &mut SpanIds,
) -> WriterExit {
    let mut slow = SlowBatches::default();
    while running.load(Ordering::Relaxed) {
        match rx.recv_timeout(Duration::from_millis(500)) {
            Ok(batch) => {
                let ci = batch.cycle_info.clone();
                let asked = Instant::now();
                let conn = db.lock();
                let locked = Instant::now();
                let mut result = write_samples(&conn, spans, &batch);
                // Busy means another connection held the write lock past
                // the busy timeout (a long delete); the batch rolled back
                // whole, so it is tried again rather than dropped.
                while result.as_ref().is_err_and(is_busy) && running.load(Ordering::Relaxed) {
                    warn!(
                        "sample-writer: the database stayed locked by another connection; \
                         retrying the batch"
                    );
                    std::thread::sleep(Duration::from_millis(100));
                    result = write_samples(&conn, spans, &batch);
                }
                if let Err(e) = result {
                    error!("sample-writer: write error: {e}");
                }
                slow.note(locked - asked, locked.elapsed(), ci.finished_ts);
                // Update snapshot from every successful poll cycle, regardless
                // of whether the samples were stored (the snapshot is the live
                // view for status/API reads — per architecture.md D002).
                update_snapshot_from_batch(snapshot, &conn, tag_cache, &batch);
                drop(conn);

                // Recorded after the write, and regardless of whether it
                // succeeded: this is the collector's proof of life, and a
                // pipeline that reads the PLC but cannot store is a different
                // fault from one that has stopped entirely.
                health.record_cycle(
                    ci.plc_id,
                    ci.poll_group_id,
                    ci.finished_ts,
                    ci.ok,
                    ci.actual_ms,
                    ci.error.as_deref(),
                    batch.samples.len(),
                );
            }
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => return WriterExit::Disconnected,
        }
    }
    WriterExit::Stopped
}

/// Whether a write failed only because another connection held the lock.
fn is_busy(e: &anyhow::Error) -> bool {
    e.downcast_ref::<rusqlite::Error>()
        .and_then(rusqlite::Error::sqlite_error_code)
        == Some(rusqlite::ErrorCode::DatabaseBusy)
}

/// Batches that took longer than [`SLOW_BATCH`] to write, reported at most
/// once per [`SLOW_REPORT_EVERY`] with what held them up: waiting for the
/// connection (another worker using it) or the write itself (the disk, a
/// checkpoint, another connection's write lock).
#[derive(Default)]
struct SlowBatches {
    count: u32,
    waited: Duration,
    wrote: Duration,
    worst_lag_us: i64,
    reported: Option<Instant>,
}

impl SlowBatches {
    fn note(&mut self, waited: Duration, wrote: Duration, finished_ts: i64) {
        if waited + wrote < SLOW_BATCH {
            return;
        }
        self.count += 1;
        self.waited = self.waited.max(waited);
        self.wrote = self.wrote.max(wrote);
        self.worst_lag_us = self.worst_lag_us.max(now_us() - finished_ts);
        if self
            .reported
            .is_some_and(|at| at.elapsed() < SLOW_REPORT_EVERY)
        {
            return;
        }
        warn!(
            "sample-writer: {} slow batch(es); worst {:.1} s waiting for the connection, \
             {:.1} s writing, {:.1} s behind the poll",
            self.count,
            self.waited.as_secs_f64(),
            self.wrote.as_secs_f64(),
            self.worst_lag_us as f64 / 1e6,
        );
        *self = SlowBatches {
            reported: Some(Instant::now()),
            ..SlowBatches::default()
        };
    }
}

/// Update the in-memory snapshot with tag values from a poll batch.
/// Populates the tag metadata cache lazily from the database.
fn update_snapshot_from_batch(
    snapshot: &Arc<Snapshot>,
    conn: &Connection,
    tag_cache: &mut HashMap<i64, (i64, String, String, DataType)>,
    batch: &SampleBatch,
) {
    let plc_id = batch.plc_id;
    for sample in &batch.samples {
        // Lazy-load tag metadata into cache
        if let std::collections::hash_map::Entry::Vacant(e) = tag_cache.entry(sample.tag_id) {
            if let Ok((name, address, dt_str)) = conn.query_row(
                "SELECT name, address, data_type FROM tag WHERE id = ?1",
                rusqlite::params![sample.tag_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            ) {
                if let Ok(dt) = dt_str.parse::<DataType>() {
                    e.insert((plc_id, name, address, dt));
                }
            }
        }
        if let Some((plc_id, name, address, dt)) = tag_cache.get(&sample.tag_id).cloned() {
            snapshot.update(
                sample.tag_id,
                plc_id,
                &name,
                &address,
                dt,
                sample.vi,
                sample.vf,
                sample.ts,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_layout_keeps_one_span_row_until_retention_deletes_it() {
        let conn = crate::db::schema::open_memory().unwrap();
        conn.execute_batch(
            "INSERT INTO plc (id, name, host, rack, slot, enabled) VALUES (1, 'p', 'h', 0, 2, 1);
             INSERT INTO poll_group (id, name, period_ms, enabled) VALUES (1, 'g', 100, 1);",
        )
        .unwrap();
        let count = || {
            conn.query_row("SELECT COUNT(*) FROM read_span", [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        let mut spans = SpanIds::default();
        let a = spans.id_for(&conn, (1, 1, 5999, 0, 200)).unwrap();
        assert_eq!(spans.id_for(&conn, (1, 1, 5999, 0, 200)).unwrap(), a);
        let b = spans.id_for(&conn, (1, 1, 5999, 200, 40)).unwrap();
        assert_ne!(a, b);
        assert_eq!(count(), 2);

        // Retention drops a span no sample refers to; the next cycle that
        // reads the layout gets a fresh row instead of a dangling id.
        conn.execute("DELETE FROM read_span WHERE id = ?1", [a])
            .unwrap();
        let again = spans.id_for(&conn, (1, 1, 5999, 0, 200)).unwrap();
        assert_ne!(again, a);
        assert_eq!(spans.id_for(&conn, (1, 1, 5999, 0, 200)).unwrap(), again);
        assert_eq!(count(), 2);
    }

    #[test]
    fn a_write_blocked_by_another_connection_counts_as_busy() {
        let dir = std::env::temp_dir().join(format!("s7trace-busy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        let path = path.to_str().unwrap();
        let holder = crate::db::schema::open(path).unwrap();
        let writer = crate::db::schema::open(path).unwrap();
        writer.execute_batch("PRAGMA busy_timeout = 10").unwrap();
        holder.execute_batch("BEGIN IMMEDIATE").unwrap();

        let blocked: anyhow::Error = writer
            .execute("DELETE FROM plc", [])
            .map_err(anyhow::Error::from)
            .unwrap_err();
        assert!(is_busy(&blocked), "{blocked}");
        assert!(!is_busy(&anyhow::anyhow!("no such table")));

        drop((holder, writer));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_span_id_handed_out_again_is_not_taken_for_the_old_layout() {
        let conn = crate::db::schema::open_memory().unwrap();
        conn.execute_batch(
            "INSERT INTO plc (id, name, host, rack, slot, enabled) VALUES (1, 'p', 'h', 0, 2, 1);
             INSERT INTO poll_group (id, name, period_ms, enabled) VALUES (1, 'g', 100, 1);",
        )
        .unwrap();
        let (a, b) = ((1, 1, 5999, 0, 200), (1, 1, 5999, 200, 40));
        let mut spans = SpanIds::default();
        let a_id = spans.id_for(&conn, a).unwrap();
        spans.id_for(&conn, b).unwrap();

        // Retention empties the table; SQLite then gives b the id a had.
        conn.execute_batch("DELETE FROM read_span").unwrap();
        assert_eq!(spans.id_for(&conn, b).unwrap(), a_id);
        let a_again = spans.id_for(&conn, a).unwrap();
        assert_ne!(a_again, a_id);
        let layout: (i64, i64) = conn
            .query_row(
                "SELECT byte_offset, byte_len FROM read_span WHERE id = ?1",
                [a_again],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(layout, (0, 200));
    }
}
