//! Config-apply worker: claims pending apply rows and rebuilds running pollers.

use parking_lot::Mutex;
use rusqlite::Connection;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info};

use crate::db;
use crate::engine::poller::OverrunMode;
use crate::engine::registry::{PduCache, PlcRegistry, PollerRegistry, SampleBatch};
use crate::engine::workers::spawn;
use crate::health::CollectorHealth;
use crate::types::*;

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_worker(
    db: Arc<Mutex<Connection>>,
    running: Arc<AtomicBool>,
    plcs: PlcRegistry,
    pollers: PollerRegistry,
    pdu_cache: PduCache,
    sample_tx: Sender<SampleBatch>,
    health: Arc<CollectorHealth>,
    overrun_mode: OverrunMode,
) {
    info!("apply-worker started");

    while running.load(Ordering::Relaxed) {
        let due = {
            let conn = db.lock();
            match db::config_apply::claim_due(&conn) {
                Ok(Some(row)) => Some(row),
                Ok(None) => None,
                Err(e) => {
                    error!("apply-worker: claim_due error: {e}");
                    None
                }
            }
        };

        if let Some(row) = due {
            info!(
                "apply-worker: executing apply id={} reason={:?}",
                row.id, row.reason
            );
            let conn = db.lock();
            let mut affected: Vec<(i64, i64)> = Vec::new(); // (plc_id, pg_id)
            match row.scope {
                ApplyScope::Tag => {
                    if let Some(tag_id) = row.tag_id {
                        let _ = conn.execute(
                            "UPDATE tag SET applied_version = desired_version, apply_state = 'applied'
                             WHERE id = ?1",
                            rusqlite::params![tag_id],
                        );
                        // Determine affected (plc, pg) for a plan rebuild
                        let plc_pg: Option<(i64, i64)> = conn
                            .query_row(
                                "SELECT plc_id, COALESCE(poll_group_id, 0) FROM tag WHERE id = ?1",
                                rusqlite::params![tag_id],
                                |r| Ok((r.get(0)?, r.get(1)?)),
                            )
                            .ok();
                        if let Some(pp) = plc_pg {
                            affected.push(pp);
                        }
                    }
                }
                ApplyScope::Plc => {
                    if let Some(plc_id) = row.plc_id {
                        let _ = conn.execute(
                            "UPDATE tag SET applied_version = desired_version, apply_state = 'applied'
                             WHERE plc_id = ?1",
                            rusqlite::params![plc_id],
                        );
                        // Rebuild all poll groups for this PLC
                        let pgs: Vec<i64> = conn
                            .prepare(
                                "SELECT DISTINCT COALESCE(poll_group_id, 0)
                             FROM tag WHERE plc_id = ?1 AND enabled = 1 AND bad = 0",
                            )
                            .ok()
                            .and_then(|mut s| {
                                s.query_map(rusqlite::params![plc_id], |r| r.get::<_, i64>(0))
                                    .ok()
                                    .map(|it| it.filter_map(|x| x.ok()).collect())
                            })
                            .unwrap_or_default();
                        for pg in pgs {
                            affected.push((plc_id, pg));
                        }
                    }
                }
                ApplyScope::PollGroup => {
                    // `poll-group-set-period` cannot always name a PLC (an
                    // emptied group has no tag to take it from), and a group
                    // may span PLCs; the reconcile below finds the pollers.
                    if let Some(pg_id) = row.poll_group_id {
                        let _ = conn.execute(
                            "UPDATE tag SET applied_version = desired_version, apply_state = 'applied'
                             WHERE poll_group_id = ?1 AND (?2 IS NULL OR plc_id = ?2)",
                            rusqlite::params![pg_id, row.plc_id],
                        );
                    }
                }
                ApplyScope::MetricSet => {
                    // Members added, removed, enabled or disabled: the
                    // reconcile below rebuilds whichever pollers that changes.
                    let _ = conn.execute(
                        "UPDATE tag SET apply_state = 'applied'
                         WHERE (?1 IS NULL OR plc_id = ?1)
                           AND id IN (
                             SELECT mst.tag_id FROM metric_set_tag mst
                             WHERE mst.metric_set_id = ?2
                           )",
                        rusqlite::params![row.plc_id, row.metric_set_id],
                    );
                }
                _ => {}
            }

            // The scope names what changed, not every poller it touches: a
            // tag moved to another group leaves its old group polling it, and
            // an emptied group has no tag left to name its PLC. So every
            // running poller is also checked against what the database now
            // asks for.
            for pair in stale_pollers(&conn, &plcs, &pollers) {
                if !affected.contains(&pair) {
                    affected.push(pair);
                }
            }

            for (plc_id, pg_id) in &affected {
                // Stop the existing poller if running
                {
                    let mut reg = pollers.lock();
                    if let Some(handle) = reg.remove(&(*plc_id, *pg_id)) {
                        handle.stop();
                        info!(
                            "apply-worker: stopped poller for PLC {} group {}",
                            plc_id, pg_id
                        );
                    }
                }

                // Only restart it while a collection is running.
                let has_active_dataset: bool = conn
                    .query_row(
                        "SELECT COUNT(*) FROM dataset WHERE plc_id = ?1 AND state = 'active'",
                        rusqlite::params![plc_id],
                        |r| r.get::<_, i64>(0),
                    )
                    .unwrap_or(0)
                    > 0;
                if !has_active_dataset {
                    continue;
                }

                // Look up plc name
                let plc_name: String = match conn.query_row(
                    "SELECT name FROM plc WHERE id = ?1",
                    rusqlite::params![plc_id],
                    |r| r.get(0),
                ) {
                    Ok(n) => n,
                    Err(_) => continue,
                };

                // Spawn a fresh poller with the updated plan
                let period_ms: u64 = conn
                    .query_row(
                        "SELECT period_ms FROM poll_group WHERE id = ?1",
                        rusqlite::params![pg_id],
                        |r| r.get(0),
                    )
                    .unwrap_or(1000);

                match crate::engine::workers::spawn::spawn_one_poller(
                    &plcs,
                    &pollers,
                    &pdu_cache,
                    &sample_tx,
                    &health,
                    &conn,
                    *plc_id,
                    &plc_name,
                    *pg_id,
                    period_ms,
                    overrun_mode,
                ) {
                    Ok(true) => {}
                    Ok(false) => info!(
                        "apply-worker: PLC {} group {} has no tags left to poll",
                        plc_id, pg_id
                    ),
                    Err(e) => error!(
                        "apply-worker: spawn_one_poller failed for PLC {} group {}: {}",
                        plc_id, pg_id, e
                    ),
                }
            }

            if let Err(e) = db::config_apply::finish_apply(&conn, row.id) {
                error!("apply-worker: finish_apply id={} failed: {e}", row.id);
            }
        } else {
            std::thread::sleep(Duration::from_millis(500));
        }
    }

    info!("apply-worker stopped");
}

/// Running pollers that no longer match the database, and wanted pollers that
/// are not running.
///
/// A running poller is stale when its group should not be polled any more,
/// when the database assigns the group another set of tags, when the group's
/// period changed, or when its plan was built for a PDU other than the one the
/// connection negotiated last.
pub(crate) fn stale_pollers(
    conn: &Connection,
    plcs: &PlcRegistry,
    pollers: &PollerRegistry,
) -> Vec<(i64, i64)> {
    let desired: HashMap<(i64, i64), u64> = match spawn::desired_pollers(conn) {
        Ok(rows) => rows
            .into_iter()
            .map(|(plc_id, _, pg_id, period_ms)| ((plc_id, pg_id), period_ms))
            .collect(),
        Err(e) => {
            error!("apply-worker: listing wanted pollers failed: {e}");
            return Vec::new();
        }
    };
    struct Running {
        key: (i64, i64),
        tag_ids: Vec<i64>,
        period_ms: u64,
        pdu: usize,
    }
    let running: Vec<Running> = pollers
        .lock()
        .iter()
        .map(|(&key, h)| Running {
            key,
            tag_ids: h.tag_ids.clone(),
            period_ms: h.health.period_ms,
            pdu: h.pdu,
        })
        .collect();

    let mut stale = Vec::new();
    for r in &running {
        let Some(&want_period) = desired.get(&r.key) else {
            stale.push(r.key);
            continue;
        };
        let want_tags = spawn::active_tag_ids(conn, r.key.0, r.key.1).unwrap_or_default();
        let live_pdu = plcs.lock().get(&r.key.0).and_then(|h| h.negotiated_pdu());
        if want_tags != r.tag_ids
            || want_period != r.period_ms
            || live_pdu.is_some_and(|n| n != r.pdu)
        {
            stale.push(r.key);
        }
    }
    let mut missing: Vec<(i64, i64)> = desired
        .keys()
        .filter(|key| !running.iter().any(|r| r.key == **key))
        .copied()
        .collect();
    missing.sort_unstable();
    stale.extend(missing);
    stale
}
