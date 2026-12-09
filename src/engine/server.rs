use parking_lot::Mutex;
use rusqlite::Connection;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;
/// s7trace server/daemon mode.
///
/// Orchestrates poller threads, command queue worker, config apply worker,
/// and sample writer. Runs until shutdown is requested.
///
/// ## Pipeline
///
/// ```text
/// CLI --enqueue--> command_request --claim--> cmd-worker --exec--> PLC / DB / Snapshot
///                                          +---> command_result
/// Poller --send--> sample-writer --batch--> SQLite
/// ```
use tracing::{error, info, warn};

use crate::api;
use crate::db;
use crate::engine::poller::{OverrunMode, PollerHandle};
use crate::engine::registry::{PduCache, PlcRegistry, PollerRegistry, SampleBatch};
use crate::engine::snapshot::Snapshot;
use crate::health::CollectorHealth;
use crate::plc::client::PlcClient;
use crate::plc::create_plc_handle;
use crate::types::*;

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

/// Server configuration.
pub struct ServerConfig {
    pub db_path: String,
    /// If set, start the HTTP API on this bind address (e.g. "127.0.0.1:8080").
    pub http_bind: Option<String>,
    /// If true, open the platform-native control window (Windows only).
    pub control_window: bool,
    /// Overrun behavior: SkipMissedTicks (default) or Strict.
    pub overrun_mode: OverrunMode,
    /// Compact the database before collection starts when retention has left
    /// enough free space (see [`crate::engine::retention::vacuum_if_worthwhile`]).
    pub startup_vacuum: bool,
}

/// The main s7trace server. Orchestrates all workers and pollers.
pub struct Server {
    /// The control connection: commands, config applies, the supervisor and
    /// the control window share it, so whatever starts or stops pollers
    /// does so one at a time. The sample-writer is not among them.
    db: Arc<Mutex<Connection>>,
    /// Database path, kept so the sample-writer, the HTTP API and retention
    /// can open their *own* connections. Under WAL they then read
    /// concurrently with the others, and only their writes take turns. The
    /// writer once shared the control mutex and fell behind for as long as a
    /// command waited on a PLC.
    db_path: String,
    snapshot: Arc<Snapshot>,
    /// Liveness and runtime metrics for the collector, shared with the HTTP
    /// API so `/status` can report what the workers are actually doing rather
    /// than what they last managed to write to the database.
    health: Arc<CollectorHealth>,
    running: Arc<AtomicBool>,
    plcs: PlcRegistry,
    pollers: PollerRegistry,
    pdu_cache: PduCache,
    http_bind: Option<String>,
    // Read only under cfg(windows) (the control window); dead on other targets.
    #[cfg_attr(not(windows), allow(dead_code))]
    control_window: bool,
    overrun_mode: OverrunMode,
    startup_vacuum: bool,
}

impl Server {
    /// Create a new server instance.
    pub fn new(config: ServerConfig) -> Result<Self, anyhow::Error> {
        let conn = db::schema::open(&config.db_path)
            .map_err(|e| anyhow::anyhow!("opening database: {e}"))?;
        let db = Arc::new(Mutex::new(conn));
        let snapshot = Arc::new(Snapshot::new());
        let running = Arc::new(AtomicBool::new(true));

        Ok(Server {
            db,
            db_path: config.db_path,
            snapshot,
            health: Arc::new(CollectorHealth::new()),
            running,
            plcs: Arc::new(Mutex::new(HashMap::new())),
            pollers: Arc::new(Mutex::new(HashMap::new())),
            pdu_cache: Arc::new(Mutex::new(HashMap::new())),
            http_bind: config.http_bind,
            control_window: config.control_window,
            overrun_mode: config.overrun_mode,
            startup_vacuum: config.startup_vacuum,
        })
    }

    /// Initialize PLC clients for all configured PLCs. Attempts to
    /// connect and discover the negotiated PDU length; falls back to a
    /// safe default (240) if the PLC is not reachable at startup.
    fn init_plc_clients(&self) -> Result<(), anyhow::Error> {
        let conn = self.db.lock();
        let mut stmt = conn.prepare(
            "SELECT id, name, host, COALESCE(rack, 0), COALESCE(slot, 0) FROM plc ORDER BY id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        })?;

        let mut reg = self.plcs.lock();
        let mut pdu = self.pdu_cache.lock();
        for row in rows {
            let (plc_id, plc_name, host, rack, slot): (i64, String, String, i64, i64) = row?;
            info!(
                "initializing PLC '{}' (id={}) at {} (rack={}, slot={})",
                plc_name, plc_id, host, rack, slot
            );
            let mut handle = create_plc_handle(&plc_name, &host, rack as u16, slot as u16);

            // Try to connect and discover PDU length. Failure is non-fatal
            // (PLC may come online later).
            if handle.connect().is_ok() {
                match handle.pdu_len() {
                    Ok(n) => {
                        info!("PLC {}: PDU length = {} bytes", plc_name, n);
                        pdu.insert(plc_id, n);
                    }
                    Err(e) => warn!("PLC {}: pdu_len() failed: {} (using 240)", plc_name, e),
                }
            } else {
                warn!(
                    "PLC {}: connect failed at startup; will retry in poller",
                    plc_name
                );
                pdu.insert(plc_id, 240);
            }
            reg.insert(plc_id, handle);
        }

        info!("initialized {} PLC client(s)", reg.len());
        Ok(())
    }

    /// Run the server main loop. Blocks until shutdown.
    pub fn run(&mut self) -> Result<(), anyhow::Error> {
        info!("s7trace server starting");

        // The HTTP API comes up first, on a dedicated connection (see
        // `db_path`), and answers "starting" until collection runs, so a
        // client can tell a long startup VACUUM from a dead server. Its
        // connection is opened here, before the VACUUM takes the database.
        // Read-mostly, it keeps `/status` responsive while the sample-writer
        // holds the writer mutex.
        self.health.starting("preparing collection");
        if let Some(bind) = self.http_bind.clone() {
            match db::schema::open(&self.db_path) {
                Ok(conn) => {
                    // The API also gets the collector's in-memory health, so
                    // `/status` can report what this process is actually
                    // doing instead of re-deriving it from rows the collector
                    // may have stopped writing.
                    let health_http = self.health.clone();
                    std::thread::Builder::new()
                        .name("http-api".into())
                        .spawn(move || {
                            let db_http = Arc::new(Mutex::new(conn));
                            if let Err(e) = api::serve(db_http, bind, Some(health_http)) {
                                error!("HTTP API server failed: {e}");
                            }
                        })?;
                }
                Err(e) => error!("HTTP API: opening read connection at {}: {e}", self.db_path),
            }
        }

        // Before anything reads or writes: VACUUM needs the database to
        // itself, and nothing is collecting yet to be stalled by it.
        if self.startup_vacuum {
            let health = &self.health;
            crate::engine::retention::vacuum_if_worthwhile(&self.db.lock(), |step| {
                health.starting(step)
            });
            self.health.starting("preparing collection");
        }

        // Mark the restart in event_marker (and the previous run's end, if it
        // never got to write one), so the hole it leaves in poll_cycle is
        // explained rather than inferred. Logged, not fatal: the markers must
        // not keep collection from starting.
        if let Err(e) = crate::db::lifecycle::record_server_start(
            &self.db.lock(),
            crate::types::now_us(),
            crate::version::PACKAGE_VERSION,
        ) {
            warn!("could not record server_start: {e}");
        }

        // Init PLC clients
        self.init_plc_clients()?;

        // Startup revalidation of bad tags (per architecture.md:195)
        {
            let conn = self.db.lock();
            let bad_tags: Vec<(i64, i64)> = conn
                .prepare("SELECT id, plc_id FROM tag WHERE bad = 1")
                .ok()
                .and_then(|mut s| {
                    s.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
                        .ok()
                        .map(|it| it.filter_map(|x| x.ok()).collect())
                })
                .unwrap_or_default();
            if !bad_tags.is_empty() {
                info!("startup: revalidating {} bad tag(s)", bad_tags.len());
                let reg = self.plcs.lock();
                for (tag_id, plc_id) in &bad_tags {
                    if let Some(handle) = reg.get(plc_id) {
                        let mut client = handle.with_priority(crate::plc::PRIORITY_INTERACTIVE);
                        match db::validation::validate_tag(&conn, &mut client, *tag_id) {
                            Ok(result) => {
                                if result.ok {
                                    info!(
                                        "startup: tag {} revalidated OK, clearing bad flag",
                                        tag_id
                                    );
                                    let _ = db::config_apply::schedule(
                                        &conn,
                                        ApplyScope::Tag,
                                        Some(*plc_id),
                                        None,
                                        None,
                                        Some(*tag_id),
                                        &format!("startup_revalidate tag_id={tag_id}"),
                                        db::config_apply::PLAN_COOLDOWN_MS,
                                        None,
                                    );
                                } else {
                                    info!(
                                        "startup: tag {} still bad (class={:?} detail={:?})",
                                        tag_id, result.bad_class, result.detail
                                    );
                                }
                            }
                            Err(e) => {
                                warn!("startup: validate tag {} failed: {e}", tag_id);
                            }
                        }
                    } else {
                        warn!(
                            "startup: no PLC client for plc_id={} tag_id={}, skipping revalidation",
                            plc_id, tag_id
                        );
                    }
                }
                drop(reg);
            } else {
                info!("startup: no bad tags to revalidate");
            }
            drop(conn);
        }

        // Channel for poller samples
        let (sample_tx, sample_rx) = mpsc::channel::<SampleBatch>();

        // The writer and the control connection write in turns, and a
        // command may hold the write lock for long (deleting a tag's
        // history). Both wait for it rather than failing after the default
        // 5 s; the writer also retries a batch that still found it busy.
        // A backlog shows as writer lag in `/status`.
        const BUSY_TIMEOUT: &str = "PRAGMA busy_timeout = 60000";
        self.db.lock().execute_batch(BUSY_TIMEOUT)?;
        let writer_conn = db::schema::open(&self.db_path)?;
        writer_conn.execute_batch(BUSY_TIMEOUT)?;

        // Start sample writer thread (with snapshot for live value updates)
        let db_writer = Arc::new(Mutex::new(writer_conn));
        let running_writer = self.running.clone();
        let snapshot_writer = self.snapshot.clone();
        let health_writer = self.health.clone();
        std::thread::Builder::new()
            .name("sample-writer".into())
            .spawn(move || {
                crate::engine::workers::sample_writer::sample_writer(
                    db_writer,
                    sample_rx,
                    running_writer,
                    snapshot_writer,
                    health_writer,
                )
            })?;

        // Start command worker thread (with shared registries)
        let db_cmd = self.db.clone();
        let running_cmd = self.running.clone();
        let snapshot_cmd = self.snapshot.clone();
        let plcs_cmd = self.plcs.clone();
        let pollers_cmd = self.pollers.clone();
        let pdu_cache_cmd = self.pdu_cache.clone();
        let sample_tx_cmd = sample_tx.clone();
        let health_cmd = self.health.clone();
        let overrun_cmd = self.overrun_mode;
        std::thread::Builder::new()
            .name("cmd-worker".into())
            .spawn(move || {
                crate::engine::workers::command::command_worker(
                    db_cmd,
                    running_cmd,
                    snapshot_cmd,
                    plcs_cmd,
                    pollers_cmd,
                    pdu_cache_cmd,
                    sample_tx_cmd,
                    health_cmd,
                    overrun_cmd,
                );
            })?;

        // Start config apply worker thread (now with registries for plan rebuild)
        let db_apply = self.db.clone();
        let running_apply = self.running.clone();
        let plcs_apply = self.plcs.clone();
        let pollers_apply = self.pollers.clone();
        let pdu_cache_apply = self.pdu_cache.clone();
        let sample_tx_apply = sample_tx.clone();
        let health_apply = self.health.clone();
        let overrun_apply = self.overrun_mode;
        std::thread::Builder::new()
            .name("apply-worker".into())
            .spawn(move || {
                crate::engine::workers::apply::apply_worker(
                    db_apply,
                    running_apply,
                    plcs_apply,
                    pollers_apply,
                    pdu_cache_apply,
                    sample_tx_apply,
                    health_apply,
                    overrun_apply,
                );
            })?;

        // Resume pollers for any active datasets (survive server restart).
        {
            let conn = self.db.lock();
            let rows = crate::engine::workers::spawn::desired_pollers(&conn)?;

            let count = rows.len();
            for (plc_id, plc_name, pg_id, period_ms) in &rows {
                // The apply worker, already running, may have started it for
                // an apply that was due at startup.
                if self.pollers.lock().contains_key(&(*plc_id, *pg_id)) {
                    continue;
                }
                if let Err(e) = crate::engine::workers::spawn::spawn_one_poller(
                    &self.plcs,
                    &self.pollers,
                    &self.pdu_cache,
                    &sample_tx,
                    &self.health,
                    &conn,
                    *plc_id,
                    plc_name,
                    *pg_id,
                    *period_ms,
                    self.overrun_mode,
                ) {
                    error!(
                        "resume poller failed for PLC {} group {}: {e}",
                        plc_id, pg_id
                    );
                }
            }
            info!("resumed {count} poller(s) for active dataset(s)");
        }

        // Collection is up: the API stops answering "starting".
        self.health.started();

        // Optionally open the platform control window (Windows only).
        #[cfg(windows)]
        if self.control_window {
            let db_win = self.db.clone();
            let running_win = self.running.clone();
            std::thread::Builder::new()
                .name("control-window".into())
                .spawn(move || {
                    if let Err(e) = crate::platform::run_control_window(db_win) {
                        error!("control window exited with error: {e}");
                    }
                    // Window returning means user chose Exit.
                    running_win.store(false, Ordering::Relaxed);
                })?;
        }

        // History retention on its own connection and thread: a pass that
        // works down a large backlog runs for minutes, and the monitor loop
        // must keep supervising pollers meanwhile.
        {
            let db_path = self.db_path.clone();
            let running = self.running.clone();
            std::thread::Builder::new()
                .name("retention".into())
                .spawn(move || match db::schema::open(&db_path) {
                    Ok(conn) => crate::engine::retention::retention_worker(&conn, &running),
                    Err(e) => error!("retention: opening connection at {db_path}: {e}"),
                })?;
        }

        // Ctrl+C and SIGTERM end the run through the clean shutdown below, so
        // the stop is recorded as clean rather than reconstructed at the next
        // start. Without this only the control window's Exit got there.
        spawn_stop_signal_watcher(self.running.clone());

        info!("all workers started, monitoring...");

        // Separate connection for the row counts below. They are full table
        // scans; running them on the control connection would hold its mutex
        // for seconds at a time and stall commands behind them. Under WAL a
        // second connection reads concurrently.
        let totals_conn = db::schema::open(&self.db_path)
            .map_err(|e| {
                error!("monitor: opening totals connection: {e}");
                e
            })
            .ok();

        // Per-group backoff for respawns, as an absolute tick number.
        let mut respawn_after: HashMap<(i64, i64), u64> = HashMap::new();
        let mut respawn_fails: HashMap<(i64, i64), u32> = HashMap::new();

        // Monitor loop
        let mut tick: u64 = 0;
        while self.running.load(Ordering::Relaxed) {
            // Five seconds per tick, but in steps, so a stop request does not
            // wait out the rest of a tick.
            for _ in 0..20 {
                if !self.running.load(Ordering::Relaxed) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(250));
            }
            if !self.running.load(Ordering::Relaxed) {
                break;
            }
            tick += 1;

            self.supervise_pollers(&sample_tx, tick, &mut respawn_after, &mut respawn_fails);
            self.replan_on_pdu_change();

            // Refresh the cached row counts every 5 minutes. `/status` reports
            // them with an `as_of_ts` rather than counting 12.7M rows per
            // request — the field instance took 12 s to answer for numbers no
            // operator needs to the row.
            if tick == 1 || tick.is_multiple_of(60) {
                if let Some(ref c) = totals_conn {
                    let samples: i64 = c
                        .query_row("SELECT COUNT(*) FROM sample", [], |r| r.get(0))
                        .unwrap_or(0);
                    let cycles: i64 = c
                        .query_row("SELECT COUNT(*) FROM poll_cycle", [], |r| r.get(0))
                        .unwrap_or(0);
                    self.health.set_db_totals(samples, cycles);
                }
            }

            if tick.is_multiple_of(6) {
                let conn = self.db.lock();
                // The tags the pollers read, as `status` counts them: enabled,
                // not bad, and in an enabled set.
                let tag_count: i64 = conn
                    .query_row("SELECT COUNT(*) FROM v_active_tag", [], |r| r.get(0))
                    .unwrap_or(0);
                let bad_count: i64 = conn
                    .query_row("SELECT COUNT(*) FROM tag WHERE bad = 1", [], |r| r.get(0))
                    .unwrap_or(0);
                let queue_count: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM command_request WHERE state = 'pending'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                let active_ds: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM dataset WHERE state = 'active'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                let poller_count = self.pollers.lock().len();
                drop(conn);

                // Live poller count, not registry size: the registry keeps a
                // handle whether or not its thread is still there, and the two
                // diverging without a word is the 22-day outage in one number.
                let alive = self
                    .pollers
                    .lock()
                    .values()
                    .filter(|h| h.health.is_alive())
                    .count();

                info!(
                    "status: {} PLC(s), {} active tag(s), {} bad, {} pending cmd(s), {} active dataset(s), {}/{} poller(s) alive, writer {}",
                    self.plcs.lock().len(), tag_count, bad_count, queue_count, active_ds,
                    alive, poller_count,
                    if self.health.writer_alive() { "alive" } else { "DEAD" },
                );
            }

            // Expire stale pending commands every 12 ticks (60 s)
            if tick.is_multiple_of(12) {
                let conn = self.db.lock();
                let expired = db::command_queue::expire_stale_pending(
                    &conn,
                    db::command_queue::PENDING_CMD_TTL_US,
                )
                .unwrap_or(0);
                if expired > 0 {
                    info!("expired {expired} stale pending command(s)");
                }
                drop(conn);
            }
        }

        // Clean shutdown
        info!("shutting down...");
        // Stop all pollers
        let handles: Vec<PollerHandle> = self.pollers.lock().drain().map(|(_, h)| h).collect();
        for h in &handles {
            h.stop();
        }
        std::thread::sleep(Duration::from_millis(2000));
        // Stop all PLC actor threads (after pollers, so no in-flight reads).
        for handle in self.plcs.lock().values() {
            handle.stop();
        }
        if let Err(e) =
            crate::db::lifecycle::record_server_stop(&self.db.lock(), crate::types::now_us())
        {
            warn!("could not record server_stop: {e}");
        }

        info!("s7trace server stopped");
        Ok(())
    }

    /// Detect poller threads that have died while still being wanted, and
    /// restart them with a per-group backoff.
    ///
    /// A poller can leave its loop for reasons that are not a shutdown: a
    /// panic, or a send on a closed sample channel. Before this existed,
    /// nothing noticed. On 2026-07-19 every poller exited within seconds of
    /// each other and the process kept running for 22 days, answering HTTP
    /// requests and reporting both PLCs as online, while `poll_cycle` received
    /// not one further row.
    ///
    /// The condition checked is `wanted && !alive`: `PollerHandle::running` is
    /// what the operator asked for, `GroupHealth::alive` is whether a thread is
    /// still there to honor it. A stopped poller has both false and is left
    /// alone.
    /// Queue a plan rebuild for each PLC whose connection negotiated another
    /// PDU length than its running plans were built for: a PLC offline at
    /// startup is planned with the 240 default, and a reconnect may land on a
    /// CPU with another size. A plan built for a larger PDU than the link
    /// carries fails every cycle.
    fn replan_on_pdu_change(&self) {
        let changed: Vec<(i64, usize, usize)> = {
            let plcs = self.plcs.lock();
            let pollers = self.pollers.lock();
            let mut seen = std::collections::BTreeMap::new();
            for (&(plc_id, _), h) in pollers.iter() {
                if let Some(live) = plcs.get(&plc_id).and_then(|c| c.negotiated_pdu()) {
                    if live != h.pdu {
                        seen.entry(plc_id).or_insert((h.pdu, live));
                    }
                }
            }
            seen.into_iter()
                .map(|(id, (old, new))| (id, old, new))
                .collect()
        };
        if changed.is_empty() {
            return;
        }
        let conn = self.db.lock();
        for (plc_id, old, new) in changed {
            let pending: bool = conn
                .query_row(
                    "SELECT COUNT(*) FROM config_apply
                     WHERE state IN ('pending', 'applying') AND scope = 'plc' AND plc_id = ?1",
                    rusqlite::params![plc_id],
                    |r| r.get::<_, i64>(0),
                )
                .unwrap_or(0)
                > 0;
            if pending {
                continue;
            }
            info!("PLC {plc_id}: PDU length {old} -> {new}; rebuilding its read plans");
            if let Err(e) = db::config_apply::schedule(
                &conn,
                ApplyScope::Plc,
                Some(plc_id),
                None,
                None,
                None,
                "pdu_changed",
                0,
                None,
            ) {
                error!("PLC {plc_id}: scheduling the replan failed: {e}");
            }
        }
    }

    fn supervise_pollers(
        &self,
        sample_tx: &mpsc::Sender<SampleBatch>,
        tick: u64,
        respawn_after: &mut HashMap<(i64, i64), u64>,
        respawn_fails: &mut HashMap<(i64, i64), u32>,
    ) {
        let dead: Vec<(i64, i64, String, u64)> = self
            .pollers
            .lock()
            .iter()
            .filter(|(_, h)| h.is_dead())
            .map(|(&(plc_id, pg_id), h)| {
                (plc_id, pg_id, h.health.plc_name.clone(), h.health.period_ms)
            })
            .collect();

        if dead.is_empty() {
            return;
        }

        // Respawning into a dead writer would produce pollers that fill the
        // channel and exit again, so the supervisor would spin. Report it and
        // wait: the writer supervises itself and will come back.
        if !self.health.writer_alive() {
            error!(
                "supervisor: {} poller(s) dead but the sample-writer is not running — \
                 not respawning until it recovers",
                dead.len()
            );
            return;
        }

        for (plc_id, pg_id, plc_name, period_ms) in dead {
            let key = (plc_id, pg_id);
            if tick < respawn_after.get(&key).copied().unwrap_or(0) {
                continue;
            }

            let conn = self.db.lock();
            let result = crate::engine::workers::spawn::spawn_one_poller(
                &self.plcs,
                &self.pollers,
                &self.pdu_cache,
                sample_tx,
                &self.health,
                &conn,
                plc_id,
                &plc_name,
                pg_id,
                period_ms,
                self.overrun_mode,
            );
            drop(conn);

            match result {
                Ok(true) => {
                    if let Some(g) = self.health.get_group(plc_id, pg_id) {
                        g.note_restart();
                        error!(
                            "supervisor: poller for PLC {} group {} had died — restarted \
                             (restart #{})",
                            plc_name,
                            pg_id,
                            g.restarts()
                        );
                    }
                    respawn_after.remove(&key);
                    respawn_fails.remove(&key);
                }
                Ok(false) => {
                    // The group has no active tags any more (tags disabled, or
                    // the metric set turned off). Nothing to supervise; drop
                    // the stale handle so this stops being reported as dead.
                    info!(
                        "supervisor: PLC {} group {} has no active tags — retiring its poller",
                        plc_name, pg_id
                    );
                    self.pollers.lock().remove(&key);
                    respawn_after.remove(&key);
                    respawn_fails.remove(&key);
                }
                Err(e) => {
                    let fails = respawn_fails.entry(key).or_insert(0);
                    *fails = fails.saturating_add(1);
                    // 1, 2, 4, 8, 12 ticks — 5 s up to a 1 min ceiling.
                    let wait = (1u64 << (*fails - 1).min(3)).min(12);
                    *respawn_after.entry(key).or_insert(0) = tick + wait;
                    error!(
                        "supervisor: restarting poller for PLC {} group {} failed \
                         (attempt {}): {e} — retrying in {}s",
                        plc_name,
                        pg_id,
                        fails,
                        wait * 5
                    );
                }
            }
        }
    }

    /// Request graceful shutdown.
    pub fn shutdown(&self) {
        info!("shutdown requested");
        self.running.store(false, Ordering::Relaxed);
    }
}

/// Watch for the operator's stop signals on a thread of its own: the first one
/// clears `running`, a second one exits at once for a shutdown that hangs.
///
/// Unix: SIGINT and SIGTERM. Windows: Ctrl+C and Ctrl+Break. Closing the
/// console window is not among them, because Windows ends the process as soon
/// as the handler returns; that stop is reconstructed at the next start.
fn spawn_stop_signal_watcher(running: Arc<AtomicBool>) {
    let spawned = std::thread::Builder::new()
        .name("signals".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    warn!("signals: no runtime, stop signals end the process uncleanly: {e}");
                    return;
                }
            };
            rt.block_on(async move {
                let mut signals = match StopSignals::new() {
                    Ok(s) => s,
                    Err(e) => {
                        warn!(
                            "signals: cannot listen, stop signals end the process uncleanly: {e}"
                        );
                        return;
                    }
                };
                signals.recv().await;
                info!("stop signal received, shutting down (send it again to exit at once)");
                running.store(false, Ordering::Relaxed);
                signals.recv().await;
                warn!("second stop signal: exiting without a clean shutdown");
                std::process::exit(130);
            });
        });
    if let Err(e) = spawned {
        warn!("signals: cannot start watcher thread: {e}");
    }
}

#[cfg(unix)]
struct StopSignals {
    interrupt: tokio::signal::unix::Signal,
    terminate: tokio::signal::unix::Signal,
}

#[cfg(unix)]
impl StopSignals {
    fn new() -> std::io::Result<Self> {
        use tokio::signal::unix::{signal, SignalKind};
        Ok(Self {
            interrupt: signal(SignalKind::interrupt())?,
            terminate: signal(SignalKind::terminate())?,
        })
    }

    async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }
}

#[cfg(windows)]
struct StopSignals {
    ctrl_c: tokio::signal::windows::CtrlC,
    ctrl_break: tokio::signal::windows::CtrlBreak,
}

#[cfg(windows)]
impl StopSignals {
    fn new() -> std::io::Result<Self> {
        Ok(Self {
            ctrl_c: tokio::signal::windows::ctrl_c()?,
            ctrl_break: tokio::signal::windows::ctrl_break()?,
        })
    }

    async fn recv(&mut self) {
        tokio::select! {
            _ = self.ctrl_c.recv() => {}
            _ = self.ctrl_break.recv() => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Top-level entry point
// ---------------------------------------------------------------------------

/// Run the server. Called from `main.rs`.
/// Start the server with explicit configuration (used when the CLI passes
/// extra options such as `--http-bind`).
pub fn run_server_with_config(config: ServerConfig) -> Result<(), anyhow::Error> {
    install_panic_logger();
    let mut server = Server::new(config)?;
    server.run()?;
    Ok(())
}

/// Install a panic hook that logs the thread name, source location, and message
/// of any panic before the default hook runs. Without this, a panic in a
/// background thread (poller, cmd-worker, sample-writer, apply-worker) just
/// kills that thread silently — from the outside the process appears to "stop
/// doing work" with nothing in the log. (Bug B-7)
fn install_panic_logger() {
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let thread = std::thread::current();
        let name = thread.name().unwrap_or("<unnamed>");
        let location = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "<unknown>".to_string());
        let msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "<non-string panic payload>".to_string()
        };
        error!("PANIC in thread '{name}' at {location}: {msg}");
        default_hook(info);
    }));
}
