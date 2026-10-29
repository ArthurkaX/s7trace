/// Initial schema and migration runner.
use anyhow::{Context, Result};
use rusqlite::Connection;
use tracing::info;

/// Initial schema, embedded in the binary at compile time.
const MIGRATION_0001: &str = include_str!("../../migrations/0001_initial.sql");
/// poll_cycle retention config and the time-range indexes it needs.
const MIGRATION_0002: &str = include_str!("../../migrations/0002_poll_cycle_retention.sql");
/// Daily poll_cycle summaries and dataset start/stop times.
const MIGRATION_0003: &str = include_str!("../../migrations/0003_lifecycle_and_cycle_daily.sql");

/// Retention horizons for sample_rollup and event_marker.
const MIGRATION_0004: &str = include_str!("../../migrations/0004_rollup_event_retention.sql");

/// Embedded migrations, ordered. The first field is the schema version the
/// migration brings the database *to*; each file ends by writing that value
/// into `schema_meta.schema_version`.
///
/// A migration is applied only when the stored version is below its target, so
/// migrations need not be idempotent — `ALTER TABLE ADD COLUMN`, which SQLite
/// has no `IF NOT EXISTS` form for, is fine here.
const EMBEDDED: &[(i64, &str, &str)] = &[
    (1, "0001_initial", MIGRATION_0001),
    (2, "0002_poll_cycle_retention", MIGRATION_0002),
    (3, "0003_lifecycle_and_cycle_daily", MIGRATION_0003),
    (4, "0004_rollup_event_retention", MIGRATION_0004),
];

/// Schema version this binary expects after all embedded migrations run.
pub const CURRENT_SCHEMA_VERSION: i64 = 4;

/// Open or create the database, run pending migrations.
pub fn open(path: &str) -> Result<Connection> {
    let conn = Connection::open(path).with_context(|| format!("opening database at {path}"))?;

    // Safe database defaults.
    conn.execute_batch("PRAGMA journal_mode = WAL;")?;
    conn.execute_batch("PRAGMA synchronous = NORMAL;")?;
    conn.execute_batch("PRAGMA busy_timeout = 5000;")?;
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;

    // The schema is applied as a single embedded migration; it brings
    // `schema_meta` with it. We do not pre-create it here, otherwise
    // re-opening a freshly-created DB would fail on the duplicate
    // CREATE TABLE.

    let version: String = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .unwrap_or_default();

    let current: i64 = if version.is_empty() {
        info!("fresh database, applying initial schema");
        0
    } else {
        let n: i64 = version.parse().with_context(|| {
            format!("database schema version '{version}' is not a number — database is corrupt")
        })?;
        if n > CURRENT_SCHEMA_VERSION {
            anyhow::bail!(
                "database schema version '{version}' is newer than this binary \
                 (max {CURRENT_SCHEMA_VERSION}). Upgrade the binary first."
            );
        }
        if n < CURRENT_SCHEMA_VERSION {
            info!("database at schema version {n}, upgrading to {CURRENT_SCHEMA_VERSION}");
        } else {
            info!("database at schema version {n}");
        }
        n
    };

    apply_migrations(&conn, current)?;

    // Ensure time_unit is set
    let tu: String = conn
        .query_row(
            "SELECT value FROM schema_meta WHERE key = 'time_unit'",
            [],
            |row| row.get(0),
        )
        .unwrap_or_default();
    if tu != "unix_epoch_us" {
        anyhow::bail!("expected time_unit = 'unix_epoch_us', got '{tu}'");
    }

    Ok(conn)
}

/// Apply every embedded migration whose target version is above `from`.
///
/// Transactions are the migration file's own business, not the runner's: the
/// initial schema opens with `PRAGMA journal_mode`/`synchronous`, which SQLite
/// refuses to run inside a transaction. Files that can be wrapped (everything
/// after 0001) open with `BEGIN` and close with `COMMIT` themselves, so a
/// failure mid-file leaves the database at the previous version rather than
/// half-upgraded.
fn apply_migrations(conn: &Connection, from: i64) -> Result<()> {
    for (version, name, sql) in EMBEDDED {
        if *version <= from {
            continue;
        }
        info!("applying migration {name}");
        if let Err(e) = conn
            .execute_batch(sql)
            .with_context(|| format!("applying migration {name}"))
        {
            // No-op when the file was not transactional or already committed.
            let _ = conn.execute_batch("ROLLBACK");
            return Err(e);
        }
    }
    Ok(())
}

/// Create an in-memory database for testing.
pub fn open_memory() -> Result<Connection> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;
    // `schema_meta` is part of the initial migration, so we don't pre-create
    // it here.
    apply_migrations(&conn, 0)?;
    Ok(conn)
}

/// The global retention policy as stored. `None` is "keep forever".
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HistoryPolicy {
    pub sample_days: Option<i64>,
    pub cycle_days: Option<i64>,
    pub failed_cycle_days: Option<i64>,
    pub keep_failed: bool,
    pub batch_rows: i64,
    pub enabled: bool,
    pub rollup_days: Option<i64>,
    pub event_days: Option<i64>,
}

/// A change to the global policy; fields left `None` stay as they are. A day
/// count of 0 stores NULL ("keep forever").
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PolicyUpdate {
    pub cycle_days: Option<i64>,
    pub sample_days: Option<i64>,
    pub failed_cycle_days: Option<i64>,
    pub keep_failed: Option<bool>,
    pub batch_rows: Option<i64>,
    pub rollup_days: Option<i64>,
    pub event_days: Option<i64>,
}

/// Apply a history-retention policy change (if any) against the global row and
/// read the resulting policy back.
///
/// The single source of truth for the write+clamp rules, shared by the local
/// CLI handler (`handlers::history::handle_history_policy`) and the unified
/// `Op::HistoryPolicy` execution arm so the two never drift apart.
pub fn apply_history_policy(conn: &Connection, u: PolicyUpdate) -> Result<HistoryPolicy> {
    // The global row (poll_group_id IS NULL) is the one the collector's sweep
    // reads; per-group rows are not consulted for cycle retention.
    let days = |d: i64| if d > 0 { Some(d) } else { None };
    let set = |column: &str, v: Option<i64>| {
        conn.execute(
            &format!("UPDATE history_cleanup_policy SET {column} = ?1 WHERE poll_group_id IS NULL"),
            rusqlite::params![v],
        )
    };
    if let Some(d) = u.cycle_days {
        set("cycle_cutoff_days", days(d))?;
    }
    if let Some(d) = u.sample_days {
        set("cutoff_days", days(d))?;
    }
    if let Some(d) = u.failed_cycle_days {
        // 0 means "keep failed cycles forever" when keep_failed is true.
        set("failed_cycle_cutoff_days", days(d))?;
    }
    if let Some(k) = u.keep_failed {
        set("keep_failed_cycles", Some(i64::from(k)))?;
    }
    if let Some(b) = u.batch_rows {
        set("delete_batch_rows", Some(b.clamp(100, 100_000)))?;
    }
    if let Some(d) = u.rollup_days {
        set("rollup_cutoff_days", days(d))?;
    }
    if let Some(d) = u.event_days {
        set("event_cutoff_days", days(d))?;
    }

    let row = conn.query_row(
        "SELECT cutoff_days, cycle_cutoff_days, failed_cycle_cutoff_days,
                keep_failed_cycles, delete_batch_rows, enabled,
                rollup_cutoff_days, event_cutoff_days
         FROM history_cleanup_policy WHERE poll_group_id IS NULL",
        [],
        |r| {
            Ok(HistoryPolicy {
                sample_days: r.get(0)?,
                cycle_days: r.get(1)?,
                failed_cycle_days: r.get(2)?,
                keep_failed: r.get::<_, i64>(3)? != 0,
                batch_rows: r.get(4)?,
                enabled: r.get::<_, i64>(5)? != 0,
                rollup_days: r.get(6)?,
                event_days: r.get(7)?,
            })
        },
    );
    row.map_err(|_| anyhow::anyhow!("no global retention policy row; database predates schema 2"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema_version(conn: &Connection) -> String {
        conn.query_row(
            "SELECT value FROM schema_meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    }

    #[test]
    fn test_schema_applies_cleanly() {
        let conn = open_memory().unwrap();
        assert_eq!(schema_version(&conn), CURRENT_SCHEMA_VERSION.to_string());
    }

    #[test]
    fn test_upgrade_from_v1_applies_only_pending() {
        // Simulate a database created by an older binary: apply 0001 only.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        conn.execute_batch(MIGRATION_0001).unwrap();
        assert_eq!(schema_version(&conn), "1");

        apply_migrations(&conn, 1).unwrap();
        assert_eq!(schema_version(&conn), CURRENT_SCHEMA_VERSION.to_string());

        // The v2 additions are present...
        let idx: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND name = 'ix_poll_cycle_finished_ts'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(idx, 1);
        let days: Option<i64> = conn
            .query_row(
                "SELECT cycle_cutoff_days FROM history_cleanup_policy
                 WHERE poll_group_id IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(days, Some(14));
        let failed_days: Option<i64> = conn
            .query_row(
                "SELECT failed_cycle_cutoff_days FROM history_cleanup_policy
                 WHERE poll_group_id IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(failed_days, Some(30));

        // ...and re-running the runner is a no-op rather than an error.
        // `ALTER TABLE ADD COLUMN` would fail if 0002 were applied twice.
        apply_migrations(&conn, CURRENT_SCHEMA_VERSION).unwrap();
        assert_eq!(schema_version(&conn), CURRENT_SCHEMA_VERSION.to_string());
    }

    #[test]
    fn test_upgrade_to_v3_backfills_dataset_times() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        apply_migrations(&conn, 0).unwrap();
        // Rewind to v2 by hand: drop what 0003 adds, keep the rest.
        conn.execute_batch(
            "DROP TABLE poll_cycle_daily;
             ALTER TABLE history_cleanup_policy DROP COLUMN rollup_cutoff_days;
             ALTER TABLE history_cleanup_policy DROP COLUMN event_cutoff_days;
             UPDATE schema_meta SET value = '2' WHERE key = 'schema_version';
             INSERT INTO plc (id, name, host) VALUES (1, 'p', 'h');
             INSERT INTO poll_group (id, name, period_ms) VALUES (1, 'g', 100);
             INSERT INTO tag (id, plc_id, name, address, db_num, byte_offset, byte_size,
                              data_type, poll_group_id, created_ts, updated_ts)
             VALUES (1, 1, 't', 'DB1.DBW0', 1, 0, 2, 'i16', 1, 0, 0);
             INSERT INTO dataset (id, plc_id, name, state, created_ts, updated_ts)
             VALUES (1, 1, 'old', 'stopped', 100, 100),
                    (2, 1, 'empty', 'stopped', 200, 200),
                    (3, 1, 'live', 'active', 300, 300);
             INSERT INTO sample (dataset_id, tag_id, ts, vi) VALUES (1, 1, 150, 1), (1, 1, 170, 2);",
        )
        .unwrap();

        apply_migrations(&conn, 2).unwrap();
        let times = |id: i64| -> (Option<i64>, Option<i64>) {
            conn.query_row(
                "SELECT started_ts, stopped_ts FROM dataset WHERE id = ?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap()
        };
        assert_eq!(
            times(1),
            (Some(100), Some(170)),
            "stopped at its last sample"
        );
        assert_eq!(
            times(2),
            (Some(200), Some(200)),
            "no samples: stopped at its start"
        );
        assert_eq!(
            times(3),
            (Some(300), None),
            "an active dataset has not stopped"
        );
    }
}
