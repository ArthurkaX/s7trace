//! VACUUM with progress reports.
//!
//! SQLite reports no progress for VACUUM, which on a large file takes
//! minutes. It runs in two phases, and each leaves a trace that can be
//! measured:
//!
//! 1. It copies every used page of the database into a temporary one. The
//!    connection's page cache misses count the pages read; a progress
//!    handler samples them, since nested statements run this phase. They
//!    come to just under the used pages.
//! 2. It writes the temporary database back. Under WAL this goes through
//!    the `-wal` file, which grows to about the size of the result; it is
//!    truncated first, so its growth measures this phase alone and marks
//!    the end of the first.
//!
//! Both phases take about the same time, so each counts for half.

use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

use rusqlite::{ffi, Connection};

/// Share of the run spent reading, before writing back.
const READ_SHARE: f64 = 0.5;
/// VM instructions between progress handler calls.
const HANDLER_OPS: i32 = 1000;

/// How far a VACUUM has got.
#[derive(Debug, Clone, PartialEq)]
pub struct Progress {
    /// 0..=99; 100 is the end of the run, which reports nothing.
    pub percent: u8,
    pub writing: bool,
    pub elapsed: Duration,
    /// Time left at the rate so far, once there is a rate.
    pub eta: Option<Duration>,
}

impl Progress {
    fn new(
        pages_read: i64,
        wal_growth: u64,
        used_pages: i64,
        page_size: i64,
        elapsed: Duration,
    ) -> Self {
        let used = used_pages.max(1) as f64;
        let writing = wal_growth > 0;
        let read = if writing {
            1.0
        } else {
            (pages_read as f64 / used).min(1.0)
        };
        let written = (wal_growth as f64 / (used * page_size as f64)).min(1.0);
        let done = READ_SHARE * read + (1.0 - READ_SHARE) * written;
        Self {
            percent: (done * 100.0).floor().min(99.0) as u8,
            writing,
            elapsed,
            eta: (done >= 0.01).then(|| elapsed.mul_f64((1.0 - done) / done)),
        }
    }
}

impl std::fmt::Display for Progress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let phase = if self.writing {
            "writing back"
        } else {
            "reading"
        };
        write!(
            f,
            "{}% {phase}, {} elapsed",
            self.percent,
            minutes(self.elapsed)
        )?;
        match self.eta {
            Some(eta) => write!(f, ", about {} left", minutes(eta)),
            None => Ok(()),
        }
    }
}

/// `1h05m`, `4m07s`, `12s`.
fn minutes(d: Duration) -> String {
    let s = d.as_secs();
    match (s / 3600, s / 60 % 60, s % 60) {
        (0, 0, s) => format!("{s}s"),
        (0, m, s) => format!("{m}m{s:02}s"),
        (h, m, _) => format!("{h}h{m:02}m"),
    }
}

/// The connection handle, for the progress handler.
struct RawDb(*mut ffi::sqlite3);
// SAFETY: SQLite calls the progress handler on the thread running the
// statement, inside that call; the handle is used nowhere else.
unsafe impl Send for RawDb {}

impl RawDb {
    /// Page cache misses of the connection, across attached databases.
    fn cache_misses(&self, reset: bool) -> i64 {
        let (mut current, mut highwater) = (0, 0);
        // SAFETY: a valid handle; CACHE_MISS only reads counters.
        unsafe {
            ffi::sqlite3_db_status(
                self.0,
                ffi::SQLITE_DBSTATUS_CACHE_MISS,
                &mut current,
                &mut highwater,
                i32::from(reset),
            );
        }
        i64::from(current)
    }
}

/// Run VACUUM, calling `report` every `every` until it finishes.
pub fn vacuum_with_progress(
    conn: &Connection,
    every: Duration,
    report: impl Fn(&Progress) + Sync,
) -> rusqlite::Result<()> {
    let pragma = |p: &str| conn.query_row(p, [], |r| r.get::<_, i64>(0));
    let used_pages = pragma("PRAGMA page_count")? - pragma("PRAGMA freelist_count")?;
    let page_size = pragma("PRAGMA page_size")?;
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
    let wal = conn
        .path()
        .filter(|p| !p.is_empty())
        .map(|p| PathBuf::from(format!("{p}-wal")));
    let wal_size = || {
        wal.as_ref()
            .and_then(|p| std::fs::metadata(p).ok())
            .map_or(0, |m| m.len())
    };
    // Not zero if a reader kept the checkpoint from truncating it.
    let wal_start = wal_size();

    // SAFETY: the handle outlives the handler, which is removed below.
    let db = RawDb(unsafe { conn.handle() });
    db.cache_misses(true);
    let pages_read = Arc::new(AtomicI64::new(0));
    let sampled = Arc::clone(&pages_read);
    conn.progress_handler(
        HANDLER_OPS,
        Some(move || {
            sampled.store(db.cache_misses(false), Ordering::Relaxed);
            false
        }),
    );

    let started = Instant::now();
    let (done, finished) = mpsc::channel::<()>();
    let (wal_size, pages_read, report) = (&wal_size, &pages_read, &report);
    let result = std::thread::scope(|s| {
        s.spawn(move || {
            while finished.recv_timeout(every) == Err(mpsc::RecvTimeoutError::Timeout) {
                report(&Progress::new(
                    pages_read.load(Ordering::Relaxed),
                    wal_size().saturating_sub(wal_start),
                    used_pages,
                    page_size,
                    started.elapsed(),
                ));
            }
        });
        let result = conn.execute_batch("VACUUM");
        drop(done);
        result
    });
    conn.progress_handler(0, None::<fn() -> bool>);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn progress_is_half_reading_and_half_writing_back() {
        let at = |read, wal| Progress::new(read, wal, 1000, 4096, Duration::from_secs(60));
        let start = at(0, 0);
        assert_eq!((start.percent, start.writing, start.eta), (0, false, None));
        let p = at(500, 0);
        assert_eq!((p.percent, p.writing), (25, false));
        // A quarter done in a minute: three more.
        assert_eq!(p.eta, Some(Duration::from_secs(180)));
        // Reading ends just short of the used pages; the log growing
        // marks its end.
        assert_eq!((at(999, 0).percent, at(999, 0).writing), (49, false));
        assert_eq!((at(990, 4096).percent, at(990, 4096).writing), (50, true));
        let p = at(1000, 500 * 4096);
        assert_eq!((p.percent, p.writing), (75, true));
        assert_eq!(at(1000, 2000 * 4096).percent, 99);
        assert_eq!(
            p.to_string(),
            "75% writing back, 1m00s elapsed, about 20s left"
        );
    }

    #[test]
    fn durations_read_as_minutes() {
        let s = |n| minutes(Duration::from_secs(n));
        assert_eq!(
            (s(0), s(59), s(61), s(3599)),
            ("0s".into(), "59s".into(), "1m01s".into(), "59m59s".into())
        );
        assert_eq!(s(3600 + 5 * 60 + 9), "1h05m");
    }

    #[test]
    fn a_vacuum_reports_rising_progress_and_shrinks_the_file() {
        let dir =
            std::env::temp_dir().join(format!("s7trace-vacuum-progress-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE t (a INTEGER, b BLOB);
             CREATE INDEX t_a ON t (a);
             WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200000)
             INSERT INTO t SELECT i, randomblob(64) FROM n;
             DELETE FROM t WHERE a % 2 = 0;",
        )
        .unwrap();
        let pages = |c: &Connection| {
            c.query_row("PRAGMA page_count", [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        let before = pages(&conn);

        let reports = Mutex::new(Vec::new());
        vacuum_with_progress(&conn, Duration::from_millis(1), |p| {
            reports.lock().unwrap().push(p.percent)
        })
        .unwrap();

        assert!(pages(&conn) < before * 3 / 4);
        let reports = reports.into_inner().unwrap();
        assert!(!reports.is_empty());
        assert!(reports.windows(2).all(|w| w[0] <= w[1]), "{reports:?}");
        assert!(*reports.last().unwrap() > 0, "{reports:?}");
        drop(conn);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
