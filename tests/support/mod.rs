//! Shared helpers for the integration tests: the PLC simulator, a temp
//! directory, and the `s7trace` server binary run as a child process.

#![allow(dead_code)]

pub mod s7sim;

use std::fs::File;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

/// Generous timeout for anything that has to happen eventually.
pub const WAIT: Duration = Duration::from_secs(30);

pub const BIN: &str = env!("CARGO_BIN_EXE_s7trace");

/// Poll `check` every 50 ms until it returns `Some`, or give up after `timeout`.
pub fn poll_until<T>(timeout: Duration, mut check: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(v) = check() {
            return Some(v);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Like [`poll_until`], but panic on timeout.
pub fn wait_for<T>(what: &str, timeout: Duration, check: impl FnMut() -> Option<T>) -> T {
    poll_until(timeout, check)
        .unwrap_or_else(|| panic!("timed out after {timeout:?} waiting for {what}"))
}

/// A free TCP port on 127.0.0.1. The port is released before returning, so
/// another process can in principle take it; the window is tiny.
pub fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .and_then(|l| l.local_addr())
        .expect("find a free port")
        .port()
}

/// A directory under the cargo target tmp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new(name: &str) -> TempDir {
        static SEQ: AtomicU32 = AtomicU32::new(0);
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        TempDir(dir)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Run `s7trace` with `args` against `db`, without any server env leaking in.
pub fn s7trace(db: &Path, args: &[&str]) -> Output {
    let mut cmd = Command::new(BIN);
    clean_env(&mut cmd);
    cmd.arg("--db").arg(db).args(args);
    cmd.output().expect("run s7trace")
}

/// Run `s7trace` and return stdout, panicking with its output on failure.
pub fn s7trace_ok(db: &Path, args: &[&str]) -> String {
    let out = s7trace(db, args);
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    assert!(
        out.status.success(),
        "s7trace {args:?} failed ({}):\n{stdout}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    stdout
}

/// Seed the database through `admin-sql`, as `scripts/e2e-remote.sh` does.
pub fn admin_sql(db: &Path, sql: &str) {
    s7trace_ok(db, &["--local-db", "admin-sql", sql]);
}

fn clean_env(cmd: &mut Command) {
    for var in [
        "S7TRACE_DB",
        "S7TRACE_SERVER",
        "S7TRACE_PORT",
        "S7TRACE_JSON",
        "S7TRACE_PLC_BACKEND",
        "S7TRACE_MULTI_BATCH_MAX",
    ] {
        cmd.env_remove(var);
    }
}

/// Microseconds since the Unix epoch, the time unit of the s7trace schema.
pub fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

/// Open the s7trace database read-only, next to the running server.
pub fn open_db(db: &Path) -> rusqlite::Connection {
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open s7trace database");
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// The `s7trace server` binary, running as a child process.
pub struct Server {
    child: Option<Child>,
    pub http_port: u16,
    pub log: PathBuf,
}

impl Server {
    /// Start the server on `db` with the HTTP transport on a free port, and
    /// wait until that port accepts connections.
    pub fn start(db: &Path) -> Server {
        Server::start_with_env(db, &[])
    }

    /// [`Server::start`] with extra environment variables for the server.
    pub fn start_with_env(db: &Path, env: &[(&str, &str)]) -> Server {
        let http_port = free_port();
        let log = db.with_extension("server.log");
        let log_file = File::create(&log).expect("create server log");
        let mut cmd = Command::new(BIN);
        clean_env(&mut cmd);
        cmd.envs(env.iter().copied());
        cmd.arg("--db")
            .arg(db)
            .args(["server", "--noui", "--no-startup-vacuum", "--http-bind"])
            .arg(format!("127.0.0.1:{http_port}"))
            .stdin(Stdio::null())
            .stdout(log_file.try_clone().unwrap())
            .stderr(log_file);
        let child = cmd.spawn().expect("spawn s7trace server");
        let mut server = Server {
            child: Some(child),
            http_port,
            log,
        };
        wait_for("the s7trace HTTP transport", WAIT, || {
            if let Some(status) = server.child.as_mut().unwrap().try_wait().unwrap() {
                panic!("s7trace server exited ({status}):\n{}", server.log_text());
            }
            TcpStream::connect(("127.0.0.1", http_port)).ok()
        });
        server
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.http_port)
    }

    pub fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// [`wait_for`] with [`WAIT`], showing the end of the server log on timeout.
    pub fn wait<T>(&self, what: &str, check: impl FnMut() -> Option<T>) -> T {
        poll_until(WAIT, check).unwrap_or_else(|| {
            let log = self.log_text();
            let tail: Vec<&str> = log.lines().rev().take(40).collect();
            let tail: Vec<&str> = tail.into_iter().rev().collect();
            panic!(
                "timed out after {WAIT:?} waiting for {what}; server log tail:\n{}",
                tail.join("\n")
            )
        })
    }

    /// Stop with SIGTERM (Unix) and wait for a clean exit.
    pub fn stop(mut self) {
        let mut child = self.child.take().unwrap();
        terminate(&mut child);
        let status = wait_for("the s7trace server to exit", WAIT, || {
            child.try_wait().unwrap()
        });
        #[cfg(unix)]
        assert!(
            status.success(),
            "s7trace server did not exit cleanly ({status}):\n{}",
            self.log_text()
        );
        let _ = status;
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        // Reached on a failed test: do not leave the child behind.
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

#[cfg(unix)]
fn terminate(child: &mut Child) {
    // Only ever the PID this helper spawned.
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "SIGTERM to the s7trace server failed");
}

#[cfg(not(unix))]
fn terminate(child: &mut Child) {
    let _ = child.kill();
}
