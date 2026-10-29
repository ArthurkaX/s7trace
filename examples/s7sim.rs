//! A standalone S7 PLC simulator, for scripts (`scripts/e2e-remote.sh`).
//!
//! Usage: `cargo run --example s7sim -- --port N [--pdu 240] [--max-items K]
//! [--db 1:64 ...]`. Without `--db` it serves DB1 to DB3, 1024 bytes each,
//! zeroed. It prints `listening on 127.0.0.1:N` once it accepts connections
//! and runs until SIGTERM or Ctrl+C.

#[path = "../tests/support/s7sim.rs"]
mod s7sim;

use s7sim::{Sim, SimConfig};
use std::io::Write;

fn main() {
    let cfg_and_port = parse_args(std::env::args().skip(1));
    let (port, cfg) = match cfg_and_port {
        Ok(v) => v,
        Err(e) => {
            eprintln!("s7sim: {e}");
            eprintln!("usage: s7sim --port N [--pdu 480] [--max-items K] [--db NUM:SIZE ...]");
            std::process::exit(2);
        }
    };
    let sim = Sim::start_on(port, cfg);
    println!("listening on 127.0.0.1:{}", sim.port());
    let _ = std::io::stdout().flush();
    // The default SIGTERM and SIGINT action ends the process; nothing to
    // clean up beyond the sockets the kernel closes.
    loop {
        std::thread::park();
    }
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<(u16, SimConfig), String> {
    let mut port = None;
    let mut cfg = SimConfig::default();
    while let Some(arg) = args.next() {
        let mut value = || args.next().ok_or_else(|| format!("{arg} needs a value"));
        match arg.as_str() {
            "--port" => port = Some(parse(&value()?, "--port")?),
            "--pdu" => cfg.pdu = parse(&value()?, "--pdu")?,
            "--max-items" => cfg.max_items_per_response = Some(parse(&value()?, "--max-items")?),
            "--db" => {
                let v = value()?;
                let (num, size) = v
                    .split_once(':')
                    .ok_or_else(|| format!("--db {v}: expected NUM:SIZE"))?;
                cfg.dbs.push((parse(num, "--db")?, parse(size, "--db")?));
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    if cfg.dbs.is_empty() {
        cfg.dbs = vec![(1, 1024), (2, 1024), (3, 1024)];
    }
    Ok((port.ok_or("--port is required")?, cfg))
}

fn parse<T: std::str::FromStr>(s: &str, flag: &str) -> Result<T, String> {
    s.parse().map_err(|_| format!("{flag}: invalid value {s}"))
}
