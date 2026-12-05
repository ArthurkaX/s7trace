//! The `s7trace` server binary (default backend, turbos7) and the remote CLI
//! against the S7 simulator.

mod support;

use rusqlite::OptionalExtension;
use std::path::Path;
use support::s7sim::{PduKind, RequestLog, Sim, SimConfig, RC_ADDRESS_OUT_OF_RANGE, RC_SUCCESS};
use support::{admin_sql, now_us, open_db, s7trace, s7trace_ok, Server, TempDir};

fn sim_config() -> SimConfig {
    SimConfig {
        dbs: vec![(1, 64), (2, 64)],
        ..SimConfig::default()
    }
}

/// A tag of the seeded configuration, the bytes the simulator holds for it
/// and the value s7trace must record.
struct Tag {
    name: &'static str,
    db: u16,
    byte: usize,
    bit: Option<u8>,
    data_type: &'static str,
    bytes: Vec<u8>,
    vi: Option<i64>,
    vf: Option<f64>,
}

impl Tag {
    fn address(&self) -> String {
        match (self.bit, self.bytes.len()) {
            (Some(bit), _) => format!("DB{}.DBX{}.{bit}", self.db, self.byte),
            (None, 2) => format!("DB{}.DBW{}", self.db, self.byte),
            _ => format!("DB{}.DBD{}", self.db, self.byte),
        }
    }

    fn size(&self) -> usize {
        self.bytes.len()
    }
}

fn int(
    name: &'static str,
    db: u16,
    byte: usize,
    data_type: &'static str,
    bytes: &[u8],
    v: i64,
) -> Tag {
    Tag {
        name,
        db,
        byte,
        bit: None,
        data_type,
        bytes: bytes.to_vec(),
        vi: Some(v),
        vf: None,
    }
}

fn bit(name: &'static str, db: u16, byte: usize, bit: u8, byte_value: u8) -> Tag {
    Tag {
        name,
        db,
        byte,
        bit: Some(bit),
        data_type: "bool",
        bytes: vec![byte_value],
        vi: Some(((byte_value >> bit) & 1) as i64),
        vf: None,
    }
}

/// Every type s7trace supports, over two DBs. The two DB1.DBX0 bits share
/// one byte; `write_values` writes it once.
fn tags() -> Vec<Tag> {
    vec![
        bit("bit_on", 1, 0, 2, 0b0000_0101),
        bit("bit_off", 1, 0, 1, 0b0000_0101),
        int("i16", 1, 2, "i16", &(-12345i16).to_be_bytes(), -12345),
        int("u16", 1, 4, "u16", &54321u16.to_be_bytes(), 54321),
        int(
            "i32",
            1,
            8,
            "i32",
            &(-123_456_789i32).to_be_bytes(),
            -123_456_789,
        ),
        int(
            "u32",
            2,
            0,
            "u32",
            &3_000_000_000u32.to_be_bytes(),
            3_000_000_000,
        ),
        Tag {
            name: "f32",
            db: 2,
            byte: 4,
            bit: None,
            data_type: "f32",
            bytes: (-1234.5f32).to_be_bytes().to_vec(),
            vi: None,
            vf: Some(-1234.5),
        },
        bit("bit_high", 2, 9, 7, 0b1000_0000),
    ]
}

fn write_values(sim: &Sim, tags: &[Tag]) {
    for t in tags {
        sim.write(t.db, t.byte, &t.bytes);
    }
}

/// Seed one PLC, one 100 ms poll group, `tags` with the periodic hook in an
/// enabled metric set, and an active dataset, all through `admin-sql`.
fn seed(db: &Path, plc_host: &str, tags: &[Tag]) {
    let now = now_us();
    let tag_rows: Vec<String> = tags
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let bit = t.bit.map_or("NULL".to_string(), |b| b.to_string());
            format!(
                "({id}, 1, '{name}', '{addr}', {db}, {byte}, {bit}, {size}, '{ty}', 'state', 1, \
                 'periodic', 'periodic', 1, 0, 1, 0, 'pending', {now}, {now})",
                id = i + 1,
                name = t.name,
                addr = t.address(),
                db = t.db,
                byte = t.byte,
                size = t.size(),
                ty = t.data_type,
            )
        })
        .collect();
    let set_rows: Vec<String> = (1..=tags.len())
        .map(|id| format!("(1, {id}, 1, {now})"))
        .collect();
    admin_sql(
        db,
        &format!(
            "INSERT INTO plc (id, name, host, rack, slot, enabled) VALUES (1, 'sim', '{plc_host}', 0, 2, 1);
             INSERT INTO poll_group (id, name, period_ms, enabled) VALUES (1, 'fast', 100, 1);
             INSERT INTO metric_set (id, plc_id, name, enabled, created_ts, updated_ts)
                 VALUES (1, 1, 'all', 1, {now}, {now});
             INSERT INTO tag (id, plc_id, name, address, db_num, byte_offset, bit_offset, byte_size,
                 data_type, value_role, poll_group_id, store_mode, storage_hook, enabled, bad,
                 desired_version, applied_version, apply_state, created_ts, updated_ts)
                 VALUES {tags};
             INSERT INTO metric_set_tag (metric_set_id, tag_id, plc_id, created_ts) VALUES {sets};
             INSERT INTO dataset (id, plc_id, name, state, started_ts, created_ts, updated_ts)
                 VALUES (1, 1, 'sim_test', 'active', {now}, {now}, {now});
             INSERT INTO dataset_metric_set (dataset_id, metric_set_id, plc_id, created_ts)
                 VALUES (1, 1, 1, {now});",
            tags = tag_rows.join(",\n"),
            sets = set_rows.join(", "),
        ),
    );
}

/// The newest sample of a tag at or after `since_us`: (vi, vf).
fn latest_sample(
    conn: &rusqlite::Connection,
    tag: &str,
    since_us: i64,
) -> Option<(Option<i64>, Option<f64>)> {
    conn.query_row(
        "SELECT s.vi, s.vf FROM sample s JOIN tag t ON t.id = s.tag_id
         WHERE t.name = ?1 AND s.ts >= ?2 ORDER BY s.rowid DESC LIMIT 1",
        rusqlite::params![tag, since_us],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .unwrap()
}

/// Wait until every tag has a sample at or after `since_us` carrying the
/// value it must have.
fn wait_for_values(server: &Server, db: &Path, tags: &[Tag], since_us: i64, what: &str) {
    let conn = open_db(db);
    server.wait(what, || {
        tags.iter()
            .all(|t| latest_sample(&conn, t.name, since_us) == Some((t.vi, t.vf)))
            .then_some(())
    });
}

/// (bad, bad_class) of every tag.
fn bad_states(db: &Path) -> Vec<(i64, Option<String>)> {
    let conn = open_db(db);
    let mut stmt = conn
        .prepare("SELECT bad, bad_class FROM tag ORDER BY id")
        .unwrap();
    let rows = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    rows
}

#[test]
fn records_every_type_and_follows_changes() {
    let dir = TempDir::new("sim-server-record");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);

    wait_for_values(&server, &db, &tags, 0, "samples of every tag");

    // A changed value reaches a new sample.
    let changed = [
        int("i16", 1, 2, "i16", &4321i16.to_be_bytes(), 4321),
        int("u32", 2, 0, "u32", &7u32.to_be_bytes(), 7),
        bit("bit_high", 2, 9, 7, 0),
    ];
    let since = now_us();
    write_values(&sim, &changed);
    wait_for_values(
        &server,
        &db,
        &changed,
        since,
        "samples with the changed values",
    );

    assert!(
        bad_states(&db).iter().all(|(bad, _)| *bad == 0),
        "{:?}",
        bad_states(&db)
    );
    // Every cycle stored samples, yet each read layout has one span row,
    // shared by all of them.
    let conn = open_db(&db);
    let cycles = || {
        scalar(
            &conn,
            "SELECT COUNT(DISTINCT cycle_id) FROM sample WHERE span_id IS NOT NULL",
        )
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while cycles() < 5 && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    assert!(cycles() >= 5, "{} cycles", cycles());
    assert_eq!(
        scalar(&conn, "SELECT COUNT(*) FROM read_span"),
        scalar(
            &conn,
            "SELECT COUNT(*) FROM (SELECT DISTINCT plc_id, poll_group_id, db_num,
                                  byte_offset, byte_len FROM read_span)"
        )
    );
    let unknown = sim.unknown_requests();
    assert!(unknown.is_empty(), "unknown PDUs: {unknown:#?}");
    server.stop();
}

/// (connectivity, last_error) of the PLC.
fn plc_state(db: &Path) -> (String, Option<String>) {
    open_db(db)
        .query_row(
            "SELECT connectivity, last_error FROM plc WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

/// A lost link is a PLC state, not a tag fault: s7trace marks the PLC
/// offline and records the failed cycles as `disconnected`, but leaves the
/// tags good (marking them bad would drop them from the read plan).
#[test]
fn records_the_link_loss_and_resumes_when_the_plc_returns() {
    let dir = TempDir::new("sim-server-reconnect");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let port = sim.port();
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);
    wait_for_values(&server, &db, &tags, 0, "samples of every tag");
    assert_eq!(plc_state(&db), ("online".to_string(), None));
    assert!(sim.unknown_requests().is_empty());

    let stopped = now_us();
    sim.stop();
    server.wait("the PLC offline with a disconnected error", || {
        let (connectivity, error) = plc_state(&db);
        (connectivity == "offline" && error.is_some_and(|e| e.starts_with("disconnected:")))
            .then_some(())
    });
    let failed: i64 = open_db(&db)
        .query_row(
            "SELECT COUNT(*) FROM poll_cycle WHERE ok = 0 AND error LIKE 'disconnected:%' AND started_ts >= ?1",
            [stopped],
            |r| r.get(0),
        )
        .unwrap();
    assert!(failed >= 1, "no failed poll cycle recorded");
    assert!(
        bad_states(&db).iter().all(|(bad, _)| *bad == 0),
        "{:?}",
        bad_states(&db)
    );

    // The PLC comes back on the same port, with its memory set again.
    let since = now_us();
    let sim = Sim::start_on(port, sim_config());
    write_values(&sim, &tags);
    wait_for_values(&server, &db, &tags, since, "samples after the PLC returned");
    server.wait("the PLC online again", || {
        (plc_state(&db) == ("online".to_string(), None)).then_some(())
    });
    assert!(bad_states(&db).iter().all(|(bad, _)| *bad == 0));
    assert!(sim.unknown_requests().is_empty());
    server.stop();
    sim.stop();
}

/// What `scripts/e2e-remote.sh` checks, with a live PLC instead of none.
#[test]
fn remote_cli_against_a_live_plc() {
    let dir = TempDir::new("sim-server-remote");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    sim.write(1, 0, &(-321i16).to_be_bytes());
    sim.write(1, 10, &[0b0000_0010]);
    admin_sql(
        &db,
        &format!(
            "INSERT INTO plc (name, host, rack, slot, enabled) VALUES ('test_plc', '{}', 0, 2, 1);
             INSERT INTO poll_group (name, period_ms, enabled) VALUES ('fast', 100, 1);",
            sim.host()
        ),
    );
    let server = Server::start(&db);
    let url = server.url();
    let remote = |args: &[&str]| {
        let mut all = vec!["-r", url.as_str(), "--remote-timeout-ms", "10000"];
        all.extend_from_slice(args);
        all.into_iter().map(String::from).collect::<Vec<_>>()
    };
    let run_ok = |args: &[&str]| {
        let args = remote(args);
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        s7trace_ok(&db, &args)
    };

    let status = run_ok(&["status", "--format", "json"]);
    assert!(status.contains("\"service\":\"s7trace\""), "{status}");

    for (name, address, ty) in [
        ("counter.entries", "DB1.DBW0", "i16"),
        ("flag.section_run", "DB1.DBX10.1", "bool"),
    ] {
        let out = run_ok(&[
            "tag-add",
            "--plc",
            "test_plc",
            "--name",
            name,
            "--address",
            address,
            "--type",
            ty,
            "--poll-group",
            "fast",
            "--storage-hook",
            "on_change",
        ]);
        assert!(
            out.contains("success") && !out.contains("bad_class"),
            "{name}: {out}"
        );
    }

    // A DB the PLC does not have is refused with the item error.
    let args = remote(&[
        "tag-add",
        "--plc",
        "test_plc",
        "--name",
        "missing",
        "--address",
        "DB77.DBW0",
        "--type",
        "i16",
        "--poll-group",
        "fast",
    ]);
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let out = s7trace(&db, &args);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!out.status.success(), "{text}");
    assert!(text.contains("bad_class=address_out_of_range"), "{text}");

    let status = run_ok(&["status", "--format", "json"]);
    assert!(status.contains("\"tags\""), "{status}");

    let read = run_ok(&[
        "--json",
        "read",
        "--plc",
        "test_plc",
        "--address",
        "DB1.DBW0",
        "--type",
        "i16",
    ]);
    assert!(
        read.contains("\"ok\":true") && read.contains("\"value_i\":-321"),
        "{read}"
    );

    // A bool read is the addressed bit, not "byte != 0": 0x39 has set and
    // clear bits on both sides of every bit.
    sim.write(1, 20, &[0x39]);
    for bit in 0..8u8 {
        let address = format!("DB1.DBX20.{bit}");
        let out = run_ok(&[
            "--json",
            "read",
            "--plc",
            "test_plc",
            "--address",
            &address,
            "--type",
            "bool",
        ]);
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(
            v["result"]["value_i"],
            i64::from((0x39u8 >> bit) & 1),
            "{address}: {out}"
        );
    }

    // Tags as stored: the two good ones not bad, the missing DB bad.
    let conn = open_db(&db);
    let mut stmt = conn
        .prepare("SELECT name, bad, COALESCE(bad_class, '-') FROM tag ORDER BY id")
        .unwrap();
    let rows: Vec<(String, i64, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            ("counter.entries".into(), 0, "-".into()),
            ("flag.section_run".into(), 0, "-".into()),
            ("missing".into(), 1, "address_out_of_range".into()),
        ]
    );
    // Every queued command ran: none pending.
    let pending: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM command_request WHERE state IN ('pending', 'running')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(pending, 0);

    let unknown = sim.unknown_requests();
    assert!(unknown.is_empty(), "unknown PDUs: {unknown:#?}");
    server.stop();
}

/// A tag past the end of a DB, read in one block with a good neighbour: the
/// block read fails every cycle until the bad tag is out of the plan. The
/// poller reports it every 100 ms cycle; that must not keep pushing the plan
/// rebuild back (the apply is debounced by 1.5 s), or the neighbour never
/// gets a value.
#[test]
fn a_bad_tag_in_a_block_read_leaves_the_plan_and_frees_its_neighbour() {
    let dir = TempDir::new("sim-server-bad-block");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let good = vec![int("near_end", 1, 60, "i16", &(-5i16).to_be_bytes(), -5)];
    write_values(&sim, &good);
    let mut all = good;
    // DB1 is 64 bytes long: DBW64 is past it, 2 bytes after `near_end`, so
    // the planner merges both into one block read.
    all.push(int("past_end", 1, 64, "i16", &[0, 0], 0));
    seed(&db, &sim.host(), &all);
    let server = Server::start(&db);

    server.wait("the offending tag marked bad", || {
        (bad_states(&db) == vec![(0, None), (1, Some("address_out_of_range".into()))]).then_some(())
    });
    let good = &all[..1];
    wait_for_values(&server, &db, good, 0, "a sample of the good neighbour");
    // Once out of the plan the cycles succeed again.
    server.wait("successful cycles", || {
        let ok: i64 = open_db(&db)
            .query_row("SELECT COUNT(*) FROM poll_cycle WHERE ok = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        (ok >= 3).then_some(())
    });
    assert!(sim.unknown_requests().is_empty());
    server.stop();
}

/// Failed poll cycles recorded since `since_us`: (count, first error).
fn failed_cycles(db: &Path, since_us: i64) -> (i64, Option<String>) {
    open_db(db)
        .query_row(
            "SELECT COUNT(*), MIN(error) FROM poll_cycle WHERE ok = 0 AND started_ts >= ?1",
            [since_us],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

/// The PLC answers one item of a multi-read with an error (an offset past
/// the end of the DB). The other items of that read, and the reads of other
/// DBs, keep their values in the same cycle; only the offending tag is
/// marked bad, with the address class.
#[test]
fn one_bad_item_in_a_multi_read_fails_only_its_tag() {
    let dir = TempDir::new("sim-server-bad-item");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let good = vec![
        int("good_a", 1, 0, "i16", &111i16.to_be_bytes(), 111),
        int("good_b", 1, 40, "i16", &222i16.to_be_bytes(), 222),
        int("other_db", 2, 0, "u16", &333u16.to_be_bytes(), 333),
    ];
    write_values(&sim, &good);
    let mut all = good;
    // DB1 is 64 bytes long.
    all.insert(2, int("past_end", 1, 200, "i16", &[0, 0], 0));
    seed(&db, &sim.host(), &all);
    let server = Server::start(&db);

    let good: Vec<Tag> = all.into_iter().filter(|t| t.name != "past_end").collect();
    wait_for_values(&server, &db, &good, 0, "samples of the good tags");
    server.wait("the offending tag marked bad", || {
        (bad_states(&db)
            == vec![
                (0, None),
                (0, None),
                (1, Some("address_out_of_range".into())),
                (0, None),
            ])
        .then_some(())
    });
    // The first read of DB1 was one multi-read with the bad item in it.
    let first = sim
        .read_vars()
        .into_iter()
        .find(|r| matches!(&r.kind, PduKind::ReadVar { items, .. } if *items == 3));
    assert!(
        matches!(first, Some(RequestLog { kind: PduKind::ReadVar { return_codes, .. }, .. })
            if return_codes == vec![RC_SUCCESS, RC_SUCCESS, RC_ADDRESS_OUT_OF_RANGE]),
        "{:#?}",
        sim.read_vars()
    );
    // No cycle failed: the bad item is not a link or a batch error.
    assert_eq!(failed_cycles(&db, 0), (0, None));
    assert_eq!(plc_state(&db), ("online".to_string(), None));
    assert!(sim.unknown_requests().is_empty());
    server.stop();
}

/// Answers whose data section is cut short are protocol errors: the tags
/// they cover are marked bad, and no empty or zero value is recorded as good.
#[test]
fn short_answers_record_nothing_and_mark_the_tags_bad() {
    let dir = TempDir::new("sim-server-short");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    sim.truncate_answers(Some(2));
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);

    server.wait("every tag marked bad as a protocol error", || {
        bad_states(&db)
            .iter()
            .all(|b| *b == (1, Some("protocol_error".to_string())))
            .then_some(())
    });
    let samples: i64 = open_db(&db)
        .query_row("SELECT COUNT(*) FROM sample", [], |r| r.get(0))
        .unwrap();
    assert_eq!(samples, 0, "a short answer was recorded as a value");
    assert!(sim.unknown_requests().is_empty());
    server.stop();
}

/// The same through the legacy rust7 backend: an answer with an intact item
/// header and no data used to read as zeros and be recorded as good values.
/// Now the tags are marked bad as protocol errors, and the connection, still in
/// step, serves the whole answers that follow.
#[test]
fn rust7_header_only_answers_mark_the_tags_bad_and_the_stream_stays_in_step() {
    let dir = TempDir::new("sim-server-short-rust7");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    sim.truncate_answers(Some(4));
    seed(&db, &sim.host(), &tags);
    let server = Server::start_with_env(&db, &[("S7TRACE_PLC_BACKEND", "rust7")]);

    server.wait("every tag marked bad as a protocol error", || {
        bad_states(&db)
            .iter()
            .all(|b| *b == (1, Some("protocol_error".to_string())))
            .then_some(())
    });
    let samples: i64 = open_db(&db)
        .query_row("SELECT COUNT(*) FROM sample", [], |r| r.get(0))
        .unwrap();
    assert_eq!(samples, 0, "a header-only answer was recorded as a value");
    let connections = sim.connection_count();
    assert!(sim.unknown_requests().is_empty());

    // Whole answers again: a one-off read gets the real value on the same
    // connection, without a reconnect.
    sim.truncate_answers(None);
    let url = server.url();
    let out = s7trace_ok(
        &db,
        &[
            "-r",
            &url,
            "--json",
            "read",
            "--plc",
            "sim",
            "--address",
            "DB1.DBW0",
            "--type",
            "i16",
        ],
    );
    let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    let held = i16::from_be_bytes(sim.read(1, 0, 2).try_into().unwrap());
    assert_eq!(v["result"]["value_i"], held, "{out}");
    assert_eq!(sim.connection_count(), connections, "reconnected");
    server.stop();
    sim.stop();
}

fn count_samples(db: &Path, tag: &str, since_us: i64) -> i64 {
    open_db(db)
        .query_row(
            "SELECT COUNT(*) FROM sample s JOIN tag t ON t.id = s.tag_id
             WHERE t.name = ?1 AND s.ts >= ?2",
            rusqlite::params![tag, since_us],
            |r| r.get(0),
        )
        .unwrap()
}

/// `status --format json` of the running server, the object of the PLC `sim`.
fn plc_status(server: &Server, db: &Path) -> serde_json::Value {
    let url = server.url();
    let out = s7trace_ok(db, &["-r", url.as_str(), "status", "--format", "json"]);
    let status: serde_json::Value = serde_json::from_str(out.trim()).expect("status json");
    status["plcs"]
        .as_array()
        .and_then(|plcs| plcs.iter().find(|p| p["name"] == "sim"))
        .unwrap_or_else(|| panic!("no PLC 'sim' in {status}"))
        .clone()
}

/// The PLC dies between request and answer (it reads every Read Var and
/// closes the socket, on each reconnect too) and later recovers. The gap is
/// visible, not papered over: no samples are written during the outage,
/// `sample-export` has none either, and `status` shows the PLC offline with
/// the time of its last good cycle. The tags stay good (the link, not a tag,
/// is at fault).
#[test]
fn a_mid_read_outage_is_a_gap_in_the_export_and_offline_in_status() {
    let dir = TempDir::new("sim-server-gap");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);
    wait_for_values(&server, &db, &tags, 0, "samples of every tag");
    assert_eq!(plc_status(&server, &db)["connectivity"], "online");

    sim.drop_before_answering(usize::MAX / 2);
    server.wait("the PLC offline", || {
        (plc_state(&db).0 == "offline").then_some(())
    });
    let offline_seen = now_us();
    let during = plc_status(&server, &db);
    assert_eq!(during["connectivity"], "offline", "{during}");
    assert!(
        during["last_error"].as_str().is_some_and(|e| !e.is_empty()),
        "{during}"
    );
    // Not "ok" and not "connected" even in the first seconds, while the last
    // good cycle is still inside the staleness window.
    assert_eq!(during["health"], "unavailable", "{during}");
    assert_eq!(during["connected"], false, "{during}");
    let last_ok = during["last_ok_ts"].as_i64().expect("last_ok_ts");
    assert!(last_ok <= offline_seen, "{during}");
    assert_eq!(count_samples(&db, "i16", offline_seen), 0);

    // The outage goes on; nothing is recorded or invented meanwhile.
    std::thread::sleep(std::time::Duration::from_millis(2500));
    assert_eq!(count_samples(&db, "i16", offline_seen), 0);
    assert!(sim.dropped_reads() >= 2, "reconnects were not attempted");
    let later = plc_status(&server, &db);
    assert_eq!(later["last_ok_ts"].as_i64(), Some(last_ok), "{later}");
    assert!(
        bad_states(&db).iter().all(|(bad, _)| *bad == 0),
        "{:?}",
        bad_states(&db)
    );

    // The PLC answers again.
    sim.drop_before_answering(0);
    let resumed_after = now_us();
    wait_for_values(&server, &db, &tags, resumed_after, "samples after recovery");
    server.wait("the PLC online again", || {
        (plc_state(&db) == ("online".to_string(), None)).then_some(())
    });

    // The export has a hole where the outage was.
    let url = server.url();
    let out_file = dir.path().join("export.jsonl");
    let out_arg = out_file.to_str().unwrap().to_string();
    let until = (now_us() + 3_600_000_000).to_string();
    let summary = s7trace_ok(
        &db,
        &[
            "-r",
            url.as_str(),
            "--json",
            "sample-export",
            "--tag",
            "i16",
            "--since",
            "0",
            "--until",
            until.as_str(),
            "--out",
            out_arg.as_str(),
        ],
    );
    assert!(summary.contains("\"ok\":true"), "{summary}");
    let rows: Vec<serde_json::Value> = std::fs::read_to_string(&out_file)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let times: Vec<i64> = rows.iter().map(|r| r["ts"].as_i64().unwrap()).collect();
    assert!(times.windows(2).all(|w| w[0] <= w[1]), "not in time order");
    assert!(
        times
            .iter()
            .all(|&t| t < offline_seen || t >= resumed_after),
        "samples inside the outage"
    );
    let biggest_gap = times.windows(2).map(|w| w[1] - w[0]).max().unwrap();
    assert!(
        biggest_gap >= 2_000_000,
        "no gap of the outage's length: {biggest_gap} us"
    );
    // Before and after the outage, the recorded cadence is the poll period.
    assert!(times.iter().any(|&t| t < offline_seen));
    assert!(times.iter().any(|&t| t >= resumed_after));
    assert!(sim.unknown_requests().is_empty());
    server.stop();
}

fn f32_tag(name: &'static str, byte: usize, v: f32) -> Tag {
    Tag {
        name,
        db: 2,
        byte,
        bit: None,
        data_type: "f32",
        bytes: v.to_be_bytes().to_vec(),
        vi: None,
        vf: Some(v as f64),
    }
}

/// Export every tag of the PLC with `sample-export` into a JSON Lines file
/// and return the rows per tag name.
fn export_rows(
    server: &Server,
    db: &Path,
    dir: &Path,
    names: &[&str],
) -> std::collections::HashMap<String, Vec<serde_json::Value>> {
    let url = server.url();
    let out_file = dir.join("export-all.jsonl");
    let out_arg = out_file.to_str().unwrap().to_string();
    let until = (now_us() + 3_600_000_000).to_string();
    let mut args = vec!["-r", url.as_str(), "--json", "sample-export"];
    for n in names {
        args.extend(["--tag", n]);
    }
    args.extend([
        "--since",
        "0",
        "--until",
        until.as_str(),
        "--out",
        out_arg.as_str(),
    ]);
    s7trace_ok(db, &args);
    let mut by_tag: std::collections::HashMap<String, Vec<serde_json::Value>> = Default::default();
    for line in std::fs::read_to_string(&out_file).unwrap().lines() {
        let row: serde_json::Value = serde_json::from_str(line).unwrap();
        by_tag
            .entry(row["tag"].as_str().unwrap().to_string())
            .or_default()
            .push(row);
    }
    by_tag
}

#[test]
fn edge_values_round_trip_through_recording_and_export() {
    let dir = TempDir::new("sim-server-edges");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(SimConfig {
        dbs: vec![(1, 64), (2, 128)],
        ..SimConfig::default()
    });
    let tags = vec![
        int(
            "i16_min",
            1,
            0,
            "i16",
            &i16::MIN.to_be_bytes(),
            i16::MIN as i64,
        ),
        int(
            "i16_max",
            1,
            2,
            "i16",
            &i16::MAX.to_be_bytes(),
            i16::MAX as i64,
        ),
        int("i16_m1", 1, 4, "i16", &(-1i16).to_be_bytes(), -1),
        int(
            "u16_max",
            1,
            6,
            "u16",
            &u16::MAX.to_be_bytes(),
            u16::MAX as i64,
        ),
        int("u16_0", 1, 8, "u16", &0u16.to_be_bytes(), 0),
        int(
            "i32_min",
            1,
            10,
            "i32",
            &i32::MIN.to_be_bytes(),
            i32::MIN as i64,
        ),
        int(
            "i32_max",
            1,
            14,
            "i32",
            &i32::MAX.to_be_bytes(),
            i32::MAX as i64,
        ),
        int(
            "u32_max",
            1,
            18,
            "u32",
            &u32::MAX.to_be_bytes(),
            u32::MAX as i64,
        ),
        int(
            "u32_hi",
            1,
            22,
            "u32",
            &0x8000_0000u32.to_be_bytes(),
            0x8000_0000,
        ),
        bit("bit0_of_ff", 1, 30, 0, 0xFF),
        bit("bit7_of_80", 1, 31, 7, 0x80),
        bit("bit7_of_7f", 1, 32, 7, 0x7F),
        f32_tag("f32_max", 0, f32::MAX),
        f32_tag("f32_min", 4, f32::MIN),
        f32_tag("f32_tiny", 8, f32::MIN_POSITIVE),
        f32_tag("f32_denorm", 12, f32::from_bits(1)),
        f32_tag("f32_negzero", 16, -0.0),
        f32_tag("f32_pi", 20, std::f32::consts::PI),
        f32_tag("f32_inf", 24, f32::INFINITY),
        f32_tag("f32_ninf", 28, f32::NEG_INFINITY),
        f32_tag("f32_nan", 32, f32::NAN),
    ];
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);
    let names: Vec<&str> = tags.iter().map(|t| t.name).collect();
    server.wait("3 samples of every tag", || {
        names
            .iter()
            .all(|n| count_samples(&db, n, 0) >= 3)
            .then_some(())
    });
    let by_tag = export_rows(&server, &db, dir.path(), &names);
    for t in &tags {
        let rows = by_tag.get(t.name).map(Vec::as_slice).unwrap_or_default();
        assert!(rows.len() >= 3, "{}: {} rows", t.name, rows.len());
        for r in rows {
            let (vi, vf) = (&r["vi"], &r["vf"]);
            match t.name {
                // JSON has no infinity or NaN: strings stand for them.
                "f32_inf" => assert_eq!(
                    (vi, vf),
                    (&serde_json::Value::Null, &"Infinity".into()),
                    "{r}"
                ),
                "f32_ninf" => assert_eq!(
                    (vi, vf),
                    (&serde_json::Value::Null, &"-Infinity".into()),
                    "{r}"
                ),
                "f32_nan" => assert_eq!((vi, vf), (&serde_json::Value::Null, &"NaN".into()), "{r}"),
                _ => {
                    assert_eq!(vi.as_i64(), t.vi, "{}: {r}", t.name);
                    assert_eq!(vf.as_f64(), t.vf, "{}: {r}", t.name);
                }
            }
        }
    }

    // CSV from the local database spells the same values the same way.
    let csv = s7trace_ok(
        &db,
        &[
            "sample-export",
            "--local-db",
            "--tag",
            "f32_inf",
            "--tag",
            "f32_ninf",
            "--tag",
            "f32_nan",
            "--tag",
            "f32_pi",
            "--since",
            "0",
            "--until",
            &(now_us() + 3_600_000_000).to_string(),
            "--format",
            "csv",
        ],
    );
    let mut seen = std::collections::HashMap::new();
    for line in csv.lines().skip(1) {
        let f: Vec<&str> = line.split(',').collect();
        seen.insert(f[3].to_string(), (f[5].to_string(), f[6].to_string()));
    }
    let want = |vf: &str| ("".to_string(), vf.to_string());
    assert_eq!(seen["f32_inf"], want("Infinity"));
    assert_eq!(seen["f32_ninf"], want("-Infinity"));
    assert_eq!(seen["f32_nan"], want("NaN"));
    assert_eq!(seen["f32_pi"], want("3.1415927410125732"));
    server.stop();
}

/// `read` and `sql` printed an f32 NaN or infinity as `null`, which no reader
/// can tell from a missing value; `sample-export` names them. The three must
/// agree in every output format. SQLite stores NaN as NULL, so `sql` can show an
/// infinity by name but a recorded NaN is a NULL there (documented).
#[test]
fn read_and_sql_name_non_finite_floats_like_sample_export() {
    let dir = TempDir::new("sim-server-nonfinite");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(SimConfig {
        dbs: vec![(1, 64), (2, 128)],
        ..SimConfig::default()
    });
    let tags = vec![
        f32_tag("f32_inf", 0, f32::INFINITY),
        f32_tag("f32_ninf", 4, f32::NEG_INFINITY),
        f32_tag("f32_nan", 8, f32::NAN),
    ];
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);
    server.wait("a sample of every tag", || {
        tags.iter()
            .all(|t| count_samples(&db, t.name, 0) >= 1)
            .then_some(())
    });
    let url = server.url();

    for (addr, want) in [
        ("DB2.DBD0", "Infinity"),
        ("DB2.DBD4", "-Infinity"),
        ("DB2.DBD8", "NaN"),
    ] {
        let out = s7trace_ok(
            &db,
            &[
                "-r",
                &url,
                "--json",
                "read",
                "--plc",
                "sim",
                "--address",
                addr,
                "--type",
                "f32",
            ],
        );
        let v: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
        assert_eq!(v["result"]["value_f"], want, "{addr}: {out}");
        assert!(v["result"]["value_i"].is_null(), "{out}");
    }

    // The same words in every sql format, through the server and locally.
    let query = "SELECT t.name, s.vf FROM sample s JOIN tag t ON t.id = s.tag_id \
                 WHERE t.name IN ('f32_inf', 'f32_ninf') GROUP BY t.name ORDER BY t.name";
    for remote in [true, false] {
        let mut base = vec![];
        if remote {
            base.extend(["-r", url.as_str()]);
        } else {
            base.push("--local-db");
        }
        let run = |extra: &[&str]| {
            let mut args = base.clone();
            args.push("sql");
            args.extend_from_slice(extra);
            args.push(query);
            s7trace_ok(&db, &args)
        };
        let ctx = format!("remote={remote}");
        let text = run(&["--format", "text"]);
        assert!(
            text.contains("f32_inf\tInfinity") && text.contains("f32_ninf\t-Infinity"),
            "{ctx}: {text}"
        );
        let json = run(&["--format", "json"]);
        assert!(
            json.contains("\"Infinity\"") && json.contains("\"-Infinity\""),
            "{ctx}: {json}"
        );
        assert!(!json.contains("null"), "{ctx}: {json}");
        let jsonl = run(&["--format", "jsonl"]);
        assert!(
            jsonl.contains("\"Infinity\"") && jsonl.contains("\"-Infinity\""),
            "{ctx}: {jsonl}"
        );
        let mut args = base.clone();
        args.extend(["--json", "sql", query]);
        let envelope = s7trace_ok(&db, &args);
        let v: serde_json::Value = serde_json::from_str(envelope.trim()).unwrap();
        assert_eq!(
            v["result"]["rows"],
            serde_json::json!([["f32_inf", "Infinity"], ["f32_ninf", "-Infinity"]]),
            "{ctx}: {envelope}"
        );
    }
    server.stop();
    sim.stop();
}

fn scalar(conn: &rusqlite::Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

/// Retention on data the server recorded: the first half of the history is
/// aged by 30 days, a 7-day policy sweeps it, and what is left is intact,
/// still joined to its cycles and spans, and still exportable.
#[test]
fn retention_sweeps_aged_recorded_history_and_keeps_the_rest_whole() {
    use std::sync::atomic::AtomicBool;
    const DAY_US: i64 = 86_400_000_000;
    let dir = TempDir::new("sim-server-retention");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);
    let names: Vec<&str> = tags.iter().map(|t| t.name).collect();
    server.wait("20 samples of every tag", || {
        names
            .iter()
            .all(|n| count_samples(&db, n, 0) >= 20)
            .then_some(())
    });
    server.stop();
    sim.stop();

    let conn = s7trace::db::schema::open(db.to_str().unwrap()).unwrap();
    let total = scalar(&conn, "SELECT COUNT(*) FROM sample");
    let mid = scalar(
        &conn,
        "SELECT ts FROM sample ORDER BY ts LIMIT 1 OFFSET (SELECT COUNT(*) / 2 FROM sample)",
    );
    conn.execute_batch(&format!(
        "UPDATE sample SET ts = ts - 30 * {DAY_US} WHERE ts < {mid};
         UPDATE poll_cycle SET started_ts = started_ts - 30 * {DAY_US},
                               finished_ts = finished_ts - 30 * {DAY_US}
             WHERE finished_ts < {mid};
         UPDATE history_cleanup_policy SET cutoff_days = 7, cycle_cutoff_days = 7,
             failed_cycle_cutoff_days = 7, keep_failed_cycles = 0
             WHERE poll_group_id IS NULL;"
    ))
    .unwrap();
    let now = now_us();
    let old_samples = scalar(
        &conn,
        &format!(
            "SELECT COUNT(*) FROM sample WHERE ts < {}",
            now - 7 * DAY_US
        ),
    );
    let old_cycles = scalar(
        &conn,
        &format!(
            "SELECT COUNT(*) FROM poll_cycle WHERE finished_ts < {}",
            now - 7 * DAY_US
        ),
    );
    assert!(
        old_samples > 0 && old_samples < total,
        "{old_samples}/{total}"
    );
    assert!(old_cycles > 0);
    let kept_before: Vec<(i64, i64)> = {
        let mut stmt = conn
            .prepare("SELECT tag_id, COUNT(*) FROM sample WHERE ts >= ?1 GROUP BY tag_id ORDER BY tag_id")
            .unwrap();
        stmt.query_map([now - 7 * DAY_US], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };

    // The pass that was due while the aged data was two days old wrote its
    // daily summaries (a day is summarised only while its cycles are intact).
    let running = AtomicBool::new(true);
    let then = s7trace::engine::retention::run_pass(
        &conn,
        &running,
        now - 28 * DAY_US,
        std::time::Duration::ZERO,
    );
    assert!(then.days >= 1, "{then:?}");
    assert_eq!((then.samples, then.cycles), (0, 0));
    let totals =
        s7trace::engine::retention::run_pass(&conn, &running, now, std::time::Duration::ZERO);
    assert_eq!(totals.samples, old_samples);
    assert_eq!(totals.cycles, old_cycles);

    assert_eq!(
        scalar(&conn, "SELECT COUNT(*) FROM sample"),
        total - old_samples
    );
    assert_eq!(
        scalar(
            &conn,
            &format!(
                "SELECT COUNT(*) FROM sample WHERE ts < {}",
                now - 7 * DAY_US
            )
        ),
        0
    );
    assert_eq!(
        scalar(
            &conn,
            &format!(
                "SELECT COUNT(*) FROM poll_cycle WHERE finished_ts < {}",
                now - 7 * DAY_US
            )
        ),
        0
    );
    // Per tag, the kept samples are exactly the young ones.
    let kept_after: Vec<(i64, i64)> = {
        let mut stmt = conn
            .prepare("SELECT tag_id, COUNT(*) FROM sample GROUP BY tag_id ORDER BY tag_id")
            .unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    assert_eq!(kept_after, kept_before);
    // What is left still joins to its cycle and its span, and nothing
    // dangles; spans no sample refers to are gone.
    assert_eq!(
        scalar(
            &conn,
            "SELECT COUNT(*) FROM sample s
             JOIN poll_cycle c ON c.id = s.cycle_id JOIN read_span r ON r.id = s.span_id"
        ),
        total - old_samples
    );
    let fk: i64 = conn
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query_map([], |_| Ok(()))
        .unwrap()
        .count() as i64;
    assert_eq!(fk, 0, "foreign key violations after the sweep");
    assert_eq!(
        scalar(
            &conn,
            "SELECT COUNT(*) FROM read_span r
             WHERE NOT EXISTS (SELECT 1 FROM sample s WHERE s.span_id = r.id)"
        ),
        0
    );
    // The aged cycles live on as daily counts.
    assert_eq!(
        scalar(
            &conn,
            &format!(
                "SELECT COALESCE(SUM(cycles), 0) FROM poll_cycle_daily WHERE day_ts < {}",
                now - 7 * DAY_US
            )
        ),
        old_cycles
    );
    // A second pass finds nothing more.
    let again =
        s7trace::engine::retention::run_pass(&conn, &running, now, std::time::Duration::ZERO);
    assert_eq!((again.samples, again.cycles, again.spans), (0, 0, 0));
    let i16_kept = scalar(
        &conn,
        "SELECT COUNT(*) FROM sample WHERE tag_id = (SELECT id FROM tag WHERE name = 'i16')",
    );
    drop(conn);

    // The export shows only what is kept, values intact.
    let csv = s7trace_ok(
        &db,
        &[
            "sample-export",
            "--local-db",
            "--tag",
            "i16",
            "--since",
            "0",
            "--until",
            &(now_us() + 3_600_000_000).to_string(),
            "--format",
            "csv",
        ],
    );
    let rows: Vec<Vec<&str>> = csv
        .lines()
        .skip(1)
        .map(|l| l.split(',').collect())
        .collect();
    assert_eq!(
        rows.len() as i64,
        i16_kept,
        "kept per tag: {kept_after:?}\n{csv}"
    );
    for f in rows {
        assert!(f[0].parse::<i64>().unwrap() >= now - 7 * DAY_US);
        assert_eq!(f[5], "-12345");
    }
}

/// Samples of `tag` recorded at or after `since_us` by cycles of `poll_group`.
fn samples_from_group(
    conn: &rusqlite::Connection,
    tag: &str,
    poll_group: i64,
    since_us: i64,
) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM sample s
         JOIN tag t ON t.id = s.tag_id
         JOIN poll_cycle c ON c.id = s.cycle_id
         WHERE t.name = ?1 AND c.poll_group_id = ?2 AND s.ts >= ?3",
        rusqlite::params![tag, poll_group, since_us],
        |r| r.get(0),
    )
    .unwrap()
}

/// Wait a few cycles of the 100 ms group, then return the time to count from:
/// a poller stopped by an apply may still finish the cycle it was in.
fn settle() -> i64 {
    std::thread::sleep(std::time::Duration::from_millis(600));
    now_us()
}

/// True when none of `tags` gets a sample over the next several cycles of the
/// 100 ms group.
fn quiet_for_a_while(db: &Path, tags: &[&str]) -> bool {
    let since = now_us();
    std::thread::sleep(std::time::Duration::from_millis(600));
    tags.iter().all(|t| count_samples(db, t, since) == 0)
}

#[test]
fn a_tag_moved_to_another_group_is_read_only_there_and_an_emptied_group_stops() {
    let dir = TempDir::new("sim-server-move-group");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    admin_sql(
        &db,
        "INSERT INTO poll_group (id, name, period_ms, enabled) VALUES (2, 'slow', 200, 1);",
    );
    let server = Server::start(&db);
    wait_for_values(&server, &db, &tags, 0, "samples of every tag");
    let url = server.url();
    let move_tag = |name: &str| {
        s7trace_ok(
            &db,
            &[
                "-r",
                &url,
                "--remote-timeout-ms",
                "10000",
                "tag-update",
                "--plc",
                "sim",
                "--name",
                name,
                "--poll-group",
                "slow",
            ],
        );
    };
    let conn = open_db(&db);

    // One tag moves: the slow group reads it, the fast group stops reading it
    // and keeps the others.
    move_tag("i16");
    server.wait("i16 recorded by the slow group", || {
        (samples_from_group(&conn, "i16", 2, 0) > 0).then_some(())
    });
    let since = settle();
    server.wait("more cycles of both groups", || {
        (samples_from_group(&conn, "i16", 2, since) > 0
            && samples_from_group(&conn, "u16", 1, since) > 0)
            .then_some(())
    });
    assert_eq!(
        samples_from_group(&conn, "i16", 1, since),
        0,
        "the fast group still reads the moved tag"
    );

    // The rest move too: the fast group has nothing left and stops.
    for t in tags.iter().filter(|t| t.name != "i16") {
        move_tag(t.name);
    }
    server.wait("every tag recorded by the slow group", || {
        tags.iter()
            .all(|t| samples_from_group(&conn, t.name, 2, 0) > 0)
            .then_some(())
    });
    let since = settle();
    server.wait("more cycles of the slow group", || {
        (samples_from_group(&conn, "u16", 2, since) > 0).then_some(())
    });
    let fast_cycles: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM poll_cycle WHERE poll_group_id = 1 AND started_ts >= ?1",
            [since],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fast_cycles, 0, "the emptied fast group still polls");
    assert!(sim.unknown_requests().is_empty());
    server.stop();
}

#[test]
fn metric_set_changes_reach_the_running_pollers() {
    let dir = TempDir::new("sim-server-set-changes");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    let server = Server::start(&db);
    wait_for_values(&server, &db, &tags, 0, "samples of every tag");
    let url = server.url();
    let remote = |args: &[&str]| {
        let mut all = vec!["-r", url.as_str(), "--remote-timeout-ms", "10000"];
        all.extend_from_slice(args);
        s7trace_ok(&db, &all);
    };
    let conn = open_db(&db);

    // A tag removed from the only set it is in is no longer recorded.
    remote(&["set-remove-tag", "--set", "all", "--tag", "u32"]);
    server.wait("u32 dropped from the plan", || {
        quiet_for_a_while(&db, &["u32"]).then_some(())
    });
    let since = settle();
    server.wait("the other tags still recorded", || {
        (count_samples(&db, "u16", since) > 0).then_some(())
    });
    assert_eq!(count_samples(&db, "u32", since), 0);

    // Disabling the set stops recording; enabling it starts it again.
    remote(&["set-disable", "all"]);
    let names: Vec<&str> = tags.iter().map(|t| t.name).collect();
    server.wait("nothing recorded with the set disabled", || {
        quiet_for_a_while(&db, &names).then_some(())
    });
    remote(&["set-enable", "all"]);
    let since = now_us();
    server.wait("recording again with the set enabled", || {
        (count_samples(&db, "u16", since) > 0).then_some(())
    });

    // Added back, the tag is recorded again.
    remote(&["set-add-tag", "--set", "all", "--tag", "u32"]);
    let since = now_us();
    server.wait("u32 recorded again", || {
        (samples_from_group(&conn, "u32", 1, since) > 0).then_some(())
    });
    server.stop();
}

#[test]
fn a_collection_started_for_named_sets_polls_only_their_groups() {
    let dir = TempDir::new("sim-server-bound-sets");
    let db = dir.path().join("s7trace.db");
    let sim = Sim::start(sim_config());
    let tags = tags();
    write_values(&sim, &tags);
    seed(&db, &sim.host(), &tags);
    // u32 moves to its own group, in an enabled set the dataset is not bound
    // to (the seed binds it to 'all' only).
    let now = now_us();
    admin_sql(
        &db,
        &format!(
            "INSERT INTO poll_group (id, name, period_ms, enabled) VALUES (2, 'slow', 200, 1);
             INSERT INTO metric_set (id, plc_id, name, enabled, created_ts, updated_ts)
                 VALUES (2, 1, 'other', 1, {now}, {now});
             UPDATE tag SET poll_group_id = 2 WHERE name = 'u32';
             DELETE FROM metric_set_tag WHERE tag_id = (SELECT id FROM tag WHERE name = 'u32');
             INSERT INTO metric_set_tag (metric_set_id, tag_id, plc_id, created_ts)
                 SELECT 2, id, 1, {now} FROM tag WHERE name = 'u32';"
        ),
    );
    let server = Server::start(&db);
    let others: Vec<Tag> = tags.into_iter().filter(|t| t.name != "u32").collect();
    wait_for_values(&server, &db, &others, 0, "samples of the bound set's tags");

    // An apply (here, a tag leaving the bound set) must not start the
    // unbound set's group either.
    let url = server.url();
    s7trace_ok(
        &db,
        &[
            "-r",
            &url,
            "--remote-timeout-ms",
            "10000",
            "set-remove-tag",
            "--set",
            "all",
            "--tag",
            "u16",
        ],
    );
    server.wait("u16 dropped from the plan", || {
        quiet_for_a_while(&db, &["u16"]).then_some(())
    });
    let since = now_us();
    server.wait("the bound set still recorded", || {
        (count_samples(&db, "i16", since) > 0).then_some(())
    });
    assert_eq!(
        count_samples(&db, "u32", 0),
        0,
        "the unbound set was polled"
    );
    server.stop();
}

#[test]
fn a_plc_offline_at_startup_is_replanned_for_the_pdu_it_negotiates() {
    let dir = TempDir::new("sim-server-late-pdu");
    let db = dir.path().join("s7trace.db");
    let port = support::free_port();
    let tags = tags();
    seed(&db, &format!("127.0.0.1:{port}"), &tags);
    let server = Server::start(&db);
    server.wait("the startup connect to fail", || {
        server
            .log_text()
            .contains("connect failed at startup")
            .then_some(())
    });

    let sim = Sim::start_on(port, sim_config());
    write_values(&sim, &tags);
    server.wait("the plans rebuilt for the negotiated PDU", || {
        server
            .log_text()
            .contains("PDU length 240 -> 480")
            .then_some(())
    });
    let since = now_us();
    wait_for_values(&server, &db, &tags, since, "samples after the replan");
    assert!(sim.unknown_requests().is_empty());
    server.stop();
    sim.stop();
}
