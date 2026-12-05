//! Both PLC backends (turbos7, the default, and rust7) against the S7
//! simulator, through the `PlcClient` trait the engine uses.

mod support;

use s7trace::codec::decode_value;
use s7trace::plc::client::PlcClient;
use s7trace::plc::snap7::Snap7Client;
use s7trace::plc::turbos7_backend::Turbo7Client;
use s7trace::types::{DataType, PlcError, ReadItem};
use support::s7sim::{PduKind, Sim, SimConfig, RC_OBJECT_DOES_NOT_EXIST};

#[derive(Clone, Copy, Debug)]
enum Backend {
    Turbos7,
    Rust7,
}

const BACKENDS: [Backend; 2] = [Backend::Turbos7, Backend::Rust7];

fn client(backend: Backend, sim: &Sim) -> Box<dyn PlcClient> {
    let host = sim.host();
    let mut c: Box<dyn PlcClient> = match backend {
        Backend::Turbos7 => Box::new(Turbo7Client::new(&host, 0, 2)),
        Backend::Rust7 => Box::new(Snap7Client::new(&host, 0, 2)),
    };
    c.connect()
        .unwrap_or_else(|e| panic!("{backend:?}: connect to {host}: {e}"));
    c
}

fn two_dbs(pdu: u16) -> SimConfig {
    SimConfig {
        pdu,
        dbs: vec![(1, 512), (2, 512)],
        ..SimConfig::default()
    }
}

fn assert_no_unknown(sim: &Sim, backend: Backend) {
    let unknown = sim.unknown_requests();
    assert!(
        unknown.is_empty(),
        "{backend:?} sent PDUs the simulator does not know: {unknown:#?}"
    );
}

fn item(db_num: u16, start: usize, len: usize) -> ReadItem {
    ReadItem { db_num, start, len }
}

/// `ReadItem` has no `PartialEq`; compare its fields.
fn key(it: &ReadItem) -> (u16, usize, usize) {
    (it.db_num, it.start, it.len)
}

#[test]
fn negotiates_the_pdu() {
    for backend in BACKENDS {
        for (cfg_pdu, expected) in [(960, 960), (480, 480), (240, 240)] {
            let sim = Sim::start(two_dbs(cfg_pdu));
            let mut c = client(backend, &sim);
            assert_eq!(
                c.pdu_len().unwrap(),
                expected,
                "{backend:?}, sim pdu {cfg_pdu}"
            );
            let setups: Vec<PduKind> = sim
                .requests()
                .into_iter()
                .map(|r| r.kind)
                .filter(|k| matches!(k, PduKind::Setup { .. }))
                .collect();
            assert_eq!(
                setups,
                vec![PduKind::Setup {
                    requested_pdu: 960,
                    negotiated_pdu: expected as u16
                }],
                "{backend:?}"
            );
            assert_no_unknown(&sim, backend);
        }
    }
}

/// One tag of each type s7trace supports, spread over two DBs, with the
/// big-endian bytes `Sim::write` puts there and the value they decode to.
struct Tag {
    db: u16,
    byte: usize,
    bit: Option<u8>,
    data_type: DataType,
    bytes: Vec<u8>,
    vi: Option<i64>,
    vf: Option<f64>,
}

fn tags() -> Vec<Tag> {
    let int = |db, byte, data_type, bytes: Vec<u8>, v: i64| Tag {
        db,
        byte,
        bit: None,
        data_type,
        bytes,
        vi: Some(v),
        vf: None,
    };
    let bit = |db, byte, bit, byte_value: u8, v: i64| Tag {
        db,
        byte,
        bit: Some(bit),
        data_type: DataType::Bool,
        bytes: vec![byte_value],
        vi: Some(v),
        vf: None,
    };
    vec![
        bit(1, 0, 0, 0b1010_0101, 1),
        bit(1, 1, 1, 0b1111_1101, 0),
        int(
            1,
            2,
            DataType::I16,
            (-12345i16).to_be_bytes().to_vec(),
            -12345,
        ),
        int(1, 4, DataType::U16, 54321u16.to_be_bytes().to_vec(), 54321),
        int(
            1,
            6,
            DataType::I32,
            (-123_456_789i32).to_be_bytes().to_vec(),
            -123_456_789,
        ),
        int(
            2,
            0,
            DataType::U32,
            3_000_000_000u32.to_be_bytes().to_vec(),
            3_000_000_000,
        ),
        Tag {
            db: 2,
            byte: 4,
            bit: None,
            data_type: DataType::F32,
            bytes: (-1234.5f32).to_be_bytes().to_vec(),
            vi: None,
            vf: Some(-1234.5),
        },
        bit(2, 9, 7, 0b1000_0000, 1),
        int(
            2,
            10,
            DataType::I16,
            0x7FFFi16.to_be_bytes().to_vec(),
            0x7FFF,
        ),
    ]
}

#[test]
fn reads_every_type_across_two_dbs() {
    for backend in BACKENDS {
        let sim = Sim::start(two_dbs(480));
        let tags = tags();
        for t in &tags {
            sim.write(t.db, t.byte, &t.bytes);
        }
        let mut c = client(backend, &sim);

        for t in &tags {
            let data = c.read_db(t.db, t.byte, t.bytes.len()).unwrap();
            assert_eq!(data, t.bytes, "{backend:?} read_db DB{} @{}", t.db, t.byte);
            assert_eq!(
                decode_value(&data, t.data_type, t.bit),
                (t.vi, t.vf),
                "{backend:?} DB{} @{}",
                t.db,
                t.byte
            );
        }

        let items: Vec<ReadItem> = tags
            .iter()
            .map(|t| item(t.db, t.byte, t.bytes.len()))
            .collect();
        let results = c.read_multi(&items).unwrap();
        assert_eq!(results.len(), tags.len(), "{backend:?}");
        for ((t, it), r) in tags.iter().zip(&items).zip(&results) {
            assert_eq!(key(&r.item), key(it), "{backend:?}: results out of order");
            assert_eq!(
                r.data, t.bytes,
                "{backend:?} read_multi DB{} @{}",
                t.db, t.byte
            );
            assert_eq!(decode_value(&r.data, t.data_type, t.bit), (t.vi, t.vf));
        }
        assert_no_unknown(&sim, backend);
    }
}

#[test]
fn splits_reads_to_fit_a_240_byte_pdu() {
    for backend in BACKENDS {
        let sim = Sim::start(two_dbs(240));
        for db in [1, 2] {
            let pattern: Vec<u8> = (0..512).map(|i| (i * 7 + db as usize) as u8).collect();
            sim.write(db, 0, &pattern);
        }
        let mut c = client(backend, &sim);
        sim.clear_log();

        // Three 100-byte items cannot share one 240-byte answer; the odd
        // 3-byte item exercises the padding.
        let items = vec![
            item(1, 0, 100),
            item(2, 100, 100),
            item(1, 300, 100),
            item(2, 7, 3),
        ];
        let results = c.read_multi(&items).unwrap();
        assert_eq!(results.len(), items.len());
        for (it, r) in items.iter().zip(&results) {
            assert_eq!(key(&r.item), key(it), "{backend:?}: results out of order");
            assert_eq!(
                r.data,
                sim.read(it.db_num, it.start, it.len),
                "{backend:?} {it:?}"
            );
        }

        // A single block bigger than the PDU is chunked as well.
        let block = c.read_db(1, 10, 400).unwrap();
        assert_eq!(block, sim.read(1, 10, 400), "{backend:?}");

        let reads = sim.read_vars();
        assert!(
            reads.len() > 2,
            "{backend:?}: expected split reads, got {reads:#?}"
        );
        for r in &reads {
            assert_eq!(r.pdu, 240);
            assert!(
                r.request_len <= 240 && r.response_len <= 240,
                "{backend:?}: read var does not fit 240: {r:?}"
            );
        }
        assert_no_unknown(&sim, backend);
    }
}

#[test]
fn turbos7_lowers_its_cap_when_responses_are_truncated() {
    let sim = Sim::start(SimConfig {
        max_items_per_response: Some(1),
        ..two_dbs(480)
    });
    let values: Vec<[u8; 2]> = (0..5u16).map(|i| (1000 + i).to_be_bytes()).collect();
    for (i, v) in values.iter().enumerate() {
        sim.write(1, i * 20, v);
    }
    let items: Vec<ReadItem> = (0..5).map(|i| item(1, i * 20, 2)).collect();
    let mut c = client(Backend::Turbos7, &sim);
    sim.clear_log();

    for round in 0..2 {
        let results = c.read_multi(&items).unwrap();
        assert_eq!(results.len(), items.len());
        for ((it, r), v) in items.iter().zip(&results).zip(&values) {
            assert_eq!(key(&r.item), key(it));
            assert_eq!(r.data, v, "round {round}");
        }
    }

    let reads: Vec<(usize, usize)> = sim
        .read_vars()
        .into_iter()
        .map(|r| match r.kind {
            PduKind::ReadVar {
                items, answered, ..
            } => (items, answered),
            _ => unreachable!(),
        })
        .collect();
    // The default cap 3 is truncated to 1, then the cap stays at 1: the
    // retry and the next read send one item per read var.
    assert_eq!(reads[0], (3, 1), "{reads:?}");
    assert_eq!(reads.len(), 1 + 2 * items.len(), "{reads:?}");
    assert!(reads[1..].iter().all(|&r| r == (1, 1)), "{reads:?}");
    assert_no_unknown(&sim, Backend::Turbos7);
}

#[test]
fn unknown_db_is_an_item_error_on_a_live_connection() {
    for backend in BACKENDS {
        let sim = Sim::start(two_dbs(480));
        sim.write(1, 0, &[0x12, 0x34]);
        let mut c = client(backend, &sim);

        let err = c.read_db(99, 0, 2).unwrap_err();
        assert!(
            matches!(err, PlcError::AddressOutOfRange { .. }),
            "{backend:?}: {err:?}"
        );
        // Past the end of DB1 (512 bytes).
        let err = c.read_db(1, 510, 4).unwrap_err();
        assert!(
            matches!(err, PlcError::AddressOutOfRange { .. }),
            "{backend:?}: {err:?}"
        );

        // In a multi-read the refused item fails alone, on both backends:
        // the other items keep their data.
        let results = c
            .read_multi(&[item(1, 0, 2), item(99, 0, 2), item(1, 0, 1)])
            .unwrap();
        assert_eq!(results.len(), 3, "{backend:?}");
        assert_eq!(results[0].data, vec![0x12, 0x34], "{backend:?}");
        assert!(results[0].error.is_none());
        assert!(
            matches!(&results[1].error, Some(PlcError::AddressOutOfRange { .. })),
            "{backend:?}: {:?}",
            results[1].error
        );
        assert!(results[1].data.is_empty());
        assert_eq!(results[2].data, vec![0x12], "{backend:?}");
        // A lone refused item in the last batch, after a good one.
        let results = c.read_multi(&[item(1, 0, 2), item(99, 0, 2)]).unwrap();
        assert!(results[0].error.is_none() && results[1].error.is_some());
        assert!(sim
            .read_vars()
            .iter()
            .any(|r| matches!(&r.kind, PduKind::ReadVar { return_codes, .. } if return_codes.contains(&RC_OBJECT_DOES_NOT_EXIST))));

        // The connection survives: same socket, reads still work.
        assert!(c.is_connected(), "{backend:?}");
        assert_eq!(c.read_db(1, 0, 2).unwrap(), vec![0x12, 0x34]);
        let connects = sim
            .requests()
            .iter()
            .filter(|r| r.kind == PduKind::Connect)
            .count();
        assert_eq!(connects, 1, "{backend:?} reconnected");
        assert_no_unknown(&sim, backend);
    }
}

#[test]
fn reconnects_after_the_plc_drops_the_connection() {
    for backend in BACKENDS {
        let sim = Sim::start(two_dbs(480));
        sim.write(2, 8, &[0xCA, 0xFE]);
        let mut c = client(backend, &sim);
        assert_eq!(c.read_db(2, 8, 2).unwrap(), vec![0xCA, 0xFE]);

        sim.drop_connections();
        let err = c.read_db(2, 8, 2).unwrap_err();
        assert!(
            matches!(err, PlcError::Disconnected(_)),
            "{backend:?}: {err:?}"
        );
        assert!(err.is_link_failure());
        assert!(!c.is_connected(), "{backend:?}");

        c.connect().unwrap();
        assert_eq!(c.read_db(2, 8, 2).unwrap(), vec![0xCA, 0xFE], "{backend:?}");
        assert_no_unknown(&sim, backend);
    }
}

/// A data section too short to hold the item (none at all, part of it, or the
/// item header cut off) is a protocol error, never an empty or partial value.
#[test]
fn a_short_answer_is_an_error_not_an_empty_value() {
    for backend in BACKENDS {
        let limits: &[usize] = &[0, 2, 4, 5];
        for &limit in limits {
            let sim = Sim::start(two_dbs(480));
            sim.write(1, 0, &[0x12, 0x34, 0x56, 0x78]);
            let mut c = client(backend, &sim);
            assert_eq!(c.read_db(1, 0, 2).unwrap(), vec![0x12, 0x34]);
            sim.truncate_answers(Some(limit));

            let what = format!("{backend:?}, answer cut to {limit} data bytes");
            match c.read_db(1, 0, 2) {
                Ok(data) => panic!("{what}: read_db returned {data:?}"),
                Err(e) => assert!(matches!(e, PlcError::ProtocolError(_)), "{what}: {e:?}"),
            }
            // An answer cut inside the item header leaves rust7 mid-telegram,
            // so it drops the connection; one cut after the header was read
            // whole and the stream is in step. turbos7 reads whole frames.
            let in_step = !matches!(backend, Backend::Rust7) || limit >= 4;
            assert_eq!(c.is_connected(), in_step, "{what}");
            // Reconnect with whole answers: connecting is itself a read.
            let reconnect = |c: &mut Box<dyn PlcClient>| {
                sim.truncate_answers(None);
                c.connect().unwrap();
                sim.truncate_answers(Some(limit));
            };
            if !in_step {
                reconnect(&mut c);
            }
            for items in [vec![item(1, 0, 2)], vec![item(1, 0, 2), item(1, 2, 2)]] {
                match c.read_multi(&items) {
                    Ok(results) => {
                        assert_eq!(results.len(), items.len(), "{what}");
                        for r in results {
                            assert!(
                                r.error.is_some() && r.data.is_empty(),
                                "{what}: {} items, {r:?}",
                                items.len()
                            );
                        }
                    }
                    // Out of step, the first item drops the connection and the
                    // rest of the batch finds it gone: a link failure, retried
                    // after a reconnect, which records nothing either.
                    Err(e) => assert!(!e.is_link_failure() || !in_step, "{what}: {e:?}"),
                }
                if !c.is_connected() {
                    reconnect(&mut c);
                }
            }

            // The next whole answer reads correctly: no reconnect was needed
            // where the connection was kept.
            sim.truncate_answers(None);
            let after = c
                .read_db(1, 0, 2)
                .unwrap_or_else(|e| panic!("{what}: after: {e:?}"));
            assert_eq!(after, vec![0x12, 0x34], "{what}");
            assert_no_unknown(&sim, backend);
        }
    }
}

/// The PLC reads the request and closes the socket without answering, in a
/// plain read and in a multi-read: a link failure, the client is not
/// connected afterwards, and it reconnects.
#[test]
fn a_drop_between_request_and_answer_is_a_link_failure() {
    for backend in BACKENDS {
        let sim = Sim::start(two_dbs(480));
        sim.write(1, 0, &[0xCA, 0xFE]);
        let mut c = client(backend, &sim);
        for multi in [false, true] {
            sim.drop_before_answering(1);
            let err = if multi {
                c.read_multi(&[item(1, 0, 2), item(2, 0, 2)]).unwrap_err()
            } else {
                c.read_db(1, 0, 2).unwrap_err()
            };
            let what = format!("{backend:?}, multi={multi}");
            assert!(err.is_link_failure(), "{what}: {err:?}");
            assert!(!c.is_connected(), "{what}");

            c.connect().unwrap();
            assert_eq!(c.read_db(1, 0, 2).unwrap(), vec![0xCA, 0xFE], "{what}");
        }
        assert_eq!(sim.dropped_reads(), 2, "{backend:?}");
        assert_no_unknown(&sim, backend);
    }
}
