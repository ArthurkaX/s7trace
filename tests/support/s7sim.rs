//! A small S7comm server that simulates a PLC for tests.
//!
//! It answers exactly what the two clients s7trace ships send (turbos7 and
//! rust7): the COTP connection request, Setup Communication and Read Var on
//! the DB area. Everything else gets an S7 error and is recorded as an
//! unknown PDU, so a client that starts sending something new fails a test
//! loudly instead of hanging it.
//!
//! std only: one thread accepts, one thread serves each connection. It binds
//! only on 127.0.0.1.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const TPKT_VERSION: u8 = 0x03;
const COTP_CR: u8 = 0xE0;
const COTP_CC: u8 = 0xD0;
const COTP_DT: u8 = 0xF0;
const COTP_EOT: u8 = 0x80;
const S7_ID: u8 = 0x32;
const ROSCTR_JOB: u8 = 0x01;
const ROSCTR_ACK_DATA: u8 = 0x03;
const FN_SETUP: u8 = 0xF0;
const FN_READ_VAR: u8 = 0x04;
const AREA_DB: u8 = 0x84;
const WL_BIT: u8 = 0x01;
const WL_BYTE: u8 = 0x02;
const TS_RES_BIT: u8 = 0x03;
const TS_RES_BYTE: u8 = 0x04;

/// Item return codes, as a real CPU answers them.
pub const RC_SUCCESS: u8 = 0xFF;
pub const RC_ADDRESS_OUT_OF_RANGE: u8 = 0x05;
pub const RC_OBJECT_DOES_NOT_EXIST: u8 = 0x0A;
/// Error class of the S7 error answer to an unsupported PDU.
pub const ERROR_CLASS_UNSUPPORTED: u8 = 0x85;

/// Simulator configuration.
#[derive(Clone, Debug)]
pub struct SimConfig {
    /// Largest PDU the simulated CPU accepts; Setup Communication negotiates
    /// `min(requested, pdu)`.
    pub pdu: u16,
    /// Answer only the first `k` items of a Read Var, as S7-300s do (see
    /// `docs/spike-multiread-chunking.md`). `None` answers every item.
    pub max_items_per_response: Option<usize>,
    /// Data blocks: (DB number, size in bytes). Memory starts zeroed.
    pub dbs: Vec<(u16, usize)>,
}

impl Default for SimConfig {
    fn default() -> Self {
        SimConfig {
            pdu: 480,
            max_items_per_response: None,
            dbs: Vec::new(),
        }
    }
}

/// What one PDU from a client was.
#[derive(Clone, Debug, PartialEq)]
pub enum PduKind {
    /// COTP connection request.
    Connect,
    /// S7 Setup Communication.
    Setup {
        requested_pdu: u16,
        negotiated_pdu: u16,
    },
    /// S7 Read Var: `items` requested, `answered` returned, and the item
    /// return codes in answer order.
    ReadVar {
        items: usize,
        answered: usize,
        return_codes: Vec<u8>,
    },
    /// Anything the simulator does not implement.
    Unknown(String),
}

/// One logged request.
#[derive(Clone, Debug)]
pub struct RequestLog {
    /// Connection number, counted from 1 per simulator.
    pub conn: u64,
    pub kind: PduKind,
    /// S7 PDU sizes (without TPKT and COTP), to check them against the PDU.
    pub request_len: usize,
    pub response_len: usize,
    /// The PDU negotiated on this connection when the request came in.
    pub pdu: u16,
}

impl RequestLog {
    pub fn is_unknown(&self) -> bool {
        matches!(self.kind, PduKind::Unknown(_))
    }
}

struct Shared {
    cfg: SimConfig,
    memory: Mutex<HashMap<u16, Vec<u8>>>,
    log: Mutex<Vec<RequestLog>>,
    conns: Mutex<HashMap<u64, TcpStream>>,
    next_conn: AtomicU64,
    stopping: AtomicBool,
    /// Read Var answers are cut to this many data bytes; `usize::MAX` = off.
    answer_data_limit: AtomicUsize,
    /// The next this many Read Var requests are read and never answered.
    drop_reads: AtomicUsize,
    dropped_reads: AtomicUsize,
}

/// A running simulator. Dropping it stops it.
pub struct Sim {
    shared: Arc<Shared>,
    addr: SocketAddr,
    acceptor: Option<JoinHandle<()>>,
}

impl Sim {
    /// Start on a free port of 127.0.0.1.
    pub fn start(cfg: SimConfig) -> Sim {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind simulator");
        Sim::with_listener(listener, cfg)
    }

    /// Start on a given port, e.g. to restart where a stopped simulator was.
    /// Retries the bind for a few seconds while the port is still being freed.
    pub fn start_on(port: u16, cfg: SimConfig) -> Sim {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match TcpListener::bind(("127.0.0.1", port)) {
                Ok(listener) => return Sim::with_listener(listener, cfg),
                Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
                Err(e) => panic!("bind simulator on 127.0.0.1:{port}: {e}"),
            }
        }
    }

    fn with_listener(listener: TcpListener, cfg: SimConfig) -> Sim {
        let addr = listener.local_addr().expect("simulator address");
        let memory = cfg
            .dbs
            .iter()
            .map(|&(db, size)| (db, vec![0u8; size]))
            .collect();
        let shared = Arc::new(Shared {
            cfg,
            memory: Mutex::new(memory),
            log: Mutex::new(Vec::new()),
            conns: Mutex::new(HashMap::new()),
            next_conn: AtomicU64::new(1),
            stopping: AtomicBool::new(false),
            answer_data_limit: AtomicUsize::new(usize::MAX),
            drop_reads: AtomicUsize::new(0),
            dropped_reads: AtomicUsize::new(0),
        });
        let accept_shared = shared.clone();
        let acceptor = thread::Builder::new()
            .name("s7sim-accept".into())
            .spawn(move || accept_loop(listener, accept_shared))
            .expect("spawn simulator acceptor");
        Sim {
            shared,
            addr,
            acceptor: Some(acceptor),
        }
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// `127.0.0.1:<port>`, the host string both clients parse.
    pub fn host(&self) -> String {
        format!("127.0.0.1:{}", self.port())
    }

    /// Write bytes into a DB. Panics if the DB or the span does not exist.
    pub fn write(&self, db: u16, offset: usize, bytes: &[u8]) {
        let mut memory = self.shared.memory.lock().unwrap();
        let block = memory
            .get_mut(&db)
            .unwrap_or_else(|| panic!("simulator has no DB{db}"));
        block[offset..offset + bytes.len()].copy_from_slice(bytes);
    }

    pub fn read(&self, db: u16, offset: usize, len: usize) -> Vec<u8> {
        let memory = self.shared.memory.lock().unwrap();
        let block = memory
            .get(&db)
            .unwrap_or_else(|| panic!("simulator has no DB{db}"));
        block[offset..offset + len].to_vec()
    }

    /// Every request received so far, in arrival order.
    pub fn requests(&self) -> Vec<RequestLog> {
        self.shared.log.lock().unwrap().clone()
    }

    /// Only the Read Var requests.
    pub fn read_vars(&self) -> Vec<RequestLog> {
        self.requests()
            .into_iter()
            .filter(|r| matches!(r.kind, PduKind::ReadVar { .. }))
            .collect()
    }

    /// Requests the simulator did not understand.
    pub fn unknown_requests(&self) -> Vec<RequestLog> {
        self.requests()
            .into_iter()
            .filter(RequestLog::is_unknown)
            .collect()
    }

    /// Cut the data section of every Read Var answer to `limit` bytes (the
    /// header lengths stay consistent), as a faulty CPU or gateway might:
    /// below 4 bytes there is not even an item header. `None` answers whole.
    pub fn truncate_answers(&self, limit: Option<usize>) {
        self.shared
            .answer_data_limit
            .store(limit.unwrap_or(usize::MAX), Ordering::SeqCst);
    }

    /// Read the next `n` Read Var requests completely, then close the socket
    /// without answering: the PLC dies mid-read.
    pub fn drop_before_answering(&self, n: usize) {
        self.shared.drop_reads.store(n, Ordering::SeqCst);
    }

    /// Read Var requests read and not answered so far.
    pub fn dropped_reads(&self) -> usize {
        self.shared.dropped_reads.load(Ordering::SeqCst)
    }

    pub fn clear_log(&self) {
        self.shared.log.lock().unwrap().clear();
    }

    /// Number of client connections currently open.
    pub fn connection_count(&self) -> usize {
        self.shared.conns.lock().unwrap().len()
    }

    /// Close every client socket and keep listening.
    pub fn drop_connections(&self) {
        let conns: Vec<TcpStream> = self
            .shared
            .conns
            .lock()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for s in conns {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    /// Close the listener and every client socket. The port is free when
    /// this returns.
    pub fn stop(mut self) {
        self.shutdown();
    }

    fn shutdown(&mut self) {
        let Some(acceptor) = self.acceptor.take() else {
            return;
        };
        self.shared.stopping.store(true, Ordering::SeqCst);
        // Wake the blocking accept() so the loop sees the flag.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_secs(1));
        let _ = acceptor.join();
        self.drop_connections();
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    for stream in listener.incoming() {
        if shared.stopping.load(Ordering::SeqCst) {
            break;
        }
        let Ok(stream) = stream else { continue };
        let id = shared.next_conn.fetch_add(1, Ordering::SeqCst);
        let Ok(clone) = stream.try_clone() else {
            continue;
        };
        shared.conns.lock().unwrap().insert(id, clone);
        let conn_shared = shared.clone();
        let _ = thread::Builder::new()
            .name(format!("s7sim-conn-{id}"))
            .spawn(move || {
                let _ = serve(stream, id, &conn_shared);
                conn_shared.conns.lock().unwrap().remove(&id);
            });
    }
    // The listener drops here, closing the port.
}

/// Serve one connection until the client or the simulator closes it.
fn serve(mut stream: TcpStream, conn: u64, shared: &Shared) -> io::Result<()> {
    stream.set_nodelay(true)?;
    // The PDU in force before Setup Communication: the configured maximum.
    let mut pdu = shared.cfg.pdu;
    loop {
        let mut header = [0u8; 4];
        stream.read_exact(&mut header)?;
        if header[0] != TPKT_VERSION {
            log(
                shared,
                conn,
                PduKind::Unknown(format!("TPKT version {:#04x}", header[0])),
                0,
                0,
                pdu,
            );
            return Ok(());
        }
        let total = u16::from_be_bytes([header[2], header[3]]) as usize;
        if total < 7 {
            log(
                shared,
                conn,
                PduKind::Unknown(format!("TPKT length {total}")),
                0,
                0,
                pdu,
            );
            return Ok(());
        }
        let mut body = vec![0u8; total - 4];
        stream.read_exact(&mut body)?;
        let cotp_len = body[0] as usize;
        let cotp_type = body[1];

        match cotp_type {
            COTP_CR => {
                log(shared, conn, PduKind::Connect, 0, 0, pdu);
                send(&mut stream, &connection_confirm(&body))?;
            }
            COTP_DT if cotp_len == 2 && body[2] == COTP_EOT => {
                let s7 = &body[3..];
                let (kind, response) = handle_s7(s7, shared, &mut pdu);
                log(shared, conn, kind.clone(), s7.len(), response.len(), pdu);
                if matches!(kind, PduKind::ReadVar { .. }) && take_one(&shared.drop_reads) {
                    shared.dropped_reads.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.shutdown(Shutdown::Both);
                    return Ok(());
                }
                send(&mut stream, &wrap_dt(&response))?;
            }
            other => {
                // A COTP PDU the clients never send (DR, fragmented DT, ...):
                // log it and close, as there is no S7 answer to give.
                log(
                    shared,
                    conn,
                    PduKind::Unknown(format!("COTP type {other:#04x}")),
                    0,
                    0,
                    pdu,
                );
                return Ok(());
            }
        }
    }
}

/// Takes one from `counter` if it is above zero. `fetch_update` was renamed
/// `try_update`, and the old name is deprecated on current toolchains.
fn take_one(counter: &AtomicUsize) -> bool {
    let mut n = counter.load(Ordering::SeqCst);
    while n > 0 {
        match counter.compare_exchange_weak(n, n - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(current) => n = current,
        }
    }
    false
}

fn log(
    shared: &Shared,
    conn: u64,
    kind: PduKind,
    request_len: usize,
    response_len: usize,
    pdu: u16,
) {
    shared.log.lock().unwrap().push(RequestLog {
        conn,
        kind,
        request_len,
        response_len,
        pdu,
    });
}

/// Write one complete frame with a single call: rust7 reads the answers to
/// the handshake with one `read()` and needs them whole.
fn send(stream: &mut TcpStream, frame: &[u8]) -> io::Result<()> {
    stream.write_all(frame)?;
    stream.flush()
}

/// COTP Connection Confirm for a Connection Request `body` (COTP header and
/// parameters, without TPKT). Echoes the parameters, TSAPs included, so the
/// answer has the same length as the request (rust7 checks that).
fn connection_confirm(body: &[u8]) -> Vec<u8> {
    let cotp_len = body[0] as usize;
    // CR: LI, type, dst-ref(2), src-ref(2), class, parameters...
    let params = body.get(7..1 + cotp_len).unwrap_or(&[]);
    let src_ref = body.get(4..6).unwrap_or(&[0, 0]);
    let mut cotp = vec![
        0x00, // LI, set below
        COTP_CC, src_ref[0], // dst-ref = the caller's src-ref
        src_ref[1], 0x00, // src-ref of the simulator
        0x01, 0x00, // class 0
    ];
    cotp.extend_from_slice(params);
    cotp[0] = (cotp.len() - 1) as u8;
    wrap_tpkt(&cotp)
}

fn wrap_tpkt(payload: &[u8]) -> Vec<u8> {
    let len = (payload.len() + 4) as u16;
    let mut frame = vec![TPKT_VERSION, 0x00];
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

fn wrap_dt(s7: &[u8]) -> Vec<u8> {
    let mut payload = vec![0x02, COTP_DT, COTP_EOT];
    payload.extend_from_slice(s7);
    wrap_tpkt(&payload)
}

/// An ack_data PDU: 12-byte header, then parameters and data.
fn ack_data(
    pdu_ref: [u8; 2],
    params: &[u8],
    data: &[u8],
    error_class: u8,
    error_code: u8,
) -> Vec<u8> {
    let mut out = vec![S7_ID, ROSCTR_ACK_DATA, 0x00, 0x00, pdu_ref[0], pdu_ref[1]];
    out.extend_from_slice(&(params.len() as u16).to_be_bytes());
    out.extend_from_slice(&(data.len() as u16).to_be_bytes());
    out.push(error_class);
    out.push(error_code);
    out.extend_from_slice(params);
    out.extend_from_slice(data);
    out
}

/// Answer one S7 PDU. Returns what it was and the S7 answer.
fn handle_s7(s7: &[u8], shared: &Shared, pdu: &mut u16) -> (PduKind, Vec<u8>) {
    let unsupported = |why: String, pdu_ref: [u8; 2], function: u8| {
        (
            PduKind::Unknown(why),
            ack_data(
                pdu_ref,
                &[function, 0x00],
                &[],
                ERROR_CLASS_UNSUPPORTED,
                0x00,
            ),
        )
    };
    if s7.len() < 10 || s7[0] != S7_ID {
        return unsupported(format!("not an S7 PDU: {s7:02x?}"), [0, 0], 0);
    }
    let pdu_ref = [s7[4], s7[5]];
    if s7[1] != ROSCTR_JOB {
        return unsupported(format!("ROSCTR {:#04x}", s7[1]), pdu_ref, 0);
    }
    let param_len = u16::from_be_bytes([s7[6], s7[7]]) as usize;
    let data_len = u16::from_be_bytes([s7[8], s7[9]]) as usize;
    if s7.len() != 10 + param_len + data_len || param_len == 0 {
        return unsupported(format!("inconsistent job lengths: {s7:02x?}"), pdu_ref, 0);
    }
    let params = &s7[10..10 + param_len];
    let function = params[0];

    match function {
        FN_SETUP if param_len == 8 && data_len == 0 => {
            let requested = u16::from_be_bytes([params[6], params[7]]);
            let negotiated = requested.min(shared.cfg.pdu);
            *pdu = negotiated;
            let mut answer = params.to_vec();
            answer[6..8].copy_from_slice(&negotiated.to_be_bytes());
            (
                PduKind::Setup {
                    requested_pdu: requested,
                    negotiated_pdu: negotiated,
                },
                ack_data(pdu_ref, &answer, &[], 0, 0),
            )
        }
        FN_READ_VAR if data_len == 0 => match read_var(params, shared) {
            Ok((items, return_codes, mut data)) => {
                let answered = return_codes.len();
                data.truncate(shared.answer_data_limit.load(Ordering::SeqCst));
                let response = ack_data(pdu_ref, &[FN_READ_VAR, answered as u8], &data, 0, 0);
                if s7.len() > *pdu as usize || response.len() > *pdu as usize {
                    return unsupported(
                        format!(
                            "read var of {items} items exceeds PDU {}: request {}, response {}",
                            pdu,
                            s7.len(),
                            response.len()
                        ),
                        pdu_ref,
                        function,
                    );
                }
                (
                    PduKind::ReadVar {
                        items,
                        answered,
                        return_codes,
                    },
                    response,
                )
            }
            Err(why) => unsupported(why, pdu_ref, function),
        },
        _ => unsupported(
            format!("function {function:#04x}, params {params:02x?}, {data_len} data bytes"),
            pdu_ref,
            function,
        ),
    }
}

/// Parse the Read Var items and build the data section of the answer.
/// Returns (items requested, return code per answered item, data).
fn read_var(params: &[u8], shared: &Shared) -> Result<(usize, Vec<u8>, Vec<u8>), String> {
    if params.len() < 2 {
        return Err("read var without item count".into());
    }
    let count = params[1] as usize;
    let specs = &params[2..];
    if count == 0 || specs.len() != count * 12 {
        return Err(format!(
            "read var: {count} items in {} parameter bytes",
            specs.len()
        ));
    }
    let answered = shared
        .cfg
        .max_items_per_response
        .map_or(count, |k| k.min(count));

    let memory = shared.memory.lock().unwrap();
    let mut return_codes = Vec::with_capacity(answered);
    let mut data = Vec::new();
    for (i, spec) in specs.chunks(12).take(answered).enumerate() {
        // 12 0A 10 <transport size> <len16> <db16> <area> <addr24 = byte*8+bit>
        if spec[0] != 0x12 || spec[1] != 0x0A || spec[2] != 0x10 {
            return Err(format!("read var item {i}: unknown specifier {spec:02x?}"));
        }
        let wordlen = spec[3];
        let len = u16::from_be_bytes([spec[4], spec[5]]) as usize;
        let db = u16::from_be_bytes([spec[6], spec[7]]);
        let area = spec[8];
        let addr = u32::from_be_bytes([0, spec[9], spec[10], spec[11]]) as usize;
        let (byte, bit) = (addr / 8, addr % 8);

        let block = memory.get(&db);
        let item: Result<(u8, Vec<u8>, u16), u8> = match wordlen {
            _ if area != AREA_DB => Err(RC_OBJECT_DOES_NOT_EXIST),
            _ if block.is_none() => Err(RC_OBJECT_DOES_NOT_EXIST),
            WL_BYTE => {
                let block = block.unwrap();
                if bit != 0 || len == 0 || byte + len > block.len() {
                    Err(RC_ADDRESS_OUT_OF_RANGE)
                } else {
                    // Length in bits for the byte transport size.
                    Ok((
                        TS_RES_BYTE,
                        block[byte..byte + len].to_vec(),
                        (len * 8) as u16,
                    ))
                }
            }
            WL_BIT => {
                let block = block.unwrap();
                if len != 1 || byte >= block.len() {
                    Err(RC_ADDRESS_OUT_OF_RANGE)
                } else {
                    Ok((TS_RES_BIT, vec![(block[byte] >> bit) & 1], 1))
                }
            }
            other => {
                return Err(format!("read var item {i}: transport size {other:#04x}"));
            }
        };

        match item {
            Ok((ts, bytes, len_field)) => {
                return_codes.push(RC_SUCCESS);
                data.push(RC_SUCCESS);
                data.push(ts);
                data.extend_from_slice(&len_field.to_be_bytes());
                data.extend_from_slice(&bytes);
                // Pad to even length, except after the last item.
                if bytes.len() % 2 == 1 && i + 1 < answered {
                    data.push(0x00);
                }
            }
            Err(rc) => {
                return_codes.push(rc);
                data.extend_from_slice(&[rc, 0x00, 0x00, 0x00]);
            }
        }
    }
    Ok((count, return_codes, data))
}
