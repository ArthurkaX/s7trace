//! Shared handles the server hands to the command and apply workers and to
//! ops: the PLC connections, the running pollers, the negotiated PDU sizes,
//! and the batch type poll cycles send to the sample-writer.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

use crate::engine::poller::{PollResult, PollerHandle};
use crate::plc::PlcHandle;

/// Batch of samples from one poll cycle, sent through the channel.
pub type SampleBatch = PollResult;

/// Registry of PLC connection handles, keyed by plc_id. Each value is a cheap,
/// cloneable [`PlcHandle`] to a per-PLC actor thread that owns the connection
/// (see `plc::actor`); cloning a handle per consumer is what lets concurrent
/// poll groups read the same PLC without blocking each other on a shared mutex.
pub(crate) type PlcRegistry = Arc<Mutex<HashMap<i64, PlcHandle>>>;

/// Registry of running poller handles, keyed by (plc_id, poll_group_id).
pub(crate) type PollerRegistry = Arc<Mutex<HashMap<(i64, i64), PollerHandle>>>;

/// Per-PLC PDU length cache. Populated on first successful connect.
pub(crate) type PduCache = Arc<Mutex<HashMap<i64, usize>>>;
