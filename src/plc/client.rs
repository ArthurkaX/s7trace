/// PLC client abstraction — trait and core types.
use crate::types::*;

/// Trait for PLC communication.
///
/// The engine depends on this trait rather than on Snap7 directly,
/// making planner, storage, and status logic testable without a live PLC.
pub trait PlcClient: Send {
    /// Open the connection. May retry internally; returns error if unreachable.
    fn connect(&mut self) -> Result<(), PlcError>;

    /// Close the connection gracefully.
    fn disconnect(&mut self);

    /// Returns `true` if the connection is currently established.
    fn is_connected(&self) -> bool;

    /// Returns the negotiated PDU length in bytes.
    fn pdu_len(&mut self) -> Result<usize, PlcError>;

    /// Read a contiguous block from a data block.
    ///
    /// `db` — DB number.
    /// `start` — byte offset (0-indexed).
    /// `len` — number of bytes to read.
    fn read_db(&mut self, db: u16, start: usize, len: usize) -> Result<Vec<u8>, PlcError>;

    /// Read multiple items in one S7 multi-variable request.
    ///
    /// `Err` means the whole read failed (link loss, a malformed answer).
    /// An item the PLC refuses on its own is `Ok` with `ReadResult::error`
    /// set, so the other items keep their data.
    fn read_multi(&mut self, items: &[ReadItem]) -> Result<Vec<ReadResult>, PlcError>;

    /// Return a human-readable label for the target (e.g. host:port).
    fn label(&self) -> String;
}

/// `read_multi` for clients that have no multi-variable read: one `read_db`
/// per item. An item the PLC refuses fails only that item; a link failure
/// fails the whole call.
pub fn read_multi_one_by_one<C: PlcClient + ?Sized>(
    client: &mut C,
    items: &[ReadItem],
) -> Result<Vec<ReadResult>, PlcError> {
    let mut results = Vec::with_capacity(items.len());
    for item in items {
        match client.read_db(item.db_num, item.start, item.len) {
            Ok(data) => results.push(ReadResult::ok(item.clone(), data)),
            Err(e) if e.is_link_failure() => return Err(e),
            Err(e) => results.push(ReadResult::failed(item.clone(), e)),
        }
    }
    Ok(results)
}
