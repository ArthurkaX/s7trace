//! S7 multi-read framing costs, shared by the span planner
//! (`engine::plan`) and the turbos7 backend that splits a multi-read to fit
//! the negotiated PDU.

// S7 multi-variable-read (Read Var, function 0x04) framing overhead, in bytes.
// turbos7's `read_multiple` issues exactly ONE request PDU and parses ONE
// response PDU — it never chunks — so a multi-read span must fit a single
// negotiated PDU on BOTH the request and response sides, or the PLC returns
// fewer item-results than requested (observed: "expected 15 results, got 5"
// on an S7-300 with pdu=240). Costs derived from turbos7 0.2.1 protocol/s7.rs:
//   request:  S7_MULTI_REQ_HEADER + S7_MULTI_REQ_PER_ITEM * N
//   response: S7_MULTI_RESP_HEADER + Σ (S7_MULTI_RESP_PER_ITEM + pad_even(len_i))
pub(crate) const S7_MULTI_REQ_HEADER: usize = 12; // S7 header (10) + read-param header (2)
pub(crate) const S7_MULTI_REQ_PER_ITEM: usize = 12; // 12-byte item specifier per request item
pub(crate) const S7_MULTI_RESP_HEADER: usize = 14; // S7 header (12) + param echo (2)
pub(crate) const S7_MULTI_RESP_PER_ITEM: usize = 4; // 4-byte data-item header per response item
/// Headroom kept below the negotiated PDU when sizing multi-read spans.
pub(crate) const S7_PDU_SAFETY_MARGIN: usize = 4;

/// S7 pads odd-length item data up to an even boundary in the response PDU.
pub(crate) fn pad_even(x: usize) -> usize {
    x + (x & 1)
}
