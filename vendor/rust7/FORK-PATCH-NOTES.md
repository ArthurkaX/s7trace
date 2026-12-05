# rust7 fork patch notes

This is a **local fork** of `rust7` 0.1.2 (crates.io, MIT, Davide Nardella,
<https://github.com/davenardella/rust7>), used only by s7trace's legacy
`S7TRACE_PLC_BACKEND=rust7` backend. The crate is otherwise unmodified: `src/`,
`Cargo.toml`, `LICENSE`, `README.md` and `CHANGELOG.md` of the published
package, without `doc/`, `examples/` and the lock file.

## BUG: an answer with less data than asked is returned as zeros

**Affected:** `src/client.rs`, `S7Client::read_area` (and so `read_db`).

**Symptom:** a Read Var answer whose item header is intact but whose data
section is empty or shorter than the request returned `Ok(())`. The caller's
buffer, zeroed by the caller, was left zeroed past the bytes that arrived, so
s7trace recorded zeros as good values.

**Root cause:** the payload was copied as
`min(bytes_read - 18, chunk_size)` with nothing comparing it to `chunk_size`,
and `read_area` has no way to report how many bytes it filled.

**Fix:** after the return-code check, the declared payload
(`telegram length - 7 - 18`) must be at least `chunk_size`; otherwise the new
`S7Error::S7ShortData` is returned. The whole telegram has been read by then,
so the connection stays in step and needs no reconnect. s7trace maps the error
to `ProtocolError`, which marks the affected tags bad.

The check is `<`, not `!=`: a payload longer than asked is not data loss.

## The PDU length asked for is 960, and a telegram is read whole

**Affected:** `src/client.rs`, `PDU_LEN_REQ`, `read_area` and `write_area`.

**Change:** Setup Communication asks for 960 bytes instead of 480. The CPU
answers with the smaller of that and its own maximum, so an S7-300 still
negotiates 240 and an S7-400 480, while a CPU that takes 960 now gets it.

**BUG fixed alongside:** the answer telegram was taken with a single
`stream.read`, which may return only part of it; the rest was then read as the
start of the next answer. With a larger PDU that becomes likely. The telegram
is now read with `read_exact` for the length its ISO header declares.

The negotiated length is capped at 960: the answer is read into a buffer of
that size, and the telegram length is checked against the negotiated PDU, so a
device answering more than was asked for would otherwise overrun it.
