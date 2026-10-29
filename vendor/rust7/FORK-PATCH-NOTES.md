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
