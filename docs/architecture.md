# s7trace architecture

Read-only S7 data-collection service. This document reflects the current
(post-reboot) structure.

## Data flow

```text
                         ┌──────────────── s7trace server ────────────────┐
CLI ──enqueue (HTTP)──▶  command_queue ──claim──▶ command_worker           │
                         (SQLite)                    │ execute(Op)         │
                                                     ▼                     │
                                          ops::execute / legacy arms       │
                                          (DB writes, poller control)      │
                                                                           │
   poll_group threads ──PollResult──▶ sample_writer ──▶ SQLite + Snapshot  │
                         (channel)                                         │
                         ◀── HTTP GET /status,/tags,... (dedicated read conn)
                         └─────────────────────────────────────────────────┘
```

## Two interaction modes

`s7trace` is one binary used two ways:

- **Server** (`s7trace server`): owns the PLC connections, the poller threads,
  the command queue worker, the config-apply worker, the sample-writer, and the
  HTTP API. The HTTP API binds early and answers HTTP 503 (`server starting: <step>`)
  while startup `VACUUM` and initialization run, before collection starts.
- **Client** (the other subcommands): mutating/action commands are routed to a
  running server with `-r HOST`. They are serialized and **enqueued** on the
  durable SQLite command queue; the server claims and executes them and writes
  a result the client waits for. Read-only `sql` may instead inspect a stopped
  or copied database with `--local-db`. Write-capable `admin-sql` is explicit
  local maintenance and must only be used while the server is stopped.

## Unified command core (`src/engine/ops.rs`)

Every mutating operation is described by one typed value, `Op`
(`#[serde(tag = "action")]`), and executed by exactly one function,
`execute(&ExecCtx, op) -> OpOutput`. The server and internal local execution
path share it:

- the **server** command-worker deserializes a queued `request_json` into an
  `Op` and runs `execute(ExecCtx::server(..), op)` (with live registries);
- tests and maintenance code may run `execute(ExecCtx::local(conn), op)`
  directly. Public action commands require a configured remote server.

`MIGRATED_ACTIONS` gates which actions go through the core; the server routes
those before the legacy `match` in `workers/command/`. The tags, metric-sets,
and PLC/poll-group operations are unified here (their old duplicate
local-vs-server implementations were removed). Some server-side maintenance
actions (history, collection, raw reads) remain on dedicated arms in
`workers/command/{admin,control,plc_read}.rs` by design — the CLI for those is a
thin validate-and-enqueue client.

## Server workers (`src/engine/workers/`)

- **poller** (`engine/poller.rs`): one thread per `(plc, poll_group)`. Builds a
  read plan, reads the PLC, and sends a `PollResult` batch down a channel.
  Reconnects use capped exponential backoff + jitter to avoid hammering an
  offline PLC. A poller does not touch the socket directly — it drives a
  [`PlcHandle`] to the per-PLC actor (below) at a priority equal to its poll
  period. All tags decoded from a single PLC answer share the same arrival
  timestamp (`ts`).
- **PLC actor** (`plc/actor.rs`): one connection-owning thread per PLC, serving
  reads from a **priority mailbox**. A single S7 connection serializes reads on
  the wire regardless; the actor makes that serialization *fair*. Previously
  every poll-group thread shared an `Arc<Mutex<dyn PlcClient>>` and held it for
  its whole poll cycle, so a slow group (long multi-read sweep) starved a fast
  group sharing the PLC. Now each consumer holds a cheap, cloneable handle with
  its own priority (lower poll period = higher priority; interactive one-off
  reads preempt all pollers), the lock is held for only one read at a time, and
  a fast group waits at most one in-flight read instead of a whole slow cycle.
- **command** (`workers/command/`): claims pending queue entries (lease-based),
  dispatches each by `CommandKind`, and writes the result.
- **apply** (`workers/apply.rs`): applies pending configuration changes
  (`db::config_apply`) and (re)spawns the affected poller threads, so config
  edits take effect without a restart. Besides what the change names, every
  apply compares the running pollers with the database (tag set, period, PDU)
  and rebuilds those that differ, stops those with nothing left to poll, and
  starts the missing ones.
- **sample_writer** (`workers/sample_writer.rs`): drains the poll-result
  channel, persists samples/cycles to SQLite, and updates the in-memory
  `Snapshot`.

## Storage

SQLite in WAL mode (`synchronous=NORMAL`, `busy_timeout=5000`,
`foreign_keys=ON`; see `db/schema.rs`). The initial schema lives in
`migrations/0001_initial.sql` and is embedded in the binary at compile time.

The command worker, the config-apply worker, the supervisor and the control
window share one control `Connection` behind a mutex, so whatever starts or
stops pollers does so one at a time. The sample-writer, the HTTP API and
retention open their **own** WAL connections: their reads run concurrently with
the rest, and only writes take turns (SQLite allows one writer at a time). A
command that waits on a PLC, such as a read or a connect to an unreachable
host, holds the control mutex but not the sample-writer. The writer and the
control connection wait up to 60 s for the write lock rather than the default
5 s, and the writer retries a batch that still found the database locked, so a
long write elsewhere delays samples instead of dropping them. Latest values for reads come from
the in-memory `Snapshot` (`engine/snapshot.rs`), not from SQLite.

The HTTP layer supports optional bearer-token authentication via the
`S7TRACE_TOKEN` environment variable; when unset or empty the server is open
(default). The CLI client sends the matching `Authorization: Bearer …` header
automatically when the variable is set.

On Windows, the server may also start the embedded native control window in
`platform/windows.rs`. It reads status from the shared database and enqueues
typed control requests directly into the durable queue; it does not loop back
through HTTP. `server --noui` disables it.

## PLC backend (`src/plc/`)

`PlcClient` is a small trait; the default backend is `turbos7` (a vendored
pure-Rust S7 client — no native `snap7` needed). A mock backend powers tests.

Multi-reads are chunked to fit the negotiated PDU. Both clients ask for 960
bytes; the CPU answers with the smaller of that and its own maximum. The PLC
actor records the size each connect negotiates, and the supervisor queues a plan
rebuild when it differs from the size the running plans were built for (a PLC
offline at startup is planned with the 240 default). Because some PLCs (notably
S7-300) truncate a multi-read response even when the request fits, each client
keeps an adaptive per-batch item cap that halves on truncation and converges to
a value the device honours.

## Module map

| Path | Responsibility |
|---|---|
| `src/main.rs` | Entry point, arg parsing, `dispatch` |
| `src/handlers/` | CLI command handlers, by domain |
| `src/engine/ops.rs` | Unified command core (`Op`, `ExecCtx`, `execute`) |
| `src/engine/server.rs` | `Server`, `ServerConfig`, `run_server_with_config` |
| `src/engine/workers/` | poller spawn, command, apply, sample_writer |
| `src/engine/poller.rs` | Polling loop + reconnect backoff |
| `src/engine/snapshot.rs` | In-memory latest-value cache |
| `src/api/` | HTTP transport on `axum`/`tokio` (`mod.rs`) + handlers (`handlers.rs`, `status.rs`) |
| `src/db/` | schema/migrations, command_queue, validation, config_apply |
| `src/plc/` | `PlcClient` trait, `turbos7` backend, mock |
| `src/plc/actor.rs` | Per-PLC connection actor + priority mailbox (`PlcHandle`) |
| `src/codec.rs` | Raw-bytes ↔ typed-value decoding |
| `src/types.rs` | Shared types (`Op` field shapes, `CommandKind`, `ExitCode`, …) |
