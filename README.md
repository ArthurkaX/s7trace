# s7trace

[![CI](https://github.com/ArthurkaX/s7trace/actions/workflows/ci.yml/badge.svg)](https://github.com/ArthurkaX/s7trace/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/ArthurkaX/s7trace)](LICENSE)

> **Disclaimer:** This is an independent third-party tool. It is not an official
> Siemens product and is not affiliated with, sponsored by, or endorsed by
> Siemens. It is provided "as is" and does not replace official engineering,
> diagnostic, or safety procedures.

**A read-only black box for investigating intermittent faults in Siemens
S7-300/400 systems.**

`s7trace` continuously polls a focused set of PLC addresses and records their
history in a portable SQLite database. It can stay on site for hours, days, or
weeks until a rare fault happens again. When it does, you investigate the actual
sequence of events before, during, and after the failure—not an operator's
recollection or a normal-looking online snapshot taken too late.

The engineer does not have to remain on site. The `s7trace server` stays next to
the PLC on an industrial PC or service laptop, while the same small executable
acts as a remote CLI. From another office or another city you can check whether
data is fresh, change a diagnostic set, perform a one-off read, add an event
note, and query the history without opening a remote desktop session or creating
a second connection to the PLC.

This is not a SCADA package and not another visualization stack. Its narrower
job is to provide the evidence that is usually missing when an intermittent
industrial fault has to be explained.

> `s7trace` is currently intended for Siemens S7-300/400 PLCs. It is read-only
> by design and never writes values to PLC memory.

## The problem it solves

Intermittent faults tend to disappear before an engineer reaches the machine.
They may occur once a week, only at night, or only under a rare combination of
states. By the time somebody connects STEP 7, the current values are normal,
diagnostic buffers are limited, and reproducing the condition on production
equipment may be impossible or unsafe.

Without continuous recording, the investigation becomes guesswork:

- Which signal changed first?
- Was it a cause or a consequence?
- How long did the intermediate state last?
- Has the same transition sequence occurred before?
- What were the neighbouring mechanisms doing at that moment?

With `s7trace`, you select only the signals relevant to the current hypotheses,
choose their polling periods, start a named dataset, and leave the recorder
running. When the problem returns, the complete timeline is still in SQLite.

This is especially useful for remote support. A short site visit may be enough
to place the recorder safely in the controls network; the rest of the
investigation can happen through compact CLI commands. The on-site server owns
the only PLC connection. Remote clients talk to `s7trace`, never directly to the
CPU.

## Why I built it

About a decade ago I saw a process historian on a site for the first time and
immediately understood how I wanted to work from then on. I used STEP 7
Analyzer, iba, and later the free Telegraf → InfluxDB → Grafana stack. Continuous
monitoring repeatedly gave me the evidence needed to solve the most difficult
and elusive faults.

![The former manual workflow: read STEP 7 code, copy addresses, write Telegraf configuration, configure InfluxDB queries and Grafana charts, and analyse plots by hand](img/manual-troubleshooting-workflow.svg)

The arrival of capable LLMs changed the two most labour-intensive parts of that
workflow. There is no longer a good reason to copy hundreds of addresses by
hand, nor to inspect every time-series manually.

I export the original STEP 7 project with another tool I created,
[`awl-text-sync`](https://github.com/ArthurkaX/awl-text-sync). I discuss the
symptoms and possible causes with an LLM, review a minimal set of diagnostic
tags, and leave `s7trace` collecting until the fault appears again. The LLM can
then help construct SQL queries, compare transitions, calculate durations, and
test hypotheses against the recorded database.

## How the engineer, LLM, project, and recorder work together

The engineer talks to one LLM agent throughout the investigation. The agent
combines two different views of the same machine:

- the **static view**—program logic, symbols, DB layouts, and cross-references
  exported from the STEP 7 project by `awl-text-sync`;
- the **runtime view**—current status, selected signals, event notes, and
  recorded history obtained through the remote `s7trace` CLI.

![s7trace workflow: engineer and LLM agent combine the STEP 7 project with runtime evidence from an on-site recorder](img/s7trace-workflow.svg)

The key point is that the agent does not infer the machine state from the
program alone. It can compare what the project says *should* happen with what
the recorder proves *did* happen. The engineer remains responsible for the
hypothesis, tag selection, safety, and final decision.

The LLM does not replace the controls engineer and receives no ability to
control the PLC. It helps read the program, design the observation, and analyse
recorded evidence. Configuration changes go through typed `s7trace` commands,
history is exposed through bounded read-only SQL, and only the server owns the
PLC connection.

## What s7trace provides

- Continuous polling of one or more S7-300/400 PLCs.
- Thematic metric sets for a drive, conveyor, handshake, sequence, or fault.
- Independent polling groups with different periods.
- Change history, poll cycles, and diagnostic events in SQLite.
- Live tag and set changes without restarting the server.
- One-off typed and raw reads for address diagnostics.
- Timestamped notes that align operator observations with PLC data.
- Visibility into bad tags, stale polling, and queue state.
- Compact JSON/JSONL output for scripts and LLM agents.
- Full remote operation through the CLI and a durable command queue.
- A small native Windows control window for set state and polling freshness.

SQLite is deliberate: one file holds configuration, history, events, and queue
state. It is easy to copy, archive, inspect with standard tools, or give to an
LLM agent under read-only access.

### On-site control window

On Windows, the server includes a deliberately small local panel for checking
metric sets, active and bad tag counts, effective polling rate, and data age.
It can enable or disable a selected set and adjust a single poll group's period.
The CLI remains the full local and remote engineering interface.

![s7trace Windows control window showing metric sets and stale polling](img/s7trace_window.png)

## Typical workflow

1. Export the STEP 7 project with `awl-text-sync`.
2. Describe the symptoms and identify signals that distinguish the main
   hypotheses.
3. Add the PLC, polling groups, and diagnostic tags to `s7trace`.
4. Leave the server on site and operate the recording remotely through the CLI.
5. Wait for the fault to recur.
6. Query SQLite for event boundaries, transition order, durations, and similar
   episodes.
7. Verify the conclusion against the PLC program and the physical process.

Do not record everything merely because it is available. A small signal set
chosen to separate concrete hypotheses puts less load on the PLC and produces a
far clearer investigation.

## Quick start

### Build

A stable Rust toolchain is required:

```sh
cargo build --release
```

The main binary is written to `target/release/s7trace` (`s7trace.exe` on
Windows).

Release builds for Windows (x86_64) and Linux (x86_64, statically linked) are
on the [releases page](https://github.com/ArthurkaX/s7trace/releases).

### Start the on-site server

```sh
# Server, SQLite database, HTTP CLI transport, and Windows control window
s7trace --db s7trace.db server

# Headless, with the CLI transport bound to localhost only
s7trace --db s7trace.db server --noui --http-bind 127.0.0.1:7707
```

Port `7707` is the default CLI transport port. The server is the only process
that polls PLCs and writes the live database; action commands are serialized
through its durable queue.

Stop the server with Ctrl+C (or SIGTERM on Linux), or Exit in the control
window: it stops polling and records a clean `server_stop`. A second Ctrl+C
exits at once.

### Work remotely through the CLI

The two roles are intentionally separated. Only `s7trace server` must remain on
site. The engineer needs the same executable and uses `-r` to route commands to
that server:

```sh
# Check the recorder from another city
s7trace -r s7trace-site.example status

# Return current problems in an LLM-friendly format
s7trace -r s7trace-site.example sql --format jsonl \
  "SELECT * FROM v_tag_status WHERE bad = 1"

# Enable a prepared diagnostic set
s7trace -r s7trace-site.example set-enable intermittent_fault

# Put an operator report on the same timeline as the PLC samples
s7trace -r s7trace-site.example note "The stop occurred again" \
  --plc line1 --dataset incident_2026_07
```

Set `S7TRACE_SERVER` to avoid repeating `-r`; use `S7TRACE_PORT` or
`--server-port` for a non-default port. A bare host, `host:port`, and a full
`http://host:port` URL are accepted.

For scripts and LLM agents, add `--json` (or set `S7TRACE_JSON=1`): every
command then prints one JSON envelope with a stable error code, a retry hint
and the queued `command_id`. A command that times out keeps running on the
server; follow it with `command-wait <command_id>` instead of resubmitting. See
[`docs/machine-output.md`](docs/machine-output.md).

Do not expose port `7707` directly to the public Internet. Use a VPN or another
protected private network and enable `S7TRACE_TOKEN`.

### Configure a recording

The addresses below are examples. Replace them with values reviewed for your
PLC.

```sh
# Define a PLC and a 100 ms polling group
s7trace -r 127.0.0.1 plc-add --name line1 \
  --host 192.168.0.50:102 --rack 0 --slot 2
s7trace -r 127.0.0.1 poll-group-add --name fast --period-ms 100

# Create a focused set and add a validated tag
s7trace -r 127.0.0.1 set-create --plc line1 --name intermittent_fault
s7trace -r 127.0.0.1 tag-add --plc line1 --name Motor.Speed \
  --address DB1.DBW0 --type i16 --poll-group fast --set intermittent_fault

# Start a named investigation dataset
s7trace -r 127.0.0.1 collection-start --plc line1 \
  --dataset incident_2026_07 --set intermittent_fault

s7trace -r 127.0.0.1 status
```

`status` includes a `writer:` line: how far the sample-writer is behind the
pollers, now and at worst in the last hour. Lag that keeps growing means
samples are queued in memory faster than the database takes them; the server
log then says whether the writer was waiting for the database or writing.

Tags can also be imported from a small YAML-shaped signal file:

```yaml
signals:
  - name: Motor.Speed
    address: DB1.DBW0
    type: i16
  - name: Conveyor.Running
    address: DB1.DBX10.0
    type: bool
```

```sh
s7trace -r 127.0.0.1 tag-import --plc line1 --file signals.yaml \
  --set intermittent_fault --poll-group fast --validate
```

A poll group belongs to no PLC: `poll-group-add --name fast` defines a period
that tags of any PLC can use, and `poll-group-set-period` changes it for every
PLC that polls the group. Give each PLC its own groups if their periods should
differ.

By default a tag stores a sample only when its value changes
(`--storage-hook on_change`). That keeps the database small but hides how often
the value was read: a value that stayed at 8 for an hour leaves one row.
`--storage-hook periodic` stores every poll, so repeats (8 -> 8) and pulses one
poll long show, at the cost of a row per tag per cycle. Set it per tag with
`tag-add`, `tag-import` or `tag-update`. No hook sees a pulse shorter than the
poll period: latch or count it in the PLC, or poll the tag in a faster group.

`tag-rename --plc P --name OLD --to NEW` (or `--id N --to NEW`) renames a tag.
Its samples, sets and polling refer to it by id, so they follow it.

### Query the recorded evidence

Query a running remote server:

```sh
s7trace -r 127.0.0.1 sql --format jsonl \
  "SELECT * FROM v_tag_status WHERE bad = 1"
```

`tag.last_ts` and `last_value_*` (also in `v_tag_status`) are the last stored
sample, not the last read. Under the default `on_change` hook that is the last
change: a value that held still for an hour shows an hour-old `last_ts` while
it is polled every 100 ms. Whether a PLC is being read shows in `status`
(`last_ok`, `health`) and in `poll_cycle`.

Inspect a stopped or copied database offline:

```sh
s7trace --local-db --db s7trace.db sql \
  "SELECT name, last_value_i FROM tag"
```

The `sql` command accepts read-only `SELECT`, `WITH`, and `PRAGMA` statements,
applies a row limit, and has a timeout. This is a practical boundary for LLM
tools: ask the agent to inspect the schema and construct narrow queries instead
of dumping the entire time-series into its context. A server answers at most
10000 rows whatever `--limit` says; a cut result says so (`truncated` in JSON,
a note on stderr otherwise).

`schema` lists the tables and views, and `schema TABLE` the columns of one.
Both are plain read-only queries, so `sql` can do the same:

```sh
s7trace -r 127.0.0.1 schema poll_cycle
s7trace -r 127.0.0.1 sql "SELECT name, type FROM pragma_table_info('poll_cycle')"
```

To pull the raw samples of some tags over a long window, use `sample-export`
instead. It has no row cap: it reads in pages, merges the tags in timestamp
order and streams JSON Lines or CSV:

```sh
s7trace -r 127.0.0.1 sample-export --tag motor.speed --tag motor.state \
  --since "2026-10-22 00:00" --until 2026-10-23 --format csv --out day.csv
```

Times are UTC (`YYYY-MM-DD[ HH:MM[:SS]]`), RFC 3339 with an offset, or Unix
microseconds; `--until` is exclusive. Rows carry `cycle_id` and `span_id`:
samples of one poll cycle share `cycle_id`, and `span_id` names the DB range
read in one request (one `read_span` row per range, shared by every cycle that
reads it). `ts` is when the PLC answered that request, the same for every tag
it carried; a cycle that needs several requests spans a few milliseconds. To
rebuild the state at one poll, group by `cycle_id` rather than by timestamp.

Restarts and pauses are recorded in `event_marker`: `server_start` (with the
downtime since the previous stop), `server_stop`, `collection_start` and
`collection_stop`. When the previous run ended without a clean stop (a crash
or a killed process), the next start writes its `server_stop` with
`"clean": false`, dated by the last cycle or collection change of that run:

```sh
s7trace -r 127.0.0.1 sql "SELECT datetime(ts / 1000000, 'unixepoch') AS t, kind, details_json
  FROM event_marker WHERE kind LIKE 'server_%' OR kind LIKE 'collection_%' ORDER BY ts"
```

Run `s7trace --help` for all commands and `s7trace <command> --help` for one
command's exact options.

> **Possible next step:** I am considering a small chart workflow in which a
> CLI command requests a time window and a chosen set of tags, then opens a
> local web view containing the resulting plots. This is a roadmap idea, not a
> feature in the current release; configuration, collection, and analysis are
> CLI/SQL-driven today.

### Bound the database size

Samples are kept forever by default. Set a sample retention window and the
server deletes older samples while collection runs, together with the poll
cycles and read spans nothing references any more:

```sh
s7trace -r s7trace-site.example history-policy --sample-days 30
```

Cleanup runs a minute after the server starts and then once a day, in small
batches with pauses so it does not stall sample writing. Poll cycles have their
own window (`--cycle-days`, default 14); past it, only the cycles that samples
still reference are kept. Before any are deleted, each complete UTC day is
summarised in `poll_cycle_daily`, per PLC and poll group: cycles, failures,
overruns, latency and the longest gap between cycles (`max_gap_ms`, ending at
`max_gap_end_ts`). That table keeps telling a polling outage from a quiet
stretch after the cycles themselves are gone:

```sh
s7trace -r 127.0.0.1 sql "SELECT date(day_ts / 1000000, 'unixepoch') AS day, plc_id, poll_group_id,
  cycles, failed, round(max_gap_ms / 60000.0, 1) AS max_gap_min FROM poll_cycle_daily ORDER BY day_ts"
```

`sample_rollup` and `event_marker` (which also holds the `state_duration`
intervals) are pruned in the same pass, each on its own window. Both default to
60 days (two months), and 0 keeps one forever. A database upgraded from before
this default existed gets it too: the first pass after the upgrade deletes
rollups and events older than 60 days, so raise the windows first if you need
more:

```sh
s7trace -r s7trace-site.example history-policy --rollup-days 730 --event-days 365
```

On a running server that pass comes a minute after start. To be sure nothing is
deleted when upgrading, set the windows before the new server first starts:
any local command of the new binary migrates the database, and `admin-sql`
then sets them (NULL keeps forever):

```sh
s7trace --local-db --db s7trace.db sql "SELECT rollup_cutoff_days, event_cutoff_days FROM history_cleanup_policy"
s7trace --local-db --db s7trace.db admin-sql "UPDATE history_cleanup_policy SET rollup_cutoff_days = 730, event_cutoff_days = 365 WHERE poll_group_id IS NULL"
```

Rollups are the compact long-term form of samples, so give them a longer window
than `--sample-days`; neither depends on the other. The newest `server_*` and
`collection_*` marker of each PLC is never deleted, because startup reads it to
tell how the previous run ended.

Deleted rows leave free space inside the file that new samples reuse. When at
least a quarter of the file is free (and at least 64 MB), the server runs
`VACUUM` at startup, before collection starts, and the file shrinks. This
rewrites the whole database: it takes minutes on a large file and needs free
disk space about the size of the result. Every 10 seconds the log shows how far
it has got and about how long is left; `history-vacuum` prints the same to
stderr every 5 seconds. Meanwhile the server answers every client with
`server unavailable: server starting: vacuum 43% reading, … about 5m left`
(`server_unavailable`, retryable) instead of leaving its port closed. If it fails, for
example on a full disk, the server logs it and starts on the unchanged
database. `server --no-startup-vacuum` skips it.

## Operational safety

Although `s7trace` never writes PLC memory, cyclic reads still consume CPU
communication resources. Begin with a small number of tags and conservative
periods, watch the status, and expand gradually. Be particularly careful with
old or already heavily loaded controllers.

If port `7707` is reachable beyond localhost, set the same `S7TRACE_TOKEN` value
for the server and every client. When the variable is unset or empty,
authentication is disabled.

```sh
# Server process
S7TRACE_TOKEN=change-me s7trace --db s7trace.db server

# Remote client process
S7TRACE_TOKEN=change-me s7trace -r s7trace-site.example status
```

Do not publish production SQLite databases. They may contain equipment names,
program structure, PLC addresses, timestamps, and process data.

## Architecture

![Data flow: the PLC is read by pollers into a current-value snapshot that is persisted to SQLite; the server and its durable queue update the snapshot, while the CLI and read-only SQL read history back out](img/architecture-dataflow.svg)

- The per-PLC actor owns the PLC connection and serializes all reads.
- SQLite stores configuration, history, events, and command state.
- The CLI is the interface for both engineers and LLM agents.
- Metric sets define focused groups of signals.
- Datasets separate one investigation from another.

A single SQLite file holds every domain: the topology and configuration that
define what is recorded, the recorded history and events, and the durable
command queue. The read-only views along the bottom are the practical entry
points for the `sql` command.

![Map of the s7trace SQLite schema grouped by domain: topology and configuration tables define what is recorded, history and event tables hold the evidence with sample as the core change history, and command-queue tables form the control plane, with read-only views exposing it all to the sql command](img/schema-map.svg)

See [`docs/architecture.md`](docs/architecture.md) for implementation details.

## Further reading

- [`docs/concept.md`](docs/concept.md) — design principles and scope.
- [`docs/architecture.md`](docs/architecture.md) — data flow and components.
- [`docs/server-ui.md`](docs/server-ui.md) — native Windows control window.
- [`docs/machine-output.md`](docs/machine-output.md) — the `--json` envelope,
  error codes and exit codes for scripts and agents.
- [`docs/cli-ergonomics.md`](docs/cli-ergonomics.md) — proposed CLI improvements.
- [`docs/spike-multiread-chunking.md`](docs/spike-multiread-chunking.md) — S7
  multi-read batching and PDU constraints.
- [`migrations/0001_initial.sql`](migrations/0001_initial.sql) — initial SQLite
  schema embedded in the binary.

## Development

### Tests on Linux

```sh
cargo test
```

No PLC, no Snap7 and no download are needed. Besides the unit tests, `cargo
test` runs s7trace against a simulated S7 PLC: `tests/support/s7sim.rs` is a
small S7comm server that answers the COTP handshake, PDU negotiation and DB
reads the way a CPU does, including item errors for a missing DB or an
out-of-range span, and optionally the S7-300 truncation of multi-reads.

- `tests/sim_client.rs` runs both PLC backends (turbos7, the default, and
  rust7) against it: every data type, reads split to fit a 240-byte PDU,
  truncated responses, item errors and reconnecting.
- `tests/sim_server.rs` runs the `s7trace server` binary and the remote CLI
  against it: recorded samples, value changes, a PLC that goes away and comes
  back.

The remote end-to-end script runs on Linux too. Plain, it expects the
negative results of a PLC port where nothing listens; with
`S7TRACE_E2E_SIM=1` it first starts the simulator and expects good reads:

```sh
cargo build
bash scripts/e2e-remote.sh
S7TRACE_E2E_SIM=1 bash scripts/e2e-remote.sh
```

The simulator also runs on its own, for manual work:

```sh
cargo run --example s7sim -- --port 10102 --pdu 240 --db 1:64 --db 2:128
```

### Windows scripts

The PowerShell scripts in `scripts/` (`*.ps1`) are the Windows path: the Snap7
scripts need a Snap7 Windows server in `snap7/`, and `smoke-rtt.ps1` a real
PLC. They are not needed on Linux.

## Project status

This began as my own field troubleshooting tool and is published for engineers
who find the same workflow useful. Interfaces and the database schema may still
change. The default S7 backend uses the vendored pure-Rust `turbos7` client; a
native Snap7 dependency is not required for the normal build.

The Windows PowerShell scripts can use a separately obtained local Snap7 server
to simulate a PLC during development. The `snap7/` directory is ignored, Snap7
is not bundled or distributed with `s7trace`, and it is not required at runtime
or for the tests (see [Development](#development)).

## License

`s7trace` is released under the [MIT License](LICENSE). The vendored `turbos7`
dependency retains its upstream dual-license declaration; see
[Third-party notices](THIRD_PARTY_NOTICES.md).
