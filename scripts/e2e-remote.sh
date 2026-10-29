#!/usr/bin/env bash
# End-to-end smoke test for s7trace remote mode. Runs on Linux and on
# Windows (Git Bash).
#
# Runs the full pipeline (CLI -> private HTTP transport -> server -> PLC).
#
# Default: against a PLC port where nothing listens. Verifies that:
#   - remote CLI status works
#   - CLI tag-add via -r submits and receives result
#   - tag is marked bad=1, bad_class=disconnected
#   - bit-level addresses (DBX) are accepted
#   - command queue/result tables reflect execution
#
# S7TRACE_E2E_SIM=1: first starts the S7 simulator (examples/s7sim.rs) on the
# PLC port and expects good reads instead: tag-add succeeds, no tag is bad,
# and `read` returns the value.
#
# Pre-conditions:
#   - cargo build (target/debug/s7trace, or s7trace.exe on Windows)
#   - with S7TRACE_E2E_SIM=1, cargo on PATH (the script builds the example)
#
# Usage:
#   bash scripts/e2e-remote.sh
#   S7TRACE_E2E_SIM=1 bash scripts/e2e-remote.sh

case "$(uname -s)" in
    MINGW* | MSYS* | CYGWIN*) EXE=.exe ;;
    *) EXE= ;;
esac

BIN="${S7TRACE_BIN:-./target/debug/s7trace$EXE}"
SIM_BIN=./target/debug/examples/s7sim$EXE
USE_SIM="${S7TRACE_E2E_SIM:-0}"

if [[ ! -x "$BIN" ]]; then
    echo "error: s7trace binary not found at $BIN"
    exit 2
fi

# A port on 127.0.0.1 where nothing listens right now.
free_port() {
    local p
    while :; do
        p=$((20000 + RANDOM % 40000))
        if ! (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
            echo "$p"
            return
        fi
    done
}

WORK=$(mktemp -d)
DB="$WORK/s7trace_e2e.db"
SVR_LOG="$WORK/server.log"
SIM_LOG="$WORK/s7sim.log"
HTTP_PORT=$(free_port)
PLC_PORT=$(free_port)
SERVER_PID=
SIM_PID=

# Stop only the processes this script started, by PID.
stop_pid() {
    local pid=$1
    [[ -n "$pid" ]] || return 0
    kill "$pid" 2>/dev/null || return 0
    for _ in $(seq 1 100); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
    done
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

cleanup() {
    stop_pid "$SERVER_PID"
    stop_pid "$SIM_PID"
    rm -rf "$WORK"
}
trap cleanup EXIT

if [[ "$USE_SIM" == 1 ]]; then
    echo "==> 0. Start the S7 simulator on 127.0.0.1:$PLC_PORT"
    cargo build --quiet --example s7sim || exit 2
    "$SIM_BIN" --port "$PLC_PORT" --db 5997:64 > "$SIM_LOG" 2>&1 &
    SIM_PID=$!
    for _ in $(seq 1 100); do
        grep -q "listening on" "$SIM_LOG" 2>/dev/null && break
        sleep 0.1
    done
    grep -q "listening on" "$SIM_LOG" || {
        echo "    FAIL: simulator did not start"
        cat "$SIM_LOG"
        exit 2
    }
    echo "    OK (pid $SIM_PID)"
fi

echo "==> 1. Seed DB"
"$BIN" --db "$DB" --local-db admin-sql \
    "INSERT INTO plc (name, host, rack, slot, enabled)
     VALUES ('test_plc', '127.0.0.1:$PLC_PORT', 0, 2, 1);" >/dev/null 2>&1
"$BIN" --db "$DB" --local-db admin-sql \
    "INSERT INTO poll_group (name, period_ms, enabled)
     VALUES ('fast', 100, 1);" >/dev/null 2>&1
echo "    OK"

echo "==> 2. Start s7trace server in background"
"$BIN" --db "$DB" server --noui --http-bind "127.0.0.1:$HTTP_PORT" > "$SVR_LOG" 2>&1 &
SERVER_PID=$!
for _ in $(seq 1 100); do
    "$BIN" --db "$DB" -r "http://127.0.0.1:$HTTP_PORT" status >/dev/null 2>&1 && break
    kill -0 $SERVER_PID 2>/dev/null || break
    sleep 0.2
done
if ! kill -0 $SERVER_PID 2>/dev/null; then
    echo "    FAIL: server died"
    cat "$SVR_LOG"
    exit 3
fi
echo "    OK (pid $SERVER_PID)"

echo "==> 3. Verify remote CLI status"
status=$("$BIN" --db "$DB" \
    -r "http://127.0.0.1:$HTTP_PORT" \
    status --format json 2>&1)
echo "$status" | grep -q '"service": *"s7trace"' || {
    echo "    FAIL: remote CLI status failed"
    echo "    $status"
    exit 4
}
echo "    OK"

# Checks a tag-add result: with the simulator it must succeed without a bad
# class, without a PLC it must report bad_class=disconnected.
check_tag_add() {
    local out=$1 step=$2
    echo "    $out"
    if [[ "$USE_SIM" == 1 ]]; then
        if ! echo "$out" | grep -q "success" || echo "$out" | grep -q "bad_class"; then
            echo "    FAIL: expected a good tag-add against the simulator"
            exit "$step"
        fi
    else
        echo "$out" | grep -q "bad_class=disconnected" || {
            echo "    FAIL: expected 'bad_class=disconnected'"
            exit "$step"
        }
    fi
    echo "    OK"
}

echo "==> 4. CLI tag-add via -r (i16 address)"
out=$("$BIN" --db "$DB" \
    -r "http://127.0.0.1:$HTTP_PORT" \
    --remote-timeout-ms 5000 \
    tag-add --plc test_plc --name counter.entries \
    --address DB5997.DBW0 --type i16 \
    --poll-group fast --storage-hook on_change 2>&1)
check_tag_add "$out" 5

echo "==> 5. CLI tag-add via -r (bit-level address DBX)"
out=$("$BIN" --db "$DB" \
    -r "http://127.0.0.1:$HTTP_PORT" \
    --remote-timeout-ms 5000 \
    tag-add --plc test_plc --name flag.section_run \
    --address DB5997.DBX10.1 --type bool \
    --poll-group fast --storage-hook on_change 2>&1)
check_tag_add "$out" 6

echo "==> 6. CLI status via -r"
out=$("$BIN" --db "$DB" \
    -r "http://127.0.0.1:$HTTP_PORT" \
    status --format json 2>&1)
echo "$out" | grep -q '"tags"' || {
    echo "    FAIL: status JSON missing 'tags' field"
    exit 7
}
echo "    OK"

echo "==> 7. CLI read via -r (plc_read kind)"
out=$("$BIN" --db "$DB" \
    -r "http://127.0.0.1:$HTTP_PORT" \
    --remote-timeout-ms 5000 \
    read --plc test_plc --address DB5997.DBW0 --type i16 2>&1)
echo "    $out"
if [[ "$USE_SIM" == 1 ]]; then
    echo "$out" | grep -qE '"ok": *true' && echo "$out" | grep -qE '"value_i": *0' || {
        echo "    FAIL: expected a good read of 0 from the simulator"
        exit 8
    }
else
    echo "$out" | grep -qE "(disconnected|failed|not_connected)" || {
        echo "    FAIL: expected disconnection or failure for read"
        exit 8
    }
fi
echo "    OK"

echo "==> 8. DB inspection: tags + command queue"
echo "    --- tags ---"
"$BIN" --db "$DB" --local-db sql \
    "SELECT id, name, address, bad, COALESCE(bad_class, '-') AS bc
     FROM tag ORDER BY id;" 2>&1 | tail -10
echo "    --- commands ---"
"$BIN" --db "$DB" --local-db sql \
    "SELECT state, COUNT(*) AS n
     FROM command_request GROUP BY state;" 2>&1 | tail -5
echo "    --- results ---"
"$BIN" --db "$DB" --local-db sql \
    "SELECT cr.ok, COUNT(*) AS n
     FROM command_result cr
     JOIN command_request cmd ON cmd.id = cr.command_id
     GROUP BY cr.ok;" 2>&1 | tail -5
if [[ "$USE_SIM" == 1 ]]; then
    bad=$("$BIN" --db "$DB" --local-db --json sql \
        "SELECT COUNT(*) FROM tag WHERE bad = 1;" 2>/dev/null)
    echo "$bad" | grep -q '"rows":\[\[0\]\]' || {
        echo "    FAIL: expected no bad tags with the simulator: $bad"
        exit 9
    }
fi

echo
echo "==> ALL E2E CHECKS PASSED"
echo "    Server log (last 5 lines):"
tail -5 "$SVR_LOG"
