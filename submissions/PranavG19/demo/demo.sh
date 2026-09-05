#!/bin/sh
# =============================================================================
# demo.sh: a runnable demo of the two things this submission is actually about.
#
#   PART A  SSE fidelity: boot the router in front of a mock upstream, issue ONE
#           streaming request, and prove the client received the upstream's SSE
#           bytes BYTE-FOR-BYTE, including a deliberately UNKNOWN/future event
#           type (`some_future_event_2099`), and that they STREAMED (first byte
#           long before completion), never whole-body-buffered.
#
#   PART B  Memory: kick off the 5,000-stream soak and show the router's peak
#           VmHWM climbing LIVE and staying under the 64 MiB cap.
#
# WHERE TO RUN IT
#   Inside the pinned bench container (needs /proc for VmHWM, cargo, python3),
#   from a checkout that has submissions/PranavG19 at <repo-root>/submissions/:
#       docker exec $CTR sh -c 'cd /work && sh submissions/PranavG19/demo/demo.sh'
#   It locates the repo root from its own path, so any cwd is fine.
#
# It raises the fd limit (mandatory for the soak) and prints every command's RAW
# exit code. It never masks an exit code behind a pipe.
# =============================================================================

set -u

DEMO_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)     # submissions/PranavG19/demo
SUB=$(CDPATH= cd -- "$DEMO_DIR/.." && pwd)                # submissions/PranavG19
ROOT=$(CDPATH= cd -- "$SUB/../.." && pwd)                 # challenge repo root
MANIFEST="$SUB/Cargo.toml"
ROUTER_BIN="$SUB/target/release/router"
WORK="${TMPDIR:-/tmp}/pranavg19-demo"
mkdir -p "$WORK"

cd "$ROOT" || { echo "FATAL: cannot cd to repo root $ROOT" >&2; exit 2; }

echo "=============================================================="
echo " demo.sh: SSE byte-exactness + 5,000-stream memory"
echo "   submission: $SUB"
echo "   repo root:  $ROOT"
echo "   scratch:    $WORK"
echo "=============================================================="
echo

echo "+ ulimit -n 65536   (mandatory: 5,000 streams = >10,000 fds)"
ulimit -n 65536 2>/dev/null || echo "WARN: could not raise fd limit"
echo "fd limit now: $(ulimit -n)"
echo

# --- build --------------------------------------------------------------------
echo "+ cargo build --release --offline --manifest-path $MANIFEST"
cargo build --release --offline --manifest-path "$MANIFEST"
echo "BUILD_ROUTER_EXIT=$?"
echo

if [ -x target/release/mock-upstream ] && [ -x target/release/bench ]; then
    echo "harness binaries already present; skipping harness build"
else
    echo "+ cargo build --release --offline -p harness"
    cargo build --release --offline -p harness
    echo "BUILD_HARNESS_EXIT=$?"
fi
echo

[ -x "$ROUTER_BIN" ] || { echo "FATAL: router binary missing at $ROUTER_BIN" >&2; exit 2; }

cleanup() {
    [ -n "${RP:-}" ] && kill "$RP" 2>/dev/null
    [ -n "${MOCK:-}" ] && kill "$MOCK" 2>/dev/null
    [ -n "${M1:-}" ] && kill "$M1" 2>/dev/null
    [ -n "${M2:-}" ] && kill "$M2" 2>/dev/null
    [ -n "${SAMPLER:-}" ] && kill "$SAMPLER" 2>/dev/null
}
trap cleanup EXIT INT TERM

# =============================================================================
# PART A: byte-exact SSE relay, including an unknown/future event type
# =============================================================================
echo "=============================================================="
echo " PART A: streaming SSE relayed byte-for-byte (unknown event too)"
echo "=============================================================="

UP_PORT=9201
RTR_PORT=8080
UP_BODY="$WORK/upstream-sent-body.bin"
CLIENT_RAW="$WORK/client-received.raw"
DEPLOY_A="$WORK/deployments-demo.json"

cat > "$DEPLOY_A" <<JSON
[
  {"name":"demo","base_url":"http://127.0.0.1:$UP_PORT","api_key":"test-key","model":"claude-3-5-sonnet","aliases":["claude-sonnet"],"weight":1,"rpm":100000}
]
JSON
echo "+ wrote demo config -> $DEPLOY_A (routes model 'claude-sonnet' to the SSE mock)"

echo "+ python3 demo/sse_mock.py $UP_PORT $UP_BODY   (streaming SSE upstream)"
python3 "$SUB/demo/sse_mock.py" "$UP_PORT" "$UP_BODY" &
MOCK=$!
sleep 0.6

echo "+ $ROUTER_BIN --config $DEPLOY_A --port $RTR_PORT"
"$ROUTER_BIN" --config "$DEPLOY_A" --port "$RTR_PORT" >"$WORK/router-a.log" 2>&1 &
RP=$!
sleep 0.7
if ! kill -0 "$RP" 2>/dev/null; then
    echo "FATAL: router failed to start; log:" >&2; cat "$WORK/router-a.log" >&2; exit 2
fi

echo
echo "+ python3 demo/sse_client.py $RTR_PORT '<streaming request>' $CLIENT_RAW"
python3 "$SUB/demo/sse_client.py" "$RTR_PORT" \
    '{"model":"claude-sonnet","max_tokens":16,"stream":true,"messages":[{"role":"user","content":"hi"}]}' \
    "$CLIENT_RAW"
CLIENT_EXIT=$?
echo "SSE_CLIENT_EXIT=$CLIENT_EXIT"
echo

kill "$RP" 2>/dev/null; RP=""
wait "$MOCK" 2>/dev/null; MOCK=""

# Split the client's response into head and body. The router rewrites the HEAD
# (strips hop-by-hop, injects Connection); only the BODY must be byte-identical.
CLIENT_BODY="$WORK/client-received-body.bin"
python3 - "$CLIENT_RAW" "$CLIENT_BODY" <<'PY'
import sys
raw = open(sys.argv[1], "rb").read()
i = raw.find(b"\r\n\r\n")
head, body = (raw[:i], raw[i+4:]) if i >= 0 else (b"", raw)
open(sys.argv[2], "wb").write(body)
print("---- response HEAD the client saw (router-rewritten) ----")
print(head.decode("latin1"))
PY
echo

echo "+ cmp upstream-sent body  vs  client-received body"
if cmp "$UP_BODY" "$CLIENT_BODY"; then
    echo "SSE_BYTE_EXACT_EXIT=0   -> client body is BYTE-IDENTICAL to what the upstream sent"
    SSE_OK=1
else
    echo "SSE_BYTE_EXACT_EXIT=$?   -> MISMATCH"
    SSE_OK=0
fi
echo "  upstream body: $(wc -c < "$UP_BODY") bytes   client body: $(wc -c < "$CLIENT_BODY") bytes"
echo

echo "+ grep for the deliberately-unknown event type in what the CLIENT received"
if grep -a "some_future_event_2099" "$CLIENT_BODY" >/dev/null; then
    echo "UNKNOWN_EVENT_FORWARDED_EXIT=0   -> the future/unknown event survived the relay:"
    grep -a "some_future_event_2099" "$CLIENT_BODY" | sed 's/^/      /'
    UNK_OK=1
else
    echo "UNKNOWN_EVENT_FORWARDED_EXIT=1   -> unknown event was NOT forwarded"
    UNK_OK=0
fi
echo

# =============================================================================
# PART B: the 5,000-stream soak, with live VmHWM under the 64 MiB cap
# =============================================================================
echo "=============================================================="
echo " PART B: 5,000-stream soak; peak VmHWM live, cap = 65,536 KiB"
echo "=============================================================="

echo "+ target/release/mock-upstream --port 9101 (primary) / --port 9102 (secondary)"
./target/release/mock-upstream --port 9101 --profile harness/profiles/hotpath.json --name primary >"$WORK/mock1.log" 2>&1 &
M1=$!
./target/release/mock-upstream --port 9102 --profile harness/profiles/hotpath.json --name secondary >"$WORK/mock2.log" 2>&1 &
M2=$!
sleep 0.6

echo "+ $ROUTER_BIN --config baseline/deployments.json --port $RTR_PORT"
"$ROUTER_BIN" --config baseline/deployments.json --port "$RTR_PORT" >"$WORK/router-b.log" 2>&1 &
RP=$!
sleep 0.8
if ! kill -0 "$RP" 2>/dev/null; then
    echo "FATAL: router failed to start; log:" >&2; cat "$WORK/router-b.log" >&2; exit 2
fi

# Live VmHWM sampler: reads the router's OWN peak RSS from /proc every 250 ms,
# independent of bench, so a reviewer watches the high-water mark climb and
# settle under the cap in real time.
(
    peak=0
    while kill -0 "$RP" 2>/dev/null; do
        hwm=$(awk '/^VmHWM:/{print $2}' "/proc/$RP/status" 2>/dev/null)
        rss=$(awk '/^VmRSS:/{print $2}' "/proc/$RP/status" 2>/dev/null)
        [ -n "$hwm" ] || { sleep 0.25; continue; }
        [ "$hwm" -gt "$peak" ] 2>/dev/null && peak="$hwm"
        printf '    [live] VmRSS=%6s KiB  VmHWM(peak)=%6s KiB  cap=65536 KiB\n' "${rss:-?}" "$hwm"
        sleep 0.25
    done
) &
SAMPLER=$!

echo
echo "+ ./target/release/bench --router ... --soak-concurrency 5000 --router-pid $RP"
./target/release/bench \
    --router "http://127.0.0.1:$RTR_PORT" \
    --upstream http://127.0.0.1:9101 \
    --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 \
    --soak-concurrency 5000 --warmup 200 --requests 500 \
    --router-pid "$RP" >"$WORK/bench.out" 2>&1
BENCH_EXIT=$?

kill "$SAMPLER" 2>/dev/null; SAMPLER=""
RPID_DISPLAY="$RP"
FINAL_HWM=$(awk '/^VmHWM:/{print $2}' "/proc/$RP/status" 2>/dev/null)
kill "$RP" "$M1" "$M2" 2>/dev/null; RP=""; M1=""; M2=""

echo
echo "---- bench output (soak = 5,000 streams @ 5,000 concurrency) ----"
grep -E "PHASE 1|SCORE|peak RSS|DISQUALIFIED|phase-1 peak|soak incomplete" "$WORK/bench.out" || cat "$WORK/bench.out"
echo "----------------------------------------------------------------"
echo "BENCH_EXIT=$BENCH_EXIT"
echo "VmHWM read directly from /proc/$RPID_DISPLAY/status after the soak: ${FINAL_HWM:-unknown} KiB (cap 65536)"
echo "  (bench's sampled phase-1 peak above is the authoritative number; a single"
echo "   post-run VmHWM read can land slightly below it: Linux syncs hiwater_rss"
echo "   on mmap/munmap, not on every read.)"
echo

# =============================================================================
# Verdict
# =============================================================================
echo "=============================================================="
echo " VERDICT"
echo "=============================================================="
FAIL=0
[ "${SSE_OK:-0}" = 1 ] && echo "  [PASS] SSE body relayed byte-for-byte" || { echo "  [FAIL] SSE not byte-exact"; FAIL=1; }
[ "${UNK_OK:-0}" = 1 ] && echo "  [PASS] unknown/future event type forwarded verbatim" || { echo "  [FAIL] unknown event lost"; FAIL=1; }
[ "$CLIENT_EXIT" = 0 ] && echo "  [PASS] streaming client completed (first byte before completion)" || { echo "  [FAIL] client exit $CLIENT_EXIT"; FAIL=1; }
[ "$BENCH_EXIT" = 0 ] && echo "  [PASS] 5,000-stream soak completed under the 64 MiB cap" || { echo "  [FAIL] bench exit $BENCH_EXIT (soak did not qualify)"; FAIL=1; }
echo "=============================================================="
if [ "$FAIL" = 0 ]; then
    echo " demo.sh: PASS"
    exit 0
fi
echo " demo.sh: FAIL"
exit 1
