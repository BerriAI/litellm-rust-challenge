#!/bin/sh
# =============================================================================
# reproduce.sh: reproduce the submission's headline memory claim.
#
#   "At 5,000 concurrent streams this router peaks at ~38.6 MiB (~39,500 KiB)
#    and PASSES the 64 MiB cap; the equivalent axum + reqwest/hyper router peaks
#    at ~184-191 MiB, about 2.9x the cap, and is DISQUALIFIED."
#
# This script builds BOTH binaries and runs the 5,000-stream soak against each,
# then prints a side-by-side verdict table. It measures; it does not assert.
#
#   submissions/PranavG19/target/release/router                     <- SUBMITTED
#   submissions/PranavG19/reference/reqwest-core/target/release/router-reqwest
#                                                                   <- reference
#
# Every command it runs is echoed to stdout before it runs, so you can re-run
# any single step by hand.
#
# -----------------------------------------------------------------------------
# HOW TO RUN
# -----------------------------------------------------------------------------
# Run it from the CHALLENGE REPO ROOT inside the pinned bench container. The
# container is required: the soak reads the router's peak RSS out of
# /proc/<pid>/status, which does not exist on macOS.
#
#   export DOCKER_HOST="unix:///path/to/colima/docker.sock"   # if using Colima
#   CTR=litellm-reproduce
#   docker run -d --name $CTR litellm-baseline:bd0579e-rust197 sleep infinity
#   docker cp submissions/PranavG19 $CTR:/work/submissions/PranavG19
#   docker exec $CTR sh -c 'cd /work && sh submissions/PranavG19/reproduce.sh'
#   docker stop $CTR; docker container rm $CTR
#
# (The bench image already carries the challenge checkout at /work, so only the
# submission directory needs copying in.)
#
# Options:
#   --concurrency N   soak concurrency for the headline run (default 5000)
#   --scaling         also sweep 100/500/1000/2000/5000 for both stacks and
#                     print the VmHWM-vs-concurrency table, showing where the
#                     reference crosses the cap
#   --skip-build      reuse already-built binaries
#
# Exit code: 0 only if the SUBMITTED router passes the cap. A DISQUALIFIED
# reference is the expected outcome, not a failure of this script.
# =============================================================================

set -u

CONCURRENCY=5000
WARMUP=200
REQUESTS=500
SKIP_BUILD=0
SCALING=0
CAP_KB=65536   # harness/src/bench.rs: memory_cap_kb = 64 * 1024

while [ $# -gt 0 ]; do
    case "$1" in
        --concurrency) CONCURRENCY="$2"; shift 2 ;;
        --scaling)     SCALING=1; shift ;;
        --skip-build)  SKIP_BUILD=1; shift ;;
        -h|--help)
            awk 'NR>1 { if (/^set -u/) exit; sub(/^# ?/, ""); print }' "$0"
            exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

# -----------------------------------------------------------------------------
# Environment
# -----------------------------------------------------------------------------
# MANDATORY. At the default soft limit of 1024 file descriptors even a 1,000-
# stream soak fails: the router holds one inbound + one outbound socket per live
# stream, so 5,000 streams need >10,000 fds. Without this line you will see
# "soak incomplete" and mistake fd exhaustion for a router bug.
ulimit -n 65536 2>/dev/null || true

SUB_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ROOT=$(CDPATH= cd -- "$SUB_DIR/../.." && pwd)
cd "$ROOT" || exit 2

SUB_MANIFEST="submissions/PranavG19/Cargo.toml"
REF_MANIFEST="submissions/PranavG19/reference/reqwest-core/Cargo.toml"
SUB_BIN="submissions/PranavG19/target/release/router"
REF_BIN="submissions/PranavG19/reference/reqwest-core/target/release/router-reqwest"
OUT_DIR="${TMPDIR:-/tmp}/reproduce-$$"
mkdir -p "$OUT_DIR"

# Echo then execute, so the transcript is a runnable script.
run() {
    printf '\n$ %s\n' "$*"
    "$@"
}

fail() { echo; echo "FATAL: $1" >&2; exit 2; }

echo "============================================================"
echo " reproduce.sh: memory comparison, custom HTTP/1 vs reqwest"
echo "============================================================"
echo "repo root      : $ROOT"
echo "headline soak  : $CONCURRENCY streams at $CONCURRENCY concurrency"
echo "memory cap     : $CAP_KB KiB (64 MiB)"
echo "fd limit       : $(ulimit -n)"
echo "rustc          : $(rustc --version 2>/dev/null || echo 'not found')"
echo "host           : $(uname -srm)"
echo "logs           : $OUT_DIR"
echo
echo "raw metric     : VmHWM from /proc/<router-pid>/status, sampled every 25 ms"
echo "                 by harness/src/bench.rs during the soak."
echo "                 Caveat, stated because it shows up in the numbers: Linux"
echo "                 reports VmHWM as max(stored hiwater_rss, current RSS) and"
echo "                 hiwater_rss is only synced on mmap/munmap, so a single"
echo "                 read taken after the soak can land slightly BELOW the"
echo "                 sampled peak. Like bench, we take max(sampled, post-run)."

[ -r /proc/self/status ] || fail "/proc is not available: run this inside the bench container."
command -v rustc >/dev/null 2>&1 || fail "no rust toolchain: run this inside the bench container."
[ -f baseline/deployments.json ] || fail "run from the challenge repo root (baseline/deployments.json not found)."

# -----------------------------------------------------------------------------
# Build
# -----------------------------------------------------------------------------
if [ "$SKIP_BUILD" = 0 ]; then
    echo
    echo "--- [1/3] building the harness (mock upstreams + bench driver), offline ---"
    run cargo build --release --offline -p harness || fail "harness build failed"

    # The SUBMITTED router MUST build --offline --locked: exact-pinned deps, no
    # network, and the reference crate is not involved (it is its own workspace).
    echo
    echo "--- [2/3] building the SUBMITTED router (offline, locked) ---"
    run cargo build --release --offline --locked --manifest-path "$SUB_MANIFEST" \
        || fail "submitted router build failed"

    # The REFERENCE lockfile was regenerated inside this image, so --offline
    # works here too. On a different image, delete
    # reference/reqwest-core/Cargo.lock; the fallback below then resolves online.
    echo
    echo "--- [3/3] building the REFERENCE axum+reqwest router (offline, locked) ---"
    if ! run cargo build --release --offline --locked --manifest-path "$REF_MANIFEST"; then
        echo "  offline+locked build of the REFERENCE failed; retrying with network resolution."
        echo "  (reference only: the submitted router above is already built and stays offline)"
        run cargo build --release --manifest-path "$REF_MANIFEST" \
            || fail "reference router build failed both offline and online"
    fi
fi

[ -x "$SUB_BIN" ] || fail "missing $SUB_BIN"
[ -x "$REF_BIN" ] || fail "missing $REF_BIN"
[ -x ./target/release/bench ] || fail "missing ./target/release/bench"
[ -x ./target/release/mock-upstream ] || fail "missing ./target/release/mock-upstream"

# -----------------------------------------------------------------------------
# One soak run: start two mock upstreams, start the router under test, hand its
# pid to bench so bench can read VmHWM, tear everything down.
#
# soak <label> <router-binary> <concurrency> [quiet]
# Writes "<phase1_peak_kb> <vmhwm_kb> <bench_exit>" to $OUT_DIR/result.<label>.
# -----------------------------------------------------------------------------
soak() {
    label="$1"
    bin="$2"
    conc="$3"
    quiet="${4:-0}"
    log="$OUT_DIR/$label.log"

    if [ "$quiet" = 0 ]; then
        echo
        echo "============================================================"
        echo " SOAK: $label, $conc streams at $conc concurrency"
        echo "   binary: $bin"
        echo "============================================================"
    fi

    # Clear leftovers from a previous run. -x matches the process name exactly,
    # so this cannot match reproduce.sh itself.
    pkill -x mock-upstream 2>/dev/null
    pkill -x router 2>/dev/null
    pkill -x router-reqwest 2>/dev/null
    sleep 0.5

    [ "$quiet" = 0 ] && echo "$ ./target/release/mock-upstream --port 9101 --profile harness/profiles/hotpath.json --name primary &"
    ./target/release/mock-upstream --port 9101 --profile harness/profiles/hotpath.json --name primary \
        >"$OUT_DIR/$label.mock1.log" 2>&1 &
    m1=$!
    [ "$quiet" = 0 ] && echo "$ ./target/release/mock-upstream --port 9102 --profile harness/profiles/hotpath.json --name secondary &"
    ./target/release/mock-upstream --port 9102 --profile harness/profiles/hotpath.json --name secondary \
        >"$OUT_DIR/$label.mock2.log" 2>&1 &
    m2=$!
    sleep 0.6

    [ "$quiet" = 0 ] && echo "$ $bin --config baseline/deployments.json --port 8080 &"
    "$bin" --config baseline/deployments.json --port 8080 >"$OUT_DIR/$label.router.log" 2>&1 &
    rp=$!
    sleep 0.8

    if ! kill -0 "$rp" 2>/dev/null; then
        echo "  router failed to start; see $OUT_DIR/$label.router.log"
        cat "$OUT_DIR/$label.router.log"
        kill "$m1" "$m2" 2>/dev/null
        echo "- - 127" >"$OUT_DIR/result.$label"
        return 1
    fi

    if [ "$quiet" = 0 ]; then
        echo "$ ./target/release/bench --router http://127.0.0.1:8080 --upstream http://127.0.0.1:9101 \\"
        echo "    --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 \\"
        echo "    --soak-concurrency $conc --warmup $WARMUP --requests $REQUESTS --router-pid $rp"
    fi
    ./target/release/bench \
        --router http://127.0.0.1:8080 \
        --upstream http://127.0.0.1:9101 \
        --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 \
        --soak-concurrency "$conc" \
        --warmup "$WARMUP" \
        --requests "$REQUESTS" \
        --router-pid "$rp" >"$log" 2>&1
    bexit=$?

    # True process high-water mark, read directly and independently of bench.
    hwm=$(awk '/^VmHWM:/ {print $2}' "/proc/$rp/status" 2>/dev/null)
    [ -n "$hwm" ] || hwm="-"

    kill "$rp" "$m1" "$m2" 2>/dev/null
    sleep 0.6

    phase1=$(sed -n 's/.*peak RSS \([0-9]*\) KiB.*/\1/p' "$log" | head -1)
    [ -n "$phase1" ] || phase1="-"

    if [ "$quiet" = 0 ]; then
        echo
        grep -E 'PHASE 1|DISQUALIFIED|soak incomplete|must succeed|^Error' "$log" || true
        echo "  BENCH_EXIT=$bexit"
        echo "  VmHWM (read from /proc/$rp/status after the run): $hwm KiB"
        echo "  full bench output: $log"
    fi

    echo "$phase1 $hwm $bexit" >"$OUT_DIR/result.$label"
    return 0
}

# max(sampled peak, post-run read); "-" means no result.
peak_of() {
    a="$1"; b="$2"
    [ "$a" = "-" ] && { echo "$b"; return; }
    [ "$b" = "-" ] && { echo "$a"; return; }
    if [ "$a" -gt "$b" ]; then echo "$a"; else echo "$b"; fi
}
verdict() {
    case "$1" in
        -|"") echo "NO RESULT" ;;
        *) if [ "$1" -gt "$CAP_KB" ]; then echo "DISQUALIFIED"; else echo "PASS"; fi ;;
    esac
}
mib() { case "$1" in -|"") echo "-" ;; *) awk -v k="$1" 'BEGIN{printf "%.1f", k/1024}' ;; esac; }

# -----------------------------------------------------------------------------
# Headline run
# -----------------------------------------------------------------------------
soak submitted "$SUB_BIN" "$CONCURRENCY"
soak reference "$REF_BIN" "$CONCURRENCY"

read -r SUB_P1 SUB_HWM SUB_EXIT <"$OUT_DIR/result.submitted"
read -r REF_P1 REF_HWM REF_EXIT <"$OUT_DIR/result.reference"
SUB_PEAK=$(peak_of "$SUB_P1" "$SUB_HWM")
REF_PEAK=$(peak_of "$REF_P1" "$REF_HWM")

echo
echo "================================================================================"
echo " VERDICT: soak: $CONCURRENCY streams at $CONCURRENCY concurrency, cap $CAP_KB KiB"
echo "================================================================================"
printf '%-32s | %-28s | %-28s\n' "" "SUBMITTED (custom HTTP/1)" "REFERENCE (axum + reqwest)"
printf '%-32s-+-%-28s-+-%-28s\n' "--------------------------------" "----------------------------" "----------------------------"
printf '%-32s | %-28s | %-28s\n' "binary" "target/release/router" "router-reqwest"
printf '%-32s | %-28s | %-28s\n' "phase-1 sampled peak RSS (KiB)" "$SUB_P1" "$REF_P1"
printf '%-32s | %-28s | %-28s\n' "VmHWM after run (KiB)" "$SUB_HWM" "$REF_HWM"
printf '%-32s | %-28s | %-28s\n' "PEAK = max of the two (KiB)" "$SUB_PEAK" "$REF_PEAK"
printf '%-32s | %-28s | %-28s\n' "peak vs 64.0 MiB cap (MiB)" "$(mib "$SUB_PEAK")" "$(mib "$REF_PEAK")"
printf '%-32s | %-28s | %-28s\n' "bench exit code" "$SUB_EXIT" "$REF_EXIT"
printf '%-32s | %-28s | %-28s\n' "VERDICT" "$(verdict "$SUB_PEAK")" "$(verdict "$REF_PEAK")"
echo "================================================================================"
if [ "$SUB_PEAK" != "-" ] && [ "$REF_PEAK" != "-" ] && [ "$SUB_PEAK" -gt 0 ]; then
    echo "reference / submitted peak memory ratio: $(awk -v a="$REF_PEAK" -v b="$SUB_PEAK" 'BEGIN{printf "%.2fx", a/b}')"
fi
echo "raw logs: $OUT_DIR"

# -----------------------------------------------------------------------------
# Optional scaling sweep
# -----------------------------------------------------------------------------
if [ "$SCALING" = 1 ]; then
    echo
    echo "================================================================================"
    echo " SCALING SWEEP: peak KiB vs soak concurrency (this takes a few minutes)"
    echo "================================================================================"
    printf '%10s | %14s %-13s | %14s %-13s\n' "streams" "submitted KiB" "verdict" "reference KiB" "verdict"
    printf '%10s-+-%14s-%-13s-+-%14s-%-13s\n' "----------" "--------------" "-------------" "--------------" "-------------"
    for c in 100 500 1000 2000 5000; do
        soak "scale-submitted-c$c" "$SUB_BIN" "$c" 1
        soak "scale-reference-c$c" "$REF_BIN" "$c" 1
        read -r s1 s2 _ <"$OUT_DIR/result.scale-submitted-c$c"
        read -r r1 r2 _ <"$OUT_DIR/result.scale-reference-c$c"
        sp=$(peak_of "$s1" "$s2"); rp2=$(peak_of "$r1" "$r2")
        printf '%10s | %14s %-13s | %14s %-13s\n' "$c" "$sp" "$(verdict "$sp")" "$rp2" "$(verdict "$rp2")"
    done
    echo "================================================================================"
    echo "Committed evidence for this sweep (3 replicates):"
    echo "  submissions/PranavG19/evidence/memory-scaling/"
else
    echo
    echo "Per-concurrency scaling (100/500/1000/2000/5000) and the crossover point where"
    echo "the reference exceeds the cap: re-run with --scaling, or read the committed"
    echo "evidence at submissions/PranavG19/evidence/memory-scaling/"
fi

case "$(verdict "$SUB_PEAK")" in
    PASS) echo; echo "RESULT: the SUBMITTED router is under the cap. Claim reproduced."; exit 0 ;;
    *)    echo; echo "RESULT: the SUBMITTED router did NOT pass. Claim NOT reproduced."; exit 1 ;;
esac
