#!/bin/sh
# =============================================================================
# run.sh: ONE command a reviewer runs to validate THIS submission end to end.
#
# It builds the router, runs the full test suite, clippy (-D warnings), rustfmt
# --check, the challenge harness `verify` (the 7 gate checks), the ast-grep lint
# suite, and the memory soak at BOTH 1000 and 5000 concurrent streams, printing
# every command it runs, each step's RAW exit code on its own line, and a final
# PASS/FAIL summary.
#
# This is NOT reproduce.sh: reproduce.sh compares the router against the
# reqwest/hyper reference to reproduce the *memory headline*. run.sh validates
# the submission itself against the contract.
#
# WHERE TO RUN IT
#   From the challenge repo root, inside the pinned bench container (the soak
#   reads peak RSS from /proc/<pid>/status, which does not exist on macOS):
#       docker exec $CTR sh -c 'cd /work && sh submissions/PranavG19/run.sh'
#   It is safe to invoke from any cwd; it locates the repo root from its own path.
# =============================================================================

set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
SUB="$SCRIPT_DIR"                               # submissions/PranavG19
ROOT=$(CDPATH= cd -- "$SUB/../.." && pwd)        # challenge repo root
MANIFEST="$SUB/Cargo.toml"
ROUTER_BIN="$SUB/target/release/router"

cd "$ROOT" || { echo "FATAL: cannot cd to repo root $ROOT" >&2; exit 2; }

echo "=============================================================="
echo " run.sh: submission self-validation"
echo "   submission: $SUB"
echo "   repo root:  $ROOT"
echo "=============================================================="
echo

# ulimit is MANDATORY: at the default 1024 fds even the baseline fails the
# 1000-stream soak (each stream is two sockets).
echo "+ ulimit -n 65536"
ulimit -n 65536 2>/dev/null || echo "WARN: could not raise the fd limit; the soak may fail"
echo "fd limit now: $(ulimit -n)"
echo

FAILED=""
note() { # name code
    echo "$1_EXIT=$2"
    [ "$2" = "0" ] || FAILED="$FAILED $1"
    echo
}
# Report an optional gate we could not run (tool absent and not installable
# offline) as SKIPPED, one clear notice, and it does NOT count toward the FAIL
# verdict. Same idea lints/run.sh uses when ast-grep is missing.
skip() { # name reason
    echo "NOTICE: $2"
    echo "$1_EXIT=skipped   (not counted toward the verdict)"
    echo
}

# --- toolchain: the pinned image ships neither clippy nor rustfmt ------------
echo "+ rustup component add clippy rustfmt"
rustup component add clippy rustfmt
echo "RUSTUP_EXIT=$?   (advisory: the clippy/fmt gates below auto-skip if the components can't be installed, and run when they can)"
echo

# --- build the router (release, offline) -------------------------------------
echo "+ cargo build --release --offline --manifest-path $MANIFEST"
cargo build --release --offline --manifest-path "$MANIFEST"
note BUILD $?

# --- harness binaries (verify/mock-upstream/bench) needed by the gates below --
if [ -x target/release/verify ] && [ -x target/release/mock-upstream ] && [ -x target/release/bench ]; then
    echo "harness binaries already present; skipping harness build"
    echo
else
    echo "+ cargo build --release --offline -p harness"
    cargo build --release --offline -p harness
    note HARNESS_BUILD $?
fi

# --- tests -------------------------------------------------------------------
echo "+ cargo test --release --offline --manifest-path $MANIFEST"
cargo test --release --offline --manifest-path "$MANIFEST"
note TEST $?

# --- clippy (warnings are errors) --------------------------------------------
# clippy is an optional rustup component: the pinned offline image ships neither
# it nor rustfmt, and the `rustup component add` above cannot fetch them without
# network. When clippy is genuinely unrunnable we SKIP with a notice rather than
# record a FAIL; when it IS present we run it and a real lint (-D warnings) still
# fails the build.
if cargo clippy --version >/dev/null 2>&1; then
    echo "+ cargo clippy --release --offline --manifest-path $MANIFEST -- -D warnings"
    cargo clippy --release --offline --manifest-path "$MANIFEST" -- -D warnings
    note CLIPPY $?
else
    skip CLIPPY "cargo-clippy unavailable and not installable offline: skipping the clippy gate."
fi

# --- formatting --------------------------------------------------------------
# Same story as clippy: rustfmt is an optional component the pinned image lacks.
# Skip with a notice when it cannot run; when present, a real formatting
# violation still fails the build.
if cargo fmt --version >/dev/null 2>&1; then
    echo "+ cargo fmt --manifest-path $MANIFEST -- --check"
    cargo fmt --manifest-path "$MANIFEST" -- --check
    note FMT $?
else
    skip FMT "cargo-fmt (rustfmt) unavailable and not installable offline: skipping the fmt gate."
fi

# --- harness verify: the 7 gate checks ---------------------------------------
echo "+ ./target/release/verify --router-bin $ROUTER_BIN --mock-bin target/release/mock-upstream --profile harness/profiles/default.json"
timeout 180 ./target/release/verify \
    --router-bin "$ROUTER_BIN" \
    --mock-bin target/release/mock-upstream \
    --profile harness/profiles/default.json
note VERIFY $?

# --- ast-grep lint suite (skips cleanly if ast-grep is absent) ---------------
echo "+ sh $SUB/lints/run.sh"
sh "$SUB/lints/run.sh"
note LINTS $?

# --- memory soak at 1000 and 5000 concurrent streams -------------------------
run_bench() { # concurrency warmup requests label
    conc="$1"; warm="$2"; reqs="$3"; label="$4"
    echo "+ soak: concurrency=$conc warmup=$warm phase2-requests=$reqs"
    ./target/release/mock-upstream --port 9101 --profile harness/profiles/hotpath.json --name primary &
    M1=$!
    ./target/release/mock-upstream --port 9102 --profile harness/profiles/hotpath.json --name secondary &
    M2=$!
    sleep 0.5
    "$ROUTER_BIN" --config baseline/deployments.json --port 8080 &
    RP=$!
    sleep 0.7
    echo "+ ./target/release/bench --router http://127.0.0.1:8080 --upstream http://127.0.0.1:9101 --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 --soak-concurrency $conc --warmup $warm --requests $reqs --router-pid $RP"
    ./target/release/bench \
        --router http://127.0.0.1:8080 \
        --upstream http://127.0.0.1:9101 \
        --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 \
        --soak-concurrency "$conc" --warmup "$warm" --requests "$reqs" \
        --router-pid "$RP"
    code=$?
    kill "$RP" "$M1" "$M2" 2>/dev/null
    sleep 0.3
    note "$label" "$code"
}
run_bench 1000 500 5000 BENCH_1000_SOAK
run_bench 5000 200 500 BENCH_5000_SOAK

# --- verdict -----------------------------------------------------------------
echo "=============================================================="
if [ -z "$FAILED" ]; then
    echo " RUN.SH: PASS, every gate that ran is green."
    echo "=============================================================="
    exit 0
fi
echo " RUN.SH: FAIL, failing steps:$FAILED"
echo "=============================================================="
exit 1
