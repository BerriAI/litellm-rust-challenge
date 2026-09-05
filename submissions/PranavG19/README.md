# PranavG19: a hand-rolled safe-Rust HTTP/1 splice router

A single-binary router for `POST /v1/messages` (the Anthropic Messages API) built on a
hand-rolled HTTP/1 splice proxy, no `hyper`, `reqwest`, or `axum`, because the
challenge headline (5,000 streams / 64 MiB / one binary) is a *memory* problem the
frameworks lose on arithmetic before any code runs.

**Headline result:** 5,000 concurrent streams complete at **~38.6 MiB `VmHWM`**
(39,528 KiB) versus **~184 MiB** (188,760 KiB) for an `axum`+`reqwest` build of the same
logic. The custom stack is well under the 64 MiB cap (~40% headroom) while the reference
is disqualified; all 7/7 correctness checks pass and added TTFT sits at the
measurement-noise floor (p50 overhead clamps to 0.00 µs in several runs).

## Quick start

Run from the **challenge repo root**, inside the pinned bench container. The soak reads
`VmHWM` from Linux `/proc/<pid>/status`, which does not exist on macOS. Raise the fd
limit first (5,000 streams = two sockets each = >10,000 fds; at the default 1024 even the
1,000-stream soak starves):

```bash
ulimit -n 65536

# Build the router  →  submissions/PranavG19/target/release/router
cargo build --release --manifest-path submissions/PranavG19/Cargo.toml

# Validate the whole submission: build, tests, clippy -D warnings, fmt --check,
# the 7-check verify gate, the lint suite, and the soak at 1,000 and 5,000 streams.
sh submissions/PranavG19/run.sh

# Reproduce the memory headline: same soak against the router AND the reqwest/hyper
# reference, printed side-by-side (add --scaling for the full 100→5,000 table).
sh submissions/PranavG19/reproduce.sh
```

## What's here

```
src/                       ~1,200 lines, #![forbid(unsafe_code)]: config / http1
                           (framing + ChunkDecoder) / proxy (pool, failover, relay) /
                           tls / main, plus in-tree tests
tests/fuzz_framing.rs      fixed-seed framing fuzzer (cargo test target)
run.sh                     one-command submission self-validation (contract)
reproduce.sh               one-command memory comparison vs the reference
WRITEUP.md                 the full writeup: design, tradeoffs, memory law, profiling
INTERVIEW.md               design walkthrough / Q&A companion
evidence/memory-scaling/   raw per-cell bench output (3 replicates) behind every
                           memory number, source of truth for 38.6 / 184 MiB / 4.78×
evidence/profiling/        real CPU + allocation flamegraphs, DHAT and Callgrind reports
lints/                     9 ast-grep structural rules encoding this router's contract
reference/reqwest-core/    the axum+reqwest build (disqualified at 5,000; one branch away)
demo/                      a runnable demonstration of the router in action
```

For the full design, tradeoffs, memory law, and profiling, read **`WRITEUP.md`**.
