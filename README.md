# LiteLLM Rust Challenge: the hot path is the game

The upstream responds in ~0 ms. **Every microsecond in the report is YOUR
code.** Build a Rust router for Anthropic's `/v1/messages`, put it under load,
and see how close you can get to direct-to-upstream latency:

**5,000 concurrent streams. 64 MiB of memory. One binary.**

This is a recruiting challenge for engineers who enjoy making the fast path
faster. At this latency scale, JSON re-serialization, a per-request allocation,
one contended lock, or buffering one SSE frame is visible in the score. The
winning ideas may involve byte-splicing SSE passthrough, aggressively reused
connections, allocation-free routing state, or something nobody has tried
yet. Those are hints, not a solution.

## What you build

Submit a standalone Rust binary named `router` that implements the functional
contract in [SPEC.md](SPEC.md). It routes Anthropic Messages requests across
configured deployments, handles streaming and non-streaming responses, and
survives the correctness gate's failures and rate limits.

The `baseline/` crate is intentionally straightforward. It is the bar to
beat, not a tuned implementation.

## The game

Correctness gates performance. Once a submission passes the gate, the scored
run uses `harness/profiles/hotpath.json`: zero configured TTFT and zero
configured inter-token delay. The harness measures the time from request start
to the first SSE byte, compares router requests with direct upstream requests,
and reports **added overhead in microseconds** at high concurrency.

The primary score is lower-is-better:

```text
SCORE = 0.7 × added-overhead p99 (µs)
      + 0.3 × added-overhead p50 (µs)
```

The default scored run is 5,000 requests at 32 concurrent requests, with a
500-request warmup, after a 1,000-stream concurrency soak. Push
`--soak-concurrency` to 5,000 when you are ready. Throughput is reported as a
diagnostic. Peak RSS is a hard rule: `VmHWM` must stay **at or below
64 MiB (65,536 KiB)** during the scored run or the submission is disqualified.

### Baseline bar

The reference baseline was measured locally using the hotpath profile at
32 latency concurrency after a 1,000-stream soak. The current bar is:

```text
added overhead p50: 1,360.66 µs
added overhead p99: 4,954.90 µs
peak RSS:           58,328 KiB
```

Numbers are machine-dependent; the published challenge run records the exact
command and environment alongside the result.

## How to submit

1. Fork this repository.
2. Create your own Cargo crate in `submissions/<github-handle>/`.
3. Make `cargo build --release --manifest-path submissions/<github-handle>/Cargo.toml`
   produce a binary named `router`.
4. Add a required `WRITEUP.md` in that directory. Explain your design and
   include profiling evidence: a flamegraph, `perf` output, or equivalent.
5. Open a PR. Do not commit credentials, `target/`, or generated artifacts.

The number matters. So does the write-up: thoughtful performance evidence and
clear engineering tradeoffs matter for recognition and recruiting, not just
having the smallest number on one machine.

## Run it

```bash
cargo build --release

# Correctness gate: owns its mock upstreams, temporary configs, and baseline.
./target/release/verify \
  --router-bin target/release/router \
  --mock-bin target/release/mock-upstream \
  --profile harness/profiles/default.json

# Scored baseline run (the hotpath profile is the default for bench).
./target/release/mock-upstream --port 9101 \
  --profile harness/profiles/hotpath.json --name primary &
./target/release/mock-upstream --port 9102 \
  --profile harness/profiles/hotpath.json --name secondary &
./target/release/router --config baseline/deployments.json --port 8080 &
ROUTER_PID=$!
./target/release/bench \
  --router http://127.0.0.1:8080 \
  --upstream http://127.0.0.1:9101 \
  --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 \
  --router-pid "$ROUTER_PID"
```

Use `--soak-concurrency 5000` to push the concurrency target. Use smaller
`--requests` values for iteration, but publish scored results with the
default warmup and request count.

To sanity-check the harness without router work, run `bench` with
`--router` and `--upstream` pointing at the same mock process. It prints a
`SELF-CHECK PASS` line and the measured near-zero overhead.

## Recognition

Prizes and public recognition are placeholders until the event details are
finalized. We plan to highlight the fastest implementations and the most
interesting write-ups.

See [SPEC.md](SPEC.md), [submissions/README.md](submissions/README.md), and
[LICENSE](LICENSE).
