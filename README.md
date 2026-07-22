# LiteLLM Rust Challenge

Build the fastest Rust AI routing SDK/gateway for Anthropic's `/v1/messages`
API. The winner is not the most featureful proxy: it is the implementation
that keeps time-to-first-token low while routing around realistic failures at
high concurrency.

## The challenge

Submit a standalone Rust binary named `router`. It accepts an Anthropic
Messages request, chooses among configured upstream deployments, and returns a
correct streaming or non-streaming Anthropic response. The harness injects
slow, failing, and jittery upstreams and can drive up to 5,000 concurrent
streams. See [SPEC.md](SPEC.md) for the contract.

Prizes and public recognition will be announced here. We expect to publish
leaderboard results, interesting implementation write-ups, and selected
solutions.

## How to enter

1. Fork this repository.
2. Put your own Cargo crate in `submissions/<github-handle>/`.
3. Ensure `cargo build --release --manifest-path submissions/<github-handle>/Cargo.toml`
   produces a binary called `router`.
4. Open a PR against this repository. Do not include credentials or generated
   build artifacts.

The reference implementation in `baseline/` is a deliberately simple bar to
beat, not a performance-optimized solution.

## Scoring

Only submissions that pass the correctness gate are scored:

* **TTFT: 50%** — streaming time-to-first-token, with emphasis on p50 and p99.
* **Added overhead: 30%** — latency added by the router compared with direct
  upstream requests.
* **Peak RSS: 20%** — peak resident memory while under load.

The harness reports throughput and all component measurements alongside a
weighted `SCORE`. Lower latency, overhead, and memory are better; higher
throughput is used as a diagnostic and tie-breaker.

## Quickstart

```bash
cargo build --release
./target/release/verify --router-bin target/release/router --mock-bin target/release/mock-upstream --profile harness/profiles/default.json
./target/release/mock-upstream --port 9101 --profile harness/profiles/default.json --name primary &
./target/release/mock-upstream --port 9102 --profile harness/profiles/default.json --name secondary &
./target/release/router --config baseline/deployments.json --port 8080 &
ROUTER_PID=$!
./target/release/bench --router http://127.0.0.1:8080 --upstream http://127.0.0.1:9101 --router-pid "$ROUTER_PID" --requests 200
```

The benchmark can sample a router process's high-water RSS when given
`--router-pid`. A short CI smoke test uses reduced concurrency and request
counts.

See [SPEC.md](SPEC.md), [submissions/README.md](submissions/README.md), and
[LICENSE](LICENSE).
