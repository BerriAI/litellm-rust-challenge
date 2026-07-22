# Router specification

## Entrypoint

A submission is one Cargo crate with a release binary named `router`. The
binary must accept:

```text
router --config deployments.json --port <p>
```

It listens on localhost and remains a single process. Any Rust crate is
allowed, but external processes and services are not.

## HTTP contract

Implement `POST /v1/messages`. Accept and forward Anthropic Messages API JSON,
including `model`, `messages`, `max_tokens`, and `stream`. Return compatible
JSON for non-streaming requests and `text/event-stream` for streaming
requests. Streaming must preserve every SSE event and ordering, including
`message_start`, `content_block_start`, `content_block_delta`, `message_delta`,
and `message_stop`, plus unknown future event types. Do not buffer the complete
response before the first event.

## Configuration and routing

The config is an array such as:

```json
[{"name":"west","base_url":"http://127.0.0.1:9101","api_key":"secret",
  "model":"claude-3-5-sonnet","aliases":["claude-sonnet"],"weight":2,"rpm":1200}]
```

`name`, `base_url`, `model`, `weight`, and `rpm` are required. `api_key` and
`aliases` are optional. Client model names map to a deployment's model or
aliases. Required behavior is weighted load balancing; per-deployment RPM
limiting with rejection or retry on another deployment; failover after 5xx or
timeout to another eligible deployment; and cooldown after two consecutive
failures for 10 seconds. Success resets the failure counter. A final 4xx is
not retryable.

## Correctness gate

The harness owns controlled mock deployments for the gate and checks:

* streaming fidelity for all required Anthropic SSE event types;
* valid non-streaming Anthropic JSON;
* weighted distribution within a stated tolerance;
* per-deployment RPM enforcement and spillover;
* failover from an always-failing deployment; and
* cooldown suppression followed by recovery after the cooldown window.

Passing this gate is required before any performance result is accepted.

## Hot-path performance run

The scored profile is `harness/profiles/hotpath.json`: `ttft_ms=0` and
`inter_token_ms=0`. The mock upstream emits the first SSE bytes immediately,
so upstream latency is approximately zero and router overhead dominates.
`bench` has two deliberately separate phases. Phase 1 is a pass/fail
concurrency soak: it switches the controlled mocks to
`harness/profiles/soak.json`, opens N streaming requests through the router,
requires every stream to finish with `message_stop`, and samples router
`VmHWM` during the run. Phase 2 switches the mocks back to hotpath and times
from request start to the first SSE byte using `Instant`, then compares router
and direct-upstream samples in microseconds. The benchmark client uses a
connection pool sized for the requested concurrency so the generator does not
accidentally become the bottleneck.

The default scored run is 5,000 requests after an explicit 500-request
warmup, at 32 concurrent in-flight requests, following a 1,000-stream soak.
The harness supports the 5,000-concurrency target with
`--soak-concurrency 5000`. The primary score is:

```text
SCORE = 0.7 × added-overhead p99 (µs) + 0.3 × added-overhead p50 (µs)
```

Lower is better. Added overhead is computed by subtracting direct-upstream
percentiles from the corresponding router percentiles; negative overhead
values are clamped to zero for scoring. Throughput is reported as a
diagnostic, not a weighted score component.

The benchmark requires `--router-pid` and reads `/proc/<pid>/status` `VmHWM`.
Peak RSS must remain **at or below 65,536 KiB (64 MiB)** during the scored run.
Exceeding the cap disqualifies the result. The challenge target is
5,000 concurrent streaming requests in one process under this cap.

At this scale, JSON parsing and re-serialization, per-request allocations,
lock contention, connection setup, and buffering are all fair game for the
benchmark to expose. Implementations may use any safe Rust design, but may
not call external processes or services.
