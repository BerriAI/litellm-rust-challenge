# Router specification

## Entrypoint

A submission is one Cargo crate with a release binary named `router`. The
binary must accept `router --config deployments.json --port <p>`, listen on
localhost, and remain a single process. Any Rust crate is allowed; external
processes and services are not.

## HTTP contract

Implement `POST /v1/messages`. Accept and forward Anthropic Messages API JSON,
including `model`, `messages`, `max_tokens`, and `stream`. Return compatible
JSON for non-streaming requests and `text/event-stream` for streaming requests.
Streaming must preserve every SSE event and ordering, including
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
failures for 10 seconds. Success resets the failure counter. A final 4xx is not
retryable.

## Performance and gate

The harness can sustain 5,000 concurrent in-flight streaming requests and
injects TTFT delay, inter-token delay, jitter, failures, and timeouts. Avoid
response buffering and unnecessary hot-path allocations. Peak RSS is measured
from `/proc/<pid>/status` (`VmHWM`).

Before performance scoring, the harness checks streaming fidelity, weighted
distribution within a chi-square-style tolerance, RPM enforcement, failover,
and cooldown behavior. Failing the gate means no score.
