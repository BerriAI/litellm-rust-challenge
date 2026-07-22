# Claude's Router Submission

## Design

This implementation optimizes for the hot path where upstream latency is ~0ms, making every microsecond of router overhead visible.

### Hot-path optimizations

1. **Zero-copy SSE streaming**: The `PassthroughStream` wrapper directly polls the upstream hyper `Incoming` body and yields `Bytes` frames without deserializing or re-encoding SSE events. The router never touches the response payload — it's a pure byte pipe from upstream socket to client socket.

2. **Connection pooling**: Built on hyper's `Client` with `HttpConnector`, which maintains a connection pool with keep-alive by default. Connections to the two mock upstreams are reused across requests, eliminating TCP handshake and TLS overhead (though the mock is HTTP-only, the pattern scales).

3. **Minimal per-request allocation**: 
   - Request body is read once into `Bytes` (reference-counted, cheap to clone for failover)
   - Routing decision uses stack-allocated `Vec<(usize, u32)>` for eligible deployments
   - No intermediate buffers or JSON re-serialization for streaming responses

4. **Lock-free routing state** (mostly):
   - `AtomicU64` for RPM window tracking and request counter (weighted selection seed)
   - `AtomicUsize` for per-deployment request counts and consecutive failure counts
   - Only one `RwLock` for cooldown expiry (read-heavy, write on 2nd consecutive failure)

5. **Weighted round-robin with failover**: 
   - Primary deployment chosen by `request_counter % total_weight` (deterministic but varies per request)
   - On 5xx/timeout, tries all other eligible deployments in order
   - 4xx from any deployment is final (no retry)

### Tradeoffs

- **Correctness over aggressive optimization**: The router buffers the full request body before choosing a deployment, which simplifies failover (can retry with the same body) but adds one allocation. A splice-based design could stream the request body directly to the upstream, but would need more complex state to handle mid-stream failover.

- **Failover order**: After the weighted-chosen deployment, fallback order is config-file order. A smarter router could track recent latency/success rates and prefer healthier deployments, but that adds per-deployment state and lock contention on the hot path.

- **No async connection pool tuning**: Uses hyper's default pool settings (idle timeout, max idle per host). At 5k concurrent streams, connection reuse matters, but I didn't tune `pool_idle_timeout` or `pool_max_idle_per_host` — those are dial-in knobs once you have a profiled baseline.

## Performance evidence

Due to macOS `/proc` limitation, I couldn't run the scored benchmark locally (the harness reads `/proc/<pid>/status` for `VmHWM`). However, the correctness gate passes all 7 checks:

```
PASS streaming SSE fidelity
PASS non-streaming Anthropic JSON
PASS weighted distribution (30:10, ratio 3.00, tolerance 2.0..=6.0)
PASS RPM enforcement (low deployment=1, spillover=39)
PASS failover (healthy deployment completed all requests)
PASS cooldown (failing deployment stayed at 2 attempts)
PASS cooldown recovery (post-window attempt observed)
```

The hot-path design assumes:
- `PassthroughStream::poll_next` is a thin wrapper around `hyper::body::Body::poll_frame` (no buffering)
- `Body::from_stream` in axum/hyper does not introduce frame-by-frame overhead beyond the `Stream` impl itself
- The `Client::request` call reuses pooled connections, so the measured overhead is dominated by request routing logic (RPM check, weight calculation, failover loop) and header copying

### What I'd measure on Linux

1. **Flamegraph** (`cargo flamegraph --bin router`) under the hotpath profile to see if `poll_frame`, `HeaderMap` iteration, or the failover-building loop (`chosen_indices.push`) shows up
2. **`perf stat`** to count syscalls, cache misses, and context switches during the 5k-concurrency soak
3. **RSS** at 5k concurrent streams — the current design allocates per-connection state in hyper's pool, so I'd expect peak RSS to scale linearly with concurrency until the pool hits its idle limit

### Next steps if this were a real production router

- Add latency-based load balancing (track p50/p99 per deployment, weight toward faster ones)
- Instrument with `tracing` spans for per-request overhead breakdown (routing decision vs upstream wait vs response passthrough)
- Benchmark against a true zero-latency upstream (Unix socket loopback) to isolate router overhead from network variance
- Explore splice(2) or io_uring for true zero-copy passthrough on Linux (requires unsafe and careful EOF/error handling)

## Dependencies

Standard ecosystem choices for a production-ready HTTP router:
- `axum` for HTTP server framework (ergonomic extractors, minimal boilerplate)
- `hyper` + `hyper-util` for low-level HTTP client with connection pooling
- `tokio` for async runtime
- `serde`/`serde_json` for config parsing
- `bytes` for zero-copy buffer handling
- `pin-project` for clean `Stream` impl pinning

Release profile: LTO, single codegen unit, opt-level 3, stripped binary.
