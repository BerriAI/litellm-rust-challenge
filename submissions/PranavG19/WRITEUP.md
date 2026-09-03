# Router write-up: PranavG19

A standalone, safe-Rust router for `POST /v1/messages` that holds **5,000
concurrent streams in one process at 38.6 MiB (~39,500 KiB)** while passing all
seven correctness checks. The transport is a hand-rolled HTTP/1 splice proxy, not
`hyper`, `reqwest`, or `axum`, because the challenge's headline constraint
(5,000 streams / 64 MiB / one binary) is a *memory* problem, and the frameworks
lose it on arithmetic before any code runs.

Upstreams may be `http://` or `https://` (real rustls, real Mozilla roots, real
hostname verification). §3a measures what TLS costs per connection and shows that
it is the same per-connection floor this design was built to avoid. That is why
TLS is opt-in per deployment and off the plaintext benchmark path by
construction.

## Measurement environment

Every number below was measured on one machine, and the whole point of this
write-up is that the numbers are honest, so here is exactly where they come
from:

- Host: Apple M5 Pro.
- VM: Colima ARM64 Linux VM, 8 vCPU, kernel 6.8.
- Toolchain / runtime: the pinned benchmark image
  `litellm-baseline:bd0579e-rust197` (Debian Bookworm, Rust 1.97). All builds,
  tests, `verify`, and `bench` run inside this container, because the score
  reads `VmHWM` from Linux `/proc/<pid>/status`, which does not exist on macOS.
- Canonical scored run: 5,000 timed requests at 32 concurrency, 500-request
  warmup, after a 1,000-stream soak (the harness default), plus the
  `--soak-concurrency 5000` stretch for the headline claim.

`SCORE = 0.7 × p99 + 0.3 × p50` of *added* TTFT overhead in microseconds
(router percentiles minus direct-upstream percentiles, negatives clamped to
zero), lower is better. See `harness/src/bench.rs:179`.

---

## 1. TL;DR

- What it is: a single `router` binary. Custom inbound HTTP/1 server with
  keep-alive; custom outbound HTTP/1 client with a per-deployment keep-alive
  pool; the response body is byte-spliced straight through, so SSE frames are
  never parsed or rebuilt. Routing, RPM, failover, and cooldown are ported
  verbatim from a `reqwest`-based reference I built first.
- Headline result: the `--soak-concurrency 5000` soak completes all 5,000
  streams at **38.6 MiB `VmHWM`** (39,528 KiB median of the 3-replicate sweep;
  ~39,500 KiB), ~60% of the 64 MiB cap, so ~40% headroom. Run-to-run spread
  across ~10 observations is 36.2–38.6 MiB (one 37,084 KiB low outlier;
  the other nine cluster at 39,524–39,564 KiB, modal ~38.6 MiB); no run changes
  the verdict. All 7/7 correctness checks pass. A `reqwest`/`hyper` build of
  the *same logic* needs ~184 MiB (188,760 KiB median) at 5,000 and is
  disqualified.
- Cost of the last hardening pass, measured: adding TLS support plus the
  inter-byte idle bounds moved the same soak from **~36.8 MiB to 38.6 MiB**
  (+1.8 MiB at the midpoint; the pre-TLS A/B rounds measured 37,232 / 37,736 /
  37,744 KiB, i.e. 36.4–36.9 MiB). ~0.4 MiB is the larger binary at startup;
  ~0.9 MiB is 176 extra bytes × 5,000 serving-task futures from the added
  timers; the balance is allocator slop. TLS itself contributes nothing to this
  run because no deployment is `https://`, so no rustls state is ever
  constructed (§3a).
- **The one key idea: own your buffers.** `hyper` 1.x reserves an 8 KiB read +
  8 KiB write buffer *per connection*. At 5,000 streams the barrier holds
  ~5,000 inbound + ~5,000 outbound connections, so framework read/write buffers
  alone are ~160 MiB, 2.5× over the cap before a single token is routed. The
  hand-rolled stack replaces all of that with **one reused 4 KiB relay buffer
  per stream**.

---

## 2. Architecture

~1,200 lines, `#![forbid(unsafe_code)]`. The transport internals are a thin
library (`lib.rs` re-exports `config`/`http1`/`proxy`/`tls`) so the binary and
the in-tree tests, including the framing fuzz harness in `tests/`, share one
implementation; `main.rs` is a thin entry point over it and this changes no
behaviour. `config.rs` (deployments, `base_url` parsing, precomputed weighted
routing tables), `http1.rs` (framing + `ChunkDecoder`), `proxy.rs` (pool,
dispatch/failover, health, relay), `tls.rs` (the rustls client config for
`https://` upstreams), `main.rs` (CLI + accept loop).

### Request lifecycle

`src/main.rs` binds localhost, and for each accepted socket spawns
`proxy::handle_client` (`main.rs::run`). A transient `accept()` error (fd
exhaustion under a burst) backs off 1 ms and keeps serving rather than killing
the listener (`main.rs::run`).

`proxy.rs::handle_client` allocates three buffers once per
connection and reuses them for every keep-alive request on that connection:
a request-head/body buffer, the 4 KiB relay buffer, and an outbound
request-assembly buffer. This is the crux of the memory story: steady-state
per-stream heap is essentially one relay buffer.

`proxy.rs::serve_one` then, per request:

1. Reads the request head, growing 512 B at a time up to `HEAD_CAP` = 8 KiB
   (`http1.rs::HEAD_CAP`); a head over budget gets a `431`. Reads are bounded,
   see §5a, so a dribbling client cannot hold the connection open indefinitely.
2. **Rejects any `Transfer-Encoding` request, or an unframeable `Content-Length`,
   with `400` and closes** (§5a). Both come before the body read on purpose: a
   body whose end cannot be located must never be framed. "Unframeable
   `Content-Length`" means more than one field with differing values, or a value
   that is not a valid non-negative integer (RFC 7230 §3.3.3).
3. Rejects a declared `Content-Length` over 16 MiB with `413`
   (`proxy.rs::MAX_BODY`) so a hostile length can't grow the buffer without bound.
4. **Gates method/path (`404`/`405`) before the body read.** The gate is
   hoisted above the body-read loop, so a wrong-path or wrong-method request gets
   its `404`/`405` + `Connection: close` immediately, without buffering a body it
   was only going to reject. A valid `POST /v1/messages` passes both gates as
   no-ops and reaches the identical body-read path, so the accepted-path bytes and
   connection state are unchanged; the order relative to the `400`/`413` rejects
   above is preserved, so every request keeps its exact prior status.
5. Reads the body by `Content-Length`.
6. **Parses the JSON body exactly once**, and only for `model` and `stream`
   (`proxy.rs::Meta`) via a two-field `serde` struct that *borrows* `model` out of
   the buffer. The body bytes are then forwarded verbatim; the router never
   re-serializes the request.
7. Resolves a route and dispatches; on return, drains the consumed bytes so any
   pipelined next request is preserved.

### HTTP/1 framing and the `ChunkDecoder` (`src/http1.rs`)

This is the part that earns the "hand-rolled" claim. The router parses only the
response head with `httparse`, decides how the body is framed
(`http1.rs::analyze_response`), and then splices body bytes straight to
the client while a state machine tracks exactly where the body ends:

- `Framing::Fixed { remaining }`: count down `Content-Length`. The response
  `Content-Length` is parsed with the **same strict rule as the request side**
  (`http1.rs::parse_content_length_field`, RFC 7230 §3.3.3: one non-negative
  integer, identical repeats allowed): a leading `+`, embedded spaces, or a
  conflicting duplicate value is treated as unframeable, and the response
  **degrades to `Framing::Close`** rather than trusting a length we cannot pin,
  a deliberately conservative choice for a malformed upstream head.
- `Framing::Close`: relay until EOF; the connection cannot be reused.
- `Framing::Chunked(ChunkDecoder)`: the interesting one.

`http1.rs::ChunkDecoder` is an 8-state machine (`Size → Data →
DataCr → DataLf → …TrailerStart/Body/Cr → Done`) that **forwards every byte
verbatim**, chunk-size lines, CRLFs, chunk-extensions, trailers, and data
alike, and only reports the offset at which the terminating `0\r\n…\r\n`
completes. `http1.rs::Framing::feed` never allocates and is correct
for *arbitrary* split points, including one byte at a time and a CRLF cut across
two `read`s. Getting this right is what makes both the inbound and outbound
connections safely reusable *and* preserves SSE bytes exactly, because we never
reconstruct a frame; we forward the wire.

`http1.rs::build_client_head` rewrites the response head: it forwards
the status line and all headers verbatim, including the body-framing
headers `Content-Length`/`Transfer-Encoding`, since the body passes through
unchanged, strips only the hop-by-hop `Connection`/`Keep-Alive`/
`Proxy-Connection`, injects one `Connection` header for our keep-alive decision,
and adds `Content-Type: text/event-stream` only if the upstream omitted a type
on a streaming request. The one framing header it will drop is a
`Content-Length` on a response that *also* carries `Transfer-Encoding: chunked`:
per RFC 7230 §3.3.3 the transfer-encoding wins, so the length is removed and the
chunked framing is forwarded alone. This fires only when both are present; a
head with just one is forwarded unchanged, so it never touches the scored
streaming (chunked, no length) or non-streaming (length, no chunking) paths.

TTFT is protected in `proxy.rs::relay_to_client`: the rewritten head
is coalesced with whatever body bytes already arrived with it into a **single
write+flush**, so the client's first segment often carries the head and the
whole small response at once; thereafter every upstream `read` is forwarded and
flushed immediately.

### Routing / RPM / cooldown / failover (`src/config.rs`, `src/proxy.rs`)

- **Routing tables are precomputed at startup** (`config.rs::Route`). Each
  distinct `model`/alias string (plus an "all deployments" route for requests
  that omit `model`) gets a candidate list and a **weight-expanded cursor
  table**. `config.rs::Route::next_start` does one relaxed
  `fetch_add` and indexes the table: deterministic weighting with zero
  per-request allocation. Deterministic beats random here: it hits the gate's
  3:1 ratio tighter than proportional shuffling.
- **RPM is increment-first and never refunded** (`reserve`,
  `proxy.rs::AppState::reserve`): reserve a slot before dispatch; a later failure does *not*
  give it back. A per-minute window with lazy reset; a cooling-down or
  exhausted deployment returns `false` and dispatch tries the next candidate.
- **Failover** (`proxy.rs::dispatch`) walks candidates from the
  weighted start. 5xx and connect/timeout errors record a failure and fail over
  (`proxy.rs::send_and_relay`); a **terminal 4xx is forwarded as-is with no retry and no
  health change** (`proxy.rs::send_and_relay`), because a client error must not burn the
  deployment's failure budget.
- **Cooldown** (`proxy.rs::record_failure` / `record_success`): two
  consecutive failures arm a 10 s cooldown with lazy expiry; any success resets
  the counter. Health lives behind a per-deployment `std::Mutex` whose critical
  section never `.await`s, so a std mutex is correct and cheap here.

### Connection pooling + bounded connect-retry (`proxy.rs::connect_send_head`)

Each deployment has its own idle-connection bucket behind its own mutex
(`proxy.rs::pool_get/pool_put`, cap 512) so the hot path never touches a global pool lock.
`connect_send_head` tries a pooled keep-alive connection first; a connection the
upstream silently closed is retried once on a fresh socket. This is safe, because the
request was never received (`try_reused`, `Reused::Stale`). A fresh connect has
a **bounded 64-attempt retry with backoff** (`CONNECT_ATTEMPTS`,
`proxy.rs::CONNECT_ATTEMPTS`). This is not defensive boilerplate: a 5,000-way cold-connect
burst overruns the upstream's `somaxconn` accept queue, which surfaces as
connect errors or an immediate reset *before any response byte*. The retry
distinguishes "reset before response" (safe to retry, `read_response_head`
returns `ResetBeforeResponse`) from a partial response (a real error that must
fail over), which eliminated ~660 spurious failovers observed under the 5k
burst.

---

## 3. The memory law, and why hand-rolled

The challenge cap is `VmHWM ≤ 65,536 KiB` during the scored run, and the
headline target is 5,000 concurrent streams. That target is decided by
arithmetic, not by cleverness.

**The hyper buffer law.** `hyper` 1.x sizes its per-connection I/O buffers with
a floor of `max_buf_size = 8192`: it holds an 8 KiB read buffer and an 8 KiB
write buffer for each live connection. A proxy needs a connection *in* (client →
router) and a connection *out* (router → upstream) per in-flight stream. At the
5,000-stream barrier the process is therefore holding roughly:

```
5,000 inbound  conns × (8 KiB read + 8 KiB write)  =  ~78 MiB
5,000 outbound conns × (8 KiB read + 8 KiB write)  =  ~78 MiB
                                            total   ≈ 160 MiB
```

That is ~160 MiB of *live framework buffers alone*, before routing state, TLS,
task frames, or allocator slop, 2.5× over the 64 MiB cap. This is not a tuning
problem; it is the data structure. A prior raw-`hyper` build measured
182,912 KiB at 5k, and this submission's `reqwest`/`axum` reference core
measured ~184 MiB (188,760 KiB), both disqualified. No amount of pooling or runtime
tuning moves a per-connection buffer floor.

**The replacement.** The hand-rolled stack holds one reused 4 KiB relay
buffer per stream (`proxy.rs::RELAY`) plus two small per-connection
scratch buffers that are also reused across keep-alive requests
(`proxy.rs::handle_client`). That relay buffer starts at 4 KiB and, in steady
state, stays there; the one exception is that it may transiently grow to the
`HEAD_CAP` = 8 KiB ceiling while parsing an oversized *response* head
(`proxy.rs::read_response_head`), which does not happen at the benchmark's head
sizes and so leaves the measured 5k peak unchanged. Kernel socket buffers do not count against `VmHWM`
(measured: they are outside the process's resident set here), so the userspace
relay buffer is the entire per-stream memory game.

**Measured memory scaling** at the 5,000-stream soak (`VmHWM`, cap 65,536 KiB):

| Design                        | Per-stream buffer | `VmHWM` @ 5,000 | Verdict         |
|-------------------------------|-------------------|-----------------|-----------------|
| `reqwest`/`hyper` core        | 8 KiB × 4 / stream| ~184 MiB        | **Disqualified**|
| Custom, `relay = 8192`        | 8 KiB             | ~49 MiB         | Qualifies       |
| **Custom, `relay = 4096` (shipped)** | **4 KiB**  | **38.6 MiB (39,528 KiB)** | **Qualifies** |
| Custom, `relay = 2048`        | 2 KiB             | ~24 MiB         | Qualifies       |

The `8192` / `2048` rows are the relay-size sweep as measured before the final
hardening pass (they were the input to choosing `4096`); the shipped row is the
current build. The hardening pass added a flat ~1.8 MiB to every row for the
reasons broken down in §1. It did not change the slope.

The shape is `base (~3 MiB idle) + relay × N_streams`. `relay = 4096` is the shipped
choice: it leaves ~26 MiB of headroom under the cap while keeping the relay
buffer large enough to swallow a typical SSE frame in one `read`. `relay = 2048`
is greener but tightens the read loop for no scored benefit; `8192` matches
hyper's floor and demonstrates the law directly.

---

## 3a. `https://` upstreams, and what TLS costs per connection

A router that cannot reach `https://api.anthropic.com` is not a router, so
`base_url` now accepts `https://` as well as `http://`: default port 443, the
hostname kept alongside the resolved address for SNI and certificate
verification, the `rustls` `ring` provider named explicitly, the Mozilla root
program via `webpki-roots`, one shared `ClientConfig` built once at startup.
Verification is real: no `danger_*` API appears anywhere in the crate and there
is no configuration switch that can disable it. Framing, chunk decoding and the
splice loop needed zero changes: they see decrypted bytes.

The interesting part is not that it works, it is what it costs.

**Method.** The same router binary (with a measurement-only patch adding the test
CA to the root store, so it can be pointed at a local mock) is run against a
Python SSE upstream that streams for ever and never terminates a stream,
plaintext on one port, TLS with the test leaf certificate on another, both on
`127.0.0.1` so name resolution cannot differ between the two. `N` client streams
are opened through the router, all held open concurrently, and the router's
`VmHWM` is read from `/proc/<pid>/status` while all `N` are live. Every run
confirms `ok=N`, i.e. all `N` streams really got a `200` and are streaming. No
Anthropic endpoint is ever contacted.

**Result** (`VmHWM` KiB, cap 65,536; idle 2,904 plaintext / 3,180 TLS):

| concurrent streams | `http://` | `https://` | TLS delta | TLS per stream |
|--------------------|-----------|------------|-----------|----------------|
| 100                | 3,940     | 5,752      | +1,812    | 18.1 KiB\*     |
| 500                | 6,828     | 12,320     | +5,492    | 11.0 KiB\*     |
| 1,000              | 10,432    | 20,420     | +9,988    | 10.0 KiB\*     |
| 2,000              | n/a       | 36,564     |           |                |
| 3,000              | n/a       | 52,836     |           |                |
| 4,000              | n/a       | **69,596** |           | **over cap**   |
| 5,000              | 39,332    | **85,936** | +46,604   | 9.3 KiB\*      |

\*includes the fixed startup delta; the honest figure is the **marginal slope**
over 1,000 → 5,000 streams:

```
http://   (39,332 − 10,432) / 4,000  =  7.2 KiB per concurrent stream
https://  (85,936 − 20,420) / 4,000  = 16.4 KiB per concurrent stream
                                TLS  =  9.2 KiB per concurrent stream, extra
```

**Two conclusions.**

1. **The plaintext measurement cross-validates the headline.** 7.2 KiB/stream
   predicts `2,904 + 5,000 × 7.2 ≈ 38,904 KiB ≈ 38.0 MiB` at 5,000; the harness
   soak measures a 38.6 MiB median (39,528 KiB). Two independent methods (this
   `/proc` probe and the challenge's own `bench`) agree within ~2%, so the 4 KiB
   relay buffer plus its task frame really is the entire per-stream cost.
2. **TLS reintroduces exactly the per-connection floor this design was built to
   avoid.** rustls holds per-connection deframer and outbound record buffers, and
   at 9.2 KiB/stream marginal that is *more* than the 4 KiB relay buffer the whole
   architecture exists to keep small. Measured, not projected: TLS crosses the
   65,536 KiB cap between 3,000 (52,836) and 4,000 (69,596) concurrent
   streams, a crossover at ≈3,780 by linear interpolation on the 16.4 KiB
   slope, and at 5,000 it needs 85,936 KiB, 1.31× the cap and 2.18× the
   plaintext build.

So TLS is per-deployment opt-in, and the scored path stays plaintext **by
construction**, not by a flag: the challenge mock upstreams are `http://`, so
`Config::needs_tls()` is false, so no `ClientConfig`, no root store and no rustls
session state is ever built (`proxy.rs::build_state`). A plaintext deployment set
pays nothing beyond the larger binary (idle `VmHWM` 2,480 → 2,904 KiB).

**One regression this found.** Awaiting the `tokio-rustls` handshake inline put
rustls' `ClientConnection` *inside* the `handle_client` task future, growing it
from 1,176 to 2,216 bytes, and 1,040 bytes × 5,000 tasks is ~5 MB of RSS on a
soak that never performs a handshake. Boxing the handshake future
(`proxy.rs::handshake`) brought the task back to 1,352 bytes. A `#[test]`
tripwire now asserts the task future stays ≤ 1,536 bytes
(`serving_task_future_stays_small`), because this is a memory bug that no
functional test can see.

---

## 4. Performance, and the noise floor

The scored metric is *added* TTFT overhead at 32 concurrency after a 1,000-stream
soak. Here is the honest picture across designs, all on the machine above.

**SCORE (µs, lower better), 1,000-stream soak, median of 5 runs:**

| Design                              | SCORE (µs) | `VmHWM` @ 1,000-soak |
|-------------------------------------|-----------:|----------------------|
| `reqwest`/`axum` reference core     |     ~62    | 42.0 MiB (43,000 KiB)|
| Challenge baseline (same machine)   |     ~95.6  | ~44 MiB              |
| **Shipped custom stack**            |    ~208    | **10.4 MiB (10,636 KiB)** |
| Published baseline bar (other, slower machine) | p50 1,361 / p99 4,955 | 58,328 KiB |

Unlike the memory numbers, these SCORE medians are not committed to this repo
as raw logs, because the metric sits at the ±500 µs measurement-noise floor on
this hardware and the submission's case rests on the memory evidence in §3,
not on these figures.

Two honest observations:

1. **On the scored latency metric at 1,000-soak, the shipped custom stack is not
   the fastest.** Its ~208 µs SCORE is higher than both the `reqwest` core
   (~62 µs) and the same-machine baseline (~95.6 µs). It wins on *memory*
   (~4× less at 1,000, 4.78× less at 5,000) and on *qualification* (it is the only
   design that survives 5,000). I am not going to dress up the latency number;
   see the tradeoff in §5 for why it ships anyway.
2. **All three same-machine designs sit far below the published baseline bar**
   (1,361 / 4,955 µs). That bar was measured on a different, slower machine, so
   the only honest comparison is same-machine; against that, the interesting
   result is that the metric is near its own floor.

### Why the router is not micro-optimized further: the metric is at the noise floor

Before hand-optimizing anything, I ran an **optimization tournament**: five
independent lenses, each measured against the scored metric, to find out
whether *any* CPU-side change produces a beyond-noise SCORE improvement:

| Lens                              | Measured effect                                                        | Decision |
|-----------------------------------|------------------------------------------------------------------------|----------|
| Allocation elimination            | ~0.26 µs/req predicted; allocations are transient and freed same-request; RSS is buffers, not our allocs | Discard |
| Raw `hyper` vs `reqwest` outbound | < 12 µs and **sign-indeterminate** (reqwest won one 25k-sample run, hyper won a 36k-sample run) | Discard |
| Atomic vs mutex routing state     | ~0 µs uncontended; contended bound 0.04–0.08 µs (500–1000× below threshold) | Discard |
| Tokio runtime tuning              | No reproducible win; same binary swung 0→990 µs between sessions; `SO_REUSEPORT` cost +4 MiB RSS for a coin-flip | Discard |
| Build flags (LTO / panic=abort)   | Fat-LTO + `panic=abort` was slightly *worse*, within noise            | Discard |

The build-flags lens also measured the thing that explains all of the above: in
an isolated routing microbench, the per-request CPU work is **~98–100 ns**
and is dominated by `serde_json` parsing the 90-byte payload, but that is
the microbench in isolation, not the running proxy. In the running process the
same parse is only **~0.8% of on-CPU time** (measured directly, see the CPU
flamegraph and Callgrind report in `evidence/profiling/`; the process is ~85%
Tokio runtime + kernel). So a hand-rolled byte-scan for `model` and `stream`
would shave ~100 ns off the microbench and ~0.8% off the real process, and
~100 ns is invisible next to a **pass-to-pass measurement swing of ±500 µs** at
`ttft = 0` on this hardware. In several runs the measured router p50 overhead
clamped to **0.00 µs** (router first byte ≤ direct-upstream first byte).

So the router is deliberately left un-micro-optimized: it is already at the
measurement-noise floor, and further CPU tuning would be measuring noise, not
reducing latency. Reporting a "win" from any of these lenses would be reporting
noise. That is the rigor point: the tournament's job was to tell me when to
*stop*, and it did.

### On the flamegraph, and the real profiles

The README asks for "a flamegraph, `perf` output, or equivalent." The pinned
scoring image cannot produce one: `perf` is not installed in
`litellm-baseline:bd0579e-rust197`, `linux-perf` is not available from the
image's offline/minimal apt mirror, `cargo-flamegraph` is absent, and the image
sets `kernel.perf_event_paranoid = 4`, which disables `perf_event_open` CPU
sampling even if the tooling were present. Rather than fake one from an
unrelated build, I profiled the same optimized `router` in a permissive
local Linux VM (Colima, Ubuntu 24.04, kernel 6.8, aarch64) under the harness
`bench` hot-path load against mock upstreams only. The build only *adds* symbols
and frame pointers (`RUSTFLAGS="-C strip=none -C debuginfo=2
-C force-frame-pointers=yes"`); the shipped `[profile.release]` is unchanged, so
this is the same optimized code path with the symbols kept. The artifacts, a
CPU flamegraph, an allocation flamegraph, the DHAT profile, and the Callgrind
report, plus a README documenting exactly how each was generated and how to view
it, are in **`evidence/profiling/`**.

They confirm the tournament's conclusion with direct measurement, on a 40k-
request run that scored **0.00 µs added overhead** at both p50 and p99:

- **The CPU flamegraph proves there is nothing worth CPU-optimizing.** On-CPU
  time is ~37% `epoll`/syscall + ~30% Tokio runtime/poll + ~18% futex/park
  (**~85% runtime + kernel**), ~5.6% allocator, and all router logic under
  10%: proxy/relay 4.6%, `http1` parse/frame 1.6%, and **`serde_json` only
  0.8%** (the Callgrind instruction count agrees). The parse the isolated
  microbench called the hot path is 0.8% of the real process; a hand-rolled
  `model`/`stream` scan would optimize 0.8% of a path already measuring 0.00 µs.
- **DHAT is the substantive evidence, because the story is memory.** Peak live
  heap is **178,182 bytes across 266 blocks** (~174 KiB), over two orders of
  magnitude (~227×) under the ~38.6 MiB `VmHWM`, which is the direct proof that
  the resident set is **reused buffers, not live allocations**. Per request the
  allocations are exactly one 4096 B relay buffer + a ~1536 B task frame + a
  512 B inbound buffer + a 256 B request buffer + one ~350 B `build_client_head`
  Vec, all freed in the same request, and the borrowed `serde` parse
  allocates zero heap. That corroborates the buffer-law thesis of §3 from the
  allocator up: the per-stream cost is the relay buffer, nothing more.

So the "equivalent" evidence the earlier drafts leaned on, the buffer-law
arithmetic in §3 cross-checked against measured `VmHWM`, and the tournament
table above, is now backed by the profiles themselves. Both answer the question
a flamegraph is meant to ("where does the time and memory go, and what's worth
optimizing?"): the CPU answer is "the runtime and the kernel, and almost nothing
of ours," and the memory answer is "reused buffers, freed every request."

---

## 5. The engineering tradeoff

There are two working designs in this repo lineage:

- A **`reqwest`/`axum` reference core** (lower SCORE, ~62 µs; 42.0 MiB at 1,000;
  **~184 MiB and disqualified at 5,000**), kept on a branch for a one-command
  flip.
- The **shipped custom HTTP/1 stack** (~208 µs SCORE; 10.4 MiB at 1,000;
  **38.6 MiB and qualifying at 5,000**).

The trade is explicit: **the custom stack pays ~146 µs of higher 1,000-soak
SCORE** (208 vs 62), a gap that itself sits *within* the ±500 µs pass-to-pass
noise band, so it is not even cleanly resolvable as a real regression, **in
exchange for ~4–4.8× less memory and, decisively, 5,000-stream qualification.**

I ship the custom stack for three reasons:

1. **The challenge headline is "5,000 streams / 64 MiB / one binary."** Only the
   custom stack achieves it. The `reqwest` core is disqualified at 5,000 by the
   buffer law, no matter how fast its first byte is.
2. **Robustness to how the run is scored.** The default scored soak is 1,000
   streams, but the README repeatedly frames 5,000 as *the* target and the
   harness supports `--soak-concurrency 5000`. The custom stack qualifies under
   *either* choice; the `reqwest` core only under the lenient one. Given a metric
   that is otherwise at the noise floor, memory headroom is the durable signal.
3. **It demonstrates the actual systems work**: HTTP/1 framing, chunked-body
   end detection across arbitrary read boundaries, keep-alive reuse, and
   connect-storm handling, which is the point of a recruiting challenge that
   values "the fast path" and "clear engineering tradeoffs."

If BerriAI only ever scores the 1,000-soak and weights latency above memory, the
`reqwest` core is the better pick and is one branch away. I'd rather ship the
design that can't be disqualified.

---

## 5a. Two ways the memory claim could have been a lie

"5,000 streams at 38.6 MiB" silently assumes every stream makes progress and that
every request can be framed. Two holes closed:

**Slowloris / stalled streams.** The upstream timeout deliberately does not bound
the streaming body, because real SSE has multi-second gaps between tokens. But
that left a stalled upstream, or a client that stops reading, pinning a task, a
4 KiB relay buffer and two sockets *for ever*. There are now two named bounds:

- `IDLE_TIMEOUT` (120 s) bounds **inter-byte silence** on both sockets of a
  running stream, and doubles as the keep-alive idle timeout between requests. It
  never bounds total duration: a twenty-minute SSE response is untouched as long
  as it keeps producing. 120 s is generous on purpose. Anthropic's streaming API
  emits `ping` events far inside it.
- `REQUEST_TIMEOUT` (30 s) is a **total** bound on receiving one inbound request
  once its first byte arrives. An inter-byte bound alone does not stop slowloris:
  a client dribbling one byte every 119 s never trips `IDLE_TIMEOUT` and can hold
  a connection for days. A request here is a small JSON document that real clients
  send in one segment, so a total bound costs nothing. The asymmetry is the point:
  the response relay has no total bound at all.

Tested three ways: `stalled_upstream_stream_is_reaped` (head + one frame, then
permanent silence → reaped shortly after the bound, and the bytes that *did*
arrive were forwarded first), `slow_but_progressing_stream_is_not_truncated`
(writes 120 ms apart totalling past a 400 ms bound → body arrives byte-complete,
proving silence and not duration is bounded), and
`dribbled_request_head_is_reaped_with_408` (a header dribbled one byte per 50 ms
→ `408` shortly after `REQUEST_TIMEOUT`, long before `HEAD_CAP`).

**Inbound request framing is now an explicit reject, not silence, for
`Transfer-Encoding` *and* for an unframeable `Content-Length`.** Previously a
chunked *request* was framed as a 0-length body, which left its body bytes in the
inbound buffer to be parsed as the *next* request on a keep-alive connection, a
request-smuggling vector. Any `Transfer-Encoding` header (including the classic
`Content-Length` + `Transfer-Encoding` pair) now gets `400` and the connection is
closed, because a body whose end we cannot locate must never be framed. Rejecting
rather than implementing chunked request bodies is the honest call: real
Anthropic clients always send `Content-Length`.
`chunked_request_body_is_rejected_and_not_smuggled` sends a chunked body that is
itself a complete second request and asserts exactly one response comes back, it
is a `400`, and the connection closes.

The same desync had a second door: `Content-Length` itself. The header used to be
parsed last-wins across repeats, and an unparsable value collapsed to `0`, so
`Content-Length: 111` + `Content-Length: 0` (or `-1`, `5abc`, `0x1b`, `'2 7'`,
`1e3`, an empty value, …) framed a 0-length body and left the *declared* bytes in
the buffer as a smuggled next request. Following RFC 7230 §3.3.3, the parser now
treats a `Content-Length` as usable only when every field agrees on the *same*
valid non-negative integer. Repeated **identical** values are accepted (the RFC
explicitly permits `Content-Length: 5, 5`, whether sent as one comma list or two
identical headers); **differing** values (`5, 6`, or `111` then `0`) and any
non-integer value are rejected with the same `400`-and-close shape as
`Transfer-Encoding`, and are never forwarded upstream. The well-formed
single-`Content-Length` hot path is unchanged: one header, one integer, straight
through. `duplicate_content_length_is_rejected_and_not_smuggled`,
`invalid_content_length_values_are_rejected` (every crafted value above) and
`identical_comma_content_length_is_accepted_and_forwarded` drive this end-to-end
over real sockets, each asserting exactly one `400`, `Connection: close`, and
zero upstream connections (a counting mock upstream proves nothing was
smuggled through).

---

## 6. Correctness and validation

**The gate: 7/7, green across 5 independent runs** (`harness/src/verify.rs`):

| Check | Result |
|-------|--------|
| Streaming SSE fidelity (all required Anthropic event types) | PASS |
| Non-streaming Anthropic JSON | PASS |
| Weighted distribution (weights 3:1 → 30:10, ratio **3.00**) | PASS |
| RPM enforcement + spillover (low = **2**, spillover = **38**) | PASS |
| Failover from an always-failing deployment (**6/6** to healthy) | PASS |
| Cooldown suppression (failing deployment **held at 2** attempts) | PASS |
| Cooldown recovery (post-window attempt observed) | PASS |

**Unit and end-to-end tests: 47.** The framing state machine is still the focus:
byte-at-a-time and every-window "torture" tests that drive a chunked body through
`ChunkDecoder` one byte per `feed` and at every 1–5 byte window, plus "stops at
terminator leaving leftover" (a pipelined next response must not be consumed), see
`src/http1.rs`. That same state machine is exercised far harder by an **in-tree
fuzz harness**, `tests/fuzz_framing.rs` (an ordinary `cargo test` target): it
generates randomized chunked bodies from a **fixed seed** (reproducible builds,
never system time), feeds them through the public framing entry point split at
random 1–7 byte windows *and* at every byte offset for fixed pathological inputs,
re-decodes the forwarded bytes with an **independent** reference decoder, and
asserts (a) the forwarded bytes are byte-identical to the input, (b) end-of-body
is reported at exactly the terminator offset, and (c) trailing/pipelined bytes are
never consumed. The default run is a few thousand cases (sub-second); the heavy
sweep is opt-in: `FUZZ_FRAMING_CASES=350000 cargo test --release --test
fuzz_framing`. On top of that, `src/proxy_tests.rs` drives the **whole serve path
over real sockets**: a real router accept loop, a real scripted upstream, and for
`https://` a real `rustls` TLS listener.

| end-to-end test | what it proves |
|-----------------|----------------|
| `streaming_sse_relayed_byte_exact_including_unknown_event` | a plaintext streaming request returns the upstream's SSE bytes **byte-identical**, including a deliberately unknown/future event type, and the first byte arrives at least one inter-frame gap **before** the stream completes (no whole-body buffering) |
| `duplicate_content_length_is_rejected_and_not_smuggled` | two differing `Content-Length` fields → one `400`, `Connection: close`, **zero** upstream requests; the smuggled second request is never served |
| `invalid_content_length_values_are_rejected` | every crafted value (`-1`, `5abc`, `0x1b`, `'2 7'`, `1e3`, empty, `5, 6`) → one `400`, close, zero upstream |
| `identical_comma_content_length_is_accepted_and_forwarded` | `Content-Length: N, N` is accepted, framed, and forwarded exactly once |
| `https_upstream_relays_sse_byte_exact` | a streaming request through the router over TLS returns the upstream's SSE bytes **byte-identical** |
| `https_upstream_rejects_an_untrusted_certificate` | the same mock with the **production** Mozilla roots fails the handshake → `502`; there is no bypass |
| `tls_upstream_connection_is_pooled_across_requests` | two keep-alive requests cause exactly **one** TCP accept upstream: TLS sessions are pooled, not re-handshaked |
| `http_upstream_is_unaffected_by_tls_support` | plaintext is byte-identical *and* `state.tls` is `None` (no rustls state built) |
| `stalled_upstream_stream_is_reaped` | a permanently silent upstream is reaped |
| `slow_but_progressing_stream_is_not_truncated` | silence, not duration, is what is bounded |
| `dribbled_request_head_is_reaped_with_408` | slowloris gets `408`, not a free connection |
| `silent_client_connection_is_closed_without_a_response` | an idle socket is closed with no response body |
| `chunked_request_body_is_rejected_and_not_smuggled` | one `400`, connection closed, smuggled request never served |
| `serving_task_future_stays_small` | the per-connection task future stays ≤ 1,536 bytes (§3a) |

The TLS tests trust a throwaway CA the same way production trusts Mozilla's, by
handing `tls::connector` a `RootCertStore`, so they exercise the shipped
verifier rather than bypassing it. See `src/testdata/README.md`.

**Independent adversarial review** (fresh context, did not build the code):

- **350k+ fuzz cases**: chunked and fixed-length bodies, split at *every* byte
  offset, found no stream-corrupting bug.
- **Keep-alive reuse proven byte-exact**: the same upstream connection served
  two sequential requests with identical bytes; pooling is gated on
  `leftover == 0` and clean framing (`proxy.rs::relay_to_client`), so a connection with
  trailing bytes is never reused.
- Content-Length / close-framing / connect-retry / terminal-4xx paths all
  verified safe: **4xx never increments the failure counter**, no double RPM
  reservation, no double cooldown.
- **No request-path panics; no `std::Mutex` held across `.await`.**
- `clippy -D warnings` clean, `cargo fmt --check` clean.

---

## 7. The custom lint suite (`lints/`)

Alongside `clippy`/`rustfmt`, the submission ships **9 `ast-grep` structural
rules** that encode *this router's* contract: invariants a general-purpose
linter cannot express. Examples: `no-sse-reconstruction` (no hand-built
`data:`/`event:` framing or `.split("\n\n")`), `no-double-json-parse` (parse the
body once), `no-rpm-refund-on-failure` (`used -= …` is banned),
`require-terminal-4xx-no-retry`, `no-blocking-in-async` (no std mutex guard held
across `.await`), and `no-body-buffering-before-first-byte`.

`lints/run.sh` enforces three gates: **registry drift** (`rules/` must match
`registry.txt`), **core scan** (the whole suite must produce **0 findings** on
`src/`; a rule that fails to parse is caught as a failure, not silently skipped),
and a **fixture self-test**: each rule must fire on a production-shaped
`violation.rs` and stay silent on `accepted.rs`, so a detector that rots into a
no-op after a refactor fails the build. The core trips no rule; all 9 detectors
are live. This is a detect-only suite (no autofix), because none of these
invariants has a single safe deterministic rewrite.

---

## 8. Honest limitations

- **Chunked *request* bodies are not supported, and are now rejected, loudly.**
  The inbound path frames the request body by `Content-Length` only; any
  `Transfer-Encoding` header gets a `400` and the connection is closed (§5a).
  Anthropic clients and the harness always send a length. Response chunking is
  fully handled; that is the SSE path.
- **TLS does not scale to 5,000 streams in 64 MiB, and this is measured, not
  assumed.** `https://` upstreams cost ~9.2 KiB per concurrent stream on top of
  plaintext and cross the cap at ≈3,780 concurrent streams (§3a). If a deployment
  needs both TLS *and* five-figure concurrency in one process, the answer is not a
  tuning flag; it is a different transport story (kernel TLS, or a TLS-terminating
  sidecar), and that is out of scope here.
- **`REQUEST_TIMEOUT` narrows the theoretical maximum upload.** The 30 s total
  bound on receiving a request means a body approaching the 16 MiB `MAX_BODY` cap
  needs better than ~550 KB/s to land. `MAX_BODY` is an abuse ceiling, not an
  expected size, a `/v1/messages` body is kilobytes, but the interaction is real
  and is the price of closing slowloris with a total bound rather than an
  inter-byte one.
- **Portless `http://` URLs now default to port 80 instead of failing at startup.**
  Previously `http://example.com` was a startup error because `to_socket_addrs`
  needs a port; it now resolves `example.com:80`. Every `base_url` that worked
  before resolves to a byte-identical address, `Host` and path (asserted by
  `http_base_url_is_parsed_as_before`), but a typo'd portless URL that used to fail
  loudly will now quietly try port 80.
- **Upstream addresses are resolved once, at startup**, for `https://` exactly as
  for `http://`. A long-lived process will not follow upstream DNS changes; the
  SNI name and `Host` header do come from the configured hostname, so only the
  address is pinned. Re-resolution on connect failure would be the next step.
- **No client-side TLS termination.** The router listens plaintext on localhost,
  as the challenge specifies. `https://` applies to the *upstream* leg only.
- **Untrusted-upstream response smuggling is only partially defended.** The
  router trusts the upstream's framing headers and splices the body accordingly.
  The two classic desync vectors on the *response* head are now closed: a
  `Content-Length` sent alongside `Transfer-Encoding: chunked` is dropped so the
  chunked framing wins (RFC 7230 §3.3.3, `build_client_head`, §2), and a
  conflicting or malformed response `Content-Length` degrades to `Close` framing
  rather than being trusted (`analyze_response`, §2). Beyond those two, a
  genuinely malicious upstream is not fully defended against. The challenge
  mocks are honest, and hardening a trusted-deployment load balancer against its
  own upstreams is a deliberate scope call.
- **Interim `1xx` responses are treated as bodyless, deliberately, and
  documented rather than fixed.** `analyze_response` treats any status `< 200`
  as a response with no body. This is unreachable on the scored path: the router
  never sends `Expect: 100-continue`, and the mock upstreams never emit an
  unsolicited `1xx`, so no interim response is ever produced. Handling `1xx`
  fully (relay the interim head, then keep reading for the real final response)
  would add branches to the framing layer's hot path, a layer whose current
  form was verified sound by adversarial review and the 350k-case fuzzer, for a
  case the scored workload cannot reach. The honest call is to disclose it here
  rather than grow the hot path for an unreachable branch; a production gateway
  facing arbitrary upstreams would implement full `1xx` pass-through.
- **The soak needs `ulimit -n 65536`.** One inbound + one outbound socket per
  live stream means 5,000 streams need >10,000 fds; at the default 1024 even the
  1,000-stream soak starves and returns 502s, and the *baseline* fails the same
  way. This is an fd-limit environment requirement, not a code bug; the
  harness/run recipe raises it.
- **The score metric is at the measurement-noise floor** on this hardware
  (±500 µs pass-to-pass, p50 overhead often clamps to 0.00). Treat any
  sub-noise SCORE difference between fast designs as unresolved; the memory
  numbers are the reliable signal.
- **Heads-up for CI: the pinned scoring image ships no `clippy`, `rustfmt`, or
  `ast-grep`.** A verifier had to `rustup component add clippy rustfmt` to run
  the lint gate, and `ast-grep` (the custom structural-lint suite in `lints/`)
  is not in the image either, so `lints/run.sh` SKIPS with a notice and exits
  `0` when it is absent (§9 has the one-line install). If BerriAI's scoring
  image is the same minimal profile, a CI lint step would fail for every
  entrant unless the components are installed first. Worth surfacing before the
  event.

---

## 9. How to run and reproduce

All commands run inside the pinned container (see "Measurement environment").
Paths are relative to the challenge repo root; the submission is a separate
crate, so build it with `--manifest-path`.

**One command validates everything**: build, tests, clippy `-D warnings`, fmt
`--check`, the 7-check `verify`, the lint suite, and the soak at both 1,000 and
5,000 streams, printing each step's raw exit code and a `PASS`/`FAIL` summary
(this is *not* `reproduce.sh`, which instead compares against the reqwest/hyper
reference to reproduce the memory headline):

```bash
sh submissions/PranavG19/run.sh
```

The individual steps below are what `run.sh` runs, for when you want just one.

**Build the router (offline against the baked cargo registry):**

```bash
cargo build --release --offline \
  --manifest-path submissions/PranavG19/Cargo.toml
# → submissions/PranavG19/target/release/router
```

**Tests (47: unit + end-to-end + fuzz):**

```bash
cargo test --release --manifest-path submissions/PranavG19/Cargo.toml
# heavy framing fuzz sweep (opt-in; default run is a few thousand cases):
FUZZ_FRAMING_CASES=350000 \
  cargo test --release --manifest-path submissions/PranavG19/Cargo.toml \
  --test fuzz_framing
```

**Correctness gate (7 checks):**

```bash
./target/release/verify \
  --router-bin submissions/PranavG19/target/release/router \
  --mock-bin   target/release/mock-upstream \
  --profile    harness/profiles/default.json
```

**Scored bench (1,000-soak default), raise fds first:**

```bash
ulimit -n 65536
./target/release/mock-upstream --port 9101 --profile harness/profiles/hotpath.json --name primary &
./target/release/mock-upstream --port 9102 --profile harness/profiles/hotpath.json --name secondary &
./submissions/PranavG19/target/release/router --config baseline/deployments.json --port 8080 &
ROUTER_PID=$!
./target/release/bench \
  --router http://127.0.0.1:8080 \
  --upstream http://127.0.0.1:9101 \
  --soak-upstreams http://127.0.0.1:9101,http://127.0.0.1:9102 \
  --router-pid "$ROUTER_PID"
```

**The 5,000-stream headline claim:** append `--soak-concurrency 5000` to
`bench`. Expect all streams to complete with `VmHWM` ≈ 38.6 MiB (~39,500 KiB;
observed 36.2–38.6 MiB across ~10 runs).

**An `https://` deployment** needs nothing but the scheme: port defaults to 443,
the hostname is used for SNI and certificate verification, and the shared rustls
client config is built at startup only because this set contains one:

```json
[{ "name": "anthropic", "base_url": "https://api.anthropic.com",
   "model": "claude-sonnet-4-5", "weight": 1, "rpm": 1000,
   "api_key": "sk-ant-..." }]
```

Reproduce the TLS/plaintext memory sweep in §3a with a local mock (never the
real API): `src/testdata/README.md` has the openssl commands for the test PKI, and
§3a states the exact method.

**Lint suite** (scans `src/`, never modifies it). `ast-grep` is an optional
developer tool and is **not** in the pinned image, so the script SKIPS with a
notice and exits `0` when it is absent, and runs the full three-gate suite
(failing loudly on any finding) when it is present. To run the gates, install the
pinned binary first:

```bash
VER=0.45.2; ARCH=aarch64-unknown-linux-gnu   # or x86_64-unknown-linux-gnu
curl -fsSL "https://github.com/ast-grep/ast-grep/releases/download/${VER}/app-${ARCH}.zip" \
  -o /tmp/ast-grep.zip \
  && unzip -o /tmp/ast-grep.zip ast-grep -d /usr/local/bin \
  && chmod +x /usr/local/bin/ast-grep
sh submissions/PranavG19/lints/run.sh
```

---

## 10. Where the artifacts are

Everything a reviewer needs is under `submissions/PranavG19/`:

- **`run.sh`**: one command that validates the whole submission (build, tests,
  clippy `-D warnings`, fmt `--check`, the 7-check `verify`, the lint suite, and
  the soak at both 1,000 and 5,000 streams).
- **`reproduce.sh`**: regenerates the memory headline by running the shipped
  router and the `reqwest`/`hyper` reference core through the same soak and
  printing the side-by-side `VmHWM` comparison (`--scaling` prints the full
  100 → 5,000 table).
- **`evidence/memory-scaling/`**: the raw evidence behind every memory number
  here: per-cell `bench` stdout (`run{1,2,3}/…`), the median table, the
  `reproduce.sh` transcripts, and the caveats. This directory is the single
  source of truth for the 38.6 MiB / 184 MiB / 4.78× figures.
- **`evidence/profiling/`**: the real CPU + allocation profiles behind §4:
  a CPU flamegraph, an allocation flamegraph, the raw DHAT profile and its
  summary, the Callgrind report, and the collapsed `.folded` stacks and raw
  `perf.data`, with a README documenting how each was generated (Colima VM,
  Ubuntu 24.04, kernel 6.8, aarch64; symbols/frame-pointers added via RUSTFLAGS
  with the shipped release profile unchanged; harness `bench` + mock upstreams)
  and how to view each (SVGs in a browser, `.dhat` via `dh_view.html`, the raw
  `.callgrind` via KCachegrind).
- **`INTERVIEW.md`**: the design walkthrough / Q&A companion to this write-up.
- **`demo/`**: a runnable demonstration of the router in action.

---

### Closing note

The most useful thing this submission learned is *when to stop*. The tournament
proved the CPU hot path is a noise-floor problem on this hardware, so the
engineering effort went where it actually moves a number that can't be argued
with: memory. Own your buffers, and 5,000 streams fit in 38.6 MiB. Everything else
is within ±500 µs of zero.
