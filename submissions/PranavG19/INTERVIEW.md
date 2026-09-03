# INTERVIEW.md: the five questions, answered

The five hardest questions a BerriAI reviewer should ask about this submission,
with honest answers grounded in the measured facts (see `WRITEUP.md` for the
data behind each). Written to be *said out loud*, not read off a slide.

---

## 1. "Your soak latency (~208 µs, single runs up to ~500 µs) is *worse* than your reqwest core (~62 µs) and the baseline (~95.6 µs). Why ship the slower design?"

Short version: **the score is noise, the memory is signal, and I optimized the
one that survives.**

Three things. First, that latency gap is measurement noise on this hardware,
not a real regression. The scored metric is *added* TTFT: router percentiles
minus direct-upstream percentiles. On an M5 with a zero-delay mock the
pass-to-pass swing is about ±500 µs. In several runs my p50 overhead clamped to
**0.00 µs**: the router's first byte arrived no later than talking to the
upstream directly. A "146 µs gap" that lives entirely inside a ±500 µs band
isn't a gap I can even prove exists.

Second, I didn't just assert that. I ran a five-lens optimization tournament
(allocation elimination, hyper-vs-reqwest outbound, atomics-vs-mutex, runtime
tuning, build flags). Every single lens landed below the noise floor. The build
flags lens told me why: in an isolated routing microbench the per-request
CPU path is **~100 ns** and is dominated by `serde_json` parsing a 90-byte
payload. But in the *running* process that parse is only **~0.8% of on-CPU
time** (the real CPU flamegraph and Callgrind report are now in
`evidence/profiling/`; the process is ~85% Tokio runtime + kernel). Either way
there's no latency win to ship, only noise to report, and I won't report noise
as a win.

Third, and this is why it ships, **memory is the durable, reproducible
signal.** At 5,000 streams the custom stack peaks at ~39 MiB; the reqwest/hyper
reference needs ~188 MiB and is disqualified. That's not ±500 µs of jitter,
it's a 5× gap that reproduces every run. The challenge headline is
"5,000 streams / 64 MiB / one binary," and the custom stack is the *only* design
that qualifies. I'd rather ship the design that can't be disqualified than win a
median I can't measure.

---

## 2. "Is the 4 KiB single-relay-buffer trick production-real, or a benchmark trick?"

It's the real thing, and it's the opposite of a trick: a trick would be tuning
to the harness; this is *owning your buffers instead of renting them from a
framework.*

`hyper` 1.x reserves an 8 KiB read + 8 KiB write buffer per connection, and
a proxy holds a connection in *and* a connection out per stream. At 5,000
streams that's ~160 MiB of framework buffers before a single token moves, 2.5×
over the cap. That's arithmetic, not tuning; no pool size or runtime flag moves a
per-connection floor. The hand-rolled stack replaces all of it with **one reused
4 KiB relay buffer per stream**, allocated once per connection and reused across
every keep-alive request. (One honest caveat: that same buffer parses the
response head, so it can transiently reach the 8 KiB `HEAD_CAP` ceiling on an
oversized head; at the benchmark's head sizes it never grows, so the measured
peak is unaffected.)

Is 4 KiB production-real? Yes. It's an SSE relay buffer, and a typical Anthropic
SSE frame fits in one `read`. I measured the whole sweep: 8 KiB → ~49 MiB,
4 KiB → ~39 MiB, 2 KiB → ~24 MiB, all qualifying. 4 KiB is the deliberate
middle, ~26 MiB of headroom while still swallowing a frame per read. And I
cross-validated it two independent ways: a `/proc` probe measured 7.2 KiB per
concurrent stream, which predicts 38.9 MiB at 5,000; the harness measured
38.7–39.5 MiB. Two methods agreeing within ~2% is not a benchmark artifact.

What changes under real traffic? Larger frames span two reads instead of one.
Correctness is unaffected (the splice loop handles arbitrary boundaries; that's
what the fuzzer proves), you just do one more syscall. The buffer size is a
latency/memory knob, not a correctness one.

---

## 3. "What breaks at 50k streams, under real HTTPS, or under backpressure?"

I can answer this with measured numbers, not hand-waving, because I measured the
wall.

**HTTPS is the first wall, and I measured exactly where.** TLS reintroduces the
per-connection floor this design exists to avoid: rustls holds per-connection
deframer and record buffers at **+9.2 KiB per stream** marginal, *more* than
the 4 KiB relay buffer itself. Measured, the TLS build crosses the 64 MiB cap
between 3,000 and 4,000 concurrent streams, **crossover ≈3,780**, and needs
~86 MiB at 5,000. So `https://` is per-deployment opt-in and the scored path
stays plaintext *by construction*: no `https://` deployment means no
`ClientConfig`, no root store, no rustls state is ever built.

**50k streams** is a different transport story regardless of TLS. Even plaintext
at 7.2 KiB/stream, 50k is ~360 MiB and 100k file descriptors. That's
kernel-TLS or a TLS-terminating-sidecar territory, not a single-process splice
loop. I'm not going to pretend one binary scales there; the honest answer is
it's out of scope and I know why.

**Backpressure** is handled by the shape of the loop, not a queue: it's a
synchronous splice, so a slow client naturally stalls the upstream `read`
through TCP flow control, with no unbounded buffering. The risk that creates is a
*stalled* stream pinning a task and two sockets forever, and I closed that with
two named bounds: a 120 s inter-byte idle timeout on both sockets, and a 30 s
total bound on receiving a request (that one specifically kills slowloris, since
an inter-byte bound alone lets a client dribble one byte every 119 s for days).
Both are tested.

---

## 4. "How would you productionize this for LiteLLM?"

TLS is already in: real rustls, real Mozilla roots, real hostname verification,
no `danger_*` bypass anywhere in the crate. So the sequence from here, each item
weighed against the memory budget because that's the whole thesis:

1. **Streaming request bodies.** Today the inbound path frames by
   `Content-Length` only and *rejects* `Transfer-Encoding` with a 400, a
   deliberate anti-smuggling call, since real Anthropic clients always send a
   length. Production probably wants chunked request bodies too; that's the same
   state machine I already wrote for responses, pointed the other way.
2. **Header-passthrough policy.** Right now I forward headers verbatim minus
   hop-by-hop. A real gateway wants an explicit allowlist/denylist and
   auth-injection policy per deployment.
3. **Observability.** The one thing genuinely missing: per-deployment metrics
   (RPM utilization, failover counts, cooldown state, TTFT histograms). It has
   to be cardinality-bounded so metrics don't eat the memory budget I fought for.
4. **Config hot-reload.** Deployments, weights, and RPM are precomputed at
   startup into immutable routing tables. Hot-reload means swapping that table
   behind an `ArcSwap`, cheap, and it keeps the zero-allocation hot path.

And re-resolve upstream DNS on connect failure: addresses are pinned at startup
today, which a long-lived process shouldn't do.

---

## 5. "What would you do with one more week?"

Concretely, in priority order:

1. **Ship chunked request bodies.** Turn the honest "rejected" limitation into
   full support, reusing the response chunk decoder. Biggest correctness gap.
2. **Wire up metrics** (item 3 above) and prove the cardinality bound holds
   under the 5,000-stream soak, i.e. measure that observability doesn't cost me
   the headroom.
3. **A flamegraph on production-representative hardware.** I've now produced real
   CPU and allocation profiles in a permissive local VM (`evidence/profiling/`).
   The pinned image can't (`perf` absent, `perf_event_paranoid=4` blocks
   sampling), so I profiled the same optimized build in Colima rather than fake
   one from a different box. They settled the open question: `serde_json` is
   **0.8%** of on-CPU time in the running process (~85% is Tokio runtime +
   kernel), so the ~100 ns hand-rolled `model`/`stream` scan is not worth the
   complexity, bet confirmed. The only flamegraph work left is re-running it on
   the actual production hardware to confirm the runtime/kernel split holds
   there; it does not change the decision.
4. **A `loom` or model-checked pass** over the RPM/cooldown atomics and the
   per-deployment mutexes. The logic is simple and tested, but concurrency bugs
   hide from example-based tests, and this is the code that decides where
   requests go.

What I would *not* spend the week on: micro-optimizing the latency path. The
tournament already told me that's noise on this hardware. The rigor point of
this whole submission is knowing when to stop optimizing, and I'd keep applying
it.
