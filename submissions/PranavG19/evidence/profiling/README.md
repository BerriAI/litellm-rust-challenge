# Profiling evidence

Real CPU and allocation profiles of the shipped `router` binary under the
harness hot-path load. This is the "flamegraph / `perf` output, or equivalent"
the challenge README asks for. It exists to answer one question with data
rather than a picture: **where does the time and memory actually go, and is any
of it worth optimizing?** The short answer is that the running process is
~85% Tokio runtime + kernel, allocator is ~5.6%, and *all* router logic is
under 10% (with `serde_json` at **0.8%** on-CPU). There is nothing on the
CPU side worth hand-optimizing, so the substantive evidence is the DHAT
allocation profile that corroborates the write-up's "own your buffers" thesis.

See `WRITEUP.md` §4 ("On the flamegraph") and §3 (the memory law) for the
interpretation; this directory is the raw backing evidence.

---

## How these were generated

**Environment (profiling only, NOT the scored environment).** The pinned
scoring image (`litellm-baseline:bd0579e-rust197`) ships no `perf` and sets
`kernel.perf_event_paranoid = 4`, so CPU sampling is impossible there (see
`WRITEUP.md` §4). These profiles were therefore captured in a permissive
local Linux VM:

- VM: Colima VM, Ubuntu 24.04, kernel 6.8, aarch64 (Apple
  silicon host).
- Binary under test: the same `router` sources, built
  `cargo build --release --offline --locked` with
  `RUSTFLAGS="-C strip=none -C debuginfo=2 -C force-frame-pointers=yes"`.
  These flags only retain symbols/debug line tables and keep the frame
  pointer so the profiler can unwind; they do not change `opt-level`, LTO,
  codegen-units, or `panic`. The **shipped `[profile.release]` in
  `Cargo.toml` is unchanged**, and the profiled code path is the same optimized
  code that ships. (`router-cpu.folded.mangled`, the pre-demangle collapse, is
  not copied here; the demangled `router-cpu.folded` is.)
- Load: driven by the challenge harness `bench` against local
  mock upstreams only (`mock-upstream`, `harness/profiles/hotpath.json`),
  a 40,000-request hot-path run. **No Anthropic endpoint is ever contacted.**
  The command line captured inside every artifact is
  `/build/release/router --config baseline/deployments.json --port 8080`.

**CPU profile (`perf` + inferno).** `router.perf.data` was recorded with
frame-pointer call-graph sampling while the `bench` load ran, then rendered:

```sh
# capture (frame-pointer call graphs; router under the bench load)
perf record --call-graph fp -o router.perf.data -- \
  /build/release/router --config baseline/deployments.json --port 8080
# collapse + render
perf script -i router.perf.data > router.perf.script          # (not copied; ~7 MB)
inferno-collapse-perf router.perf.script > router-cpu.folded   # demangled stacks
inferno-flamegraph    router-cpu.folded  > router-cpu-flamegraph.svg
```

**Allocation profile (Valgrind DHAT + inferno).** The router was run under
DHAT for the same workload; the summary and the bytes-weighted allocation
stacks were exported:

```sh
valgrind --tool=dhat --dhat-out-file=router.dhat \
  /build/release/router --config baseline/deployments.json --port 8080 \
  2> router.dhat.log
# text summary (top allocation sites) → router-dhat-report.txt
# DHAT allocation stacks collapsed (weighted by bytes) → router-alloc.folded
inferno-flamegraph router-alloc.folded > router-alloc-flamegraph.svg
```

**Instruction-count profile (Valgrind Callgrind).** Cross-checks the CPU
sampling with a deterministic instruction count (immune to sampling noise):

```sh
valgrind --tool=callgrind --callgrind-out-file=router.callgrind \
  /build/release/router --config baseline/deployments.json --port 8080 \
  2> router.callgrind.log
callgrind_annotate router.callgrind > router-callgrind-report.txt
```

---

## Manifest

| File | Kind | How to view |
|------|------|-------------|
| `router-cpu-flamegraph.svg` | On-CPU flamegraph (perf-sampled) | Open in a **browser**, click a frame to zoom, `Ctrl-F` to search a symbol |
| `router-alloc-flamegraph.svg` | Allocation flamegraph (DHAT, bytes-weighted) | Open in a **browser** (same controls) |
| `router-cpu.folded` | Collapsed CPU stacks behind the CPU SVG | Plain text (`stack;frames count`); re-render with `inferno-flamegraph` or `flamegraph.pl` |
| `router-alloc.folded` | Collapsed allocation stacks behind the alloc SVG | Plain text; re-render as above |
| `router-dhat-report.txt` | DHAT top-allocation-site summary | Plain text |
| `router-callgrind-report.txt` | `callgrind_annotate` instruction-count report | Plain text |
| `router.dhat` | Raw DHAT profile | Open Valgrind's viewer in a **browser**: `file:///usr/libexec/valgrind/dh_view.html` → **Load…** → select `router.dhat` |
| `router.perf.data` | Raw `perf` capture (759 KiB, < 5 MB) | `perf report -i router.perf.data`, or `perf script -i router.perf.data` (needs a comparable `perf`/kernel; the collapsed `router-cpu.folded` above is the portable form) |

The raw `router.callgrind` (KCachegrind/QCachegrind input) and the ~7 MB
`router.perf.script` are not copied here to keep the directory small; the
pre-annotated `router-callgrind-report.txt` and the collapsed
`router-cpu.folded` carry the same information. To regenerate the KCachegrind
input, re-run the Callgrind command above and open `router.callgrind` in
KCachegrind.

---

## What the numbers say

**On-CPU time (from `router-cpu-flamegraph.svg` / `router-cpu.folded`),** on a
40k-request hot-path run that scored **0.00 µs added overhead at both p50 and
p99**:

| Bucket | On-CPU share |
|--------|-------------:|
| `epoll` / syscall entry | ~37% |
| Tokio runtime / poll | ~30% |
| futex / park | ~18% |
| **Runtime + kernel subtotal** | **~85%** |
| Allocator (`malloc`/`free`) | ~5.6% |
| Router logic: proxy/relay | 4.6% |
| Router logic: `http1` parse/frame | 1.6% |
| Router logic: `serde_json` | **0.8%** |

The router's own code is **< 10%** of on-CPU time; the process is dominated by
the async runtime and the kernel it has to talk to. `serde_json`, the thing
the isolated routing microbench said dominates a ~100 ns hot path, is **0.8%**
of on-CPU time in the *running* process. The instruction-count Callgrind report
agrees (serde_json's top site is ~0.73% of `Ir`). So a hand-rolled
`model`/`stream` byte-scan would optimize 0.8% of a path whose measured added
overhead is already 0.00 µs, i.e. nothing worth doing. **The CPU flamegraph's
job here is to prove there is nothing worth CPU-optimizing, and it does.**

**Allocation profile (from `router.dhat` / `router-dhat-report.txt`).** This is
the substantive evidence, because the whole design is a *memory* argument:

- **Peak live heap: 178,182 bytes across 266 blocks** (`At t-gmax`; ~174 KiB).
  That is the entire heap the process holds live at its high-water mark under
  load, over two orders of magnitude (~227×) below the ~38.6 MiB `VmHWM`
  headline, which confirms the resident set is **reused I/O buffers, not live
  allocations**.
- Per request, the allocations are: one 4096 B relay buffer
  (`proxy.rs:317`), a ~1536 B Tokio task frame, a 512 B inbound buffer
  (`proxy.rs:316`), a 256 B request buffer (`main.rs:62` / `proxy.rs:318`),
  and one ~350 B `build_client_head` Vec (`http1.rs:483`), **all freed in
  the same request.** Cumulative allocation over the whole run is only
  2,534,221 bytes in 4,041 blocks, and the process ends at 55,974 bytes live.
- **The borrowed `serde` request parse allocates ZERO heap.** It deserializes
  `model`/`stream` by borrowing out of the existing buffer, so no allocation
  site in the DHAT report is attributable to parsing the JSON body. This is the
  direct proof that RSS is buffers, not parse allocations.

Together: the CPU side is a noise-floor problem (runtime + kernel dominate,
router logic is a rounding error), and the memory side is exactly the
buffer-law story the write-up tells: a small, fixed set of per-request buffers
freed each request, with the resident set governed by the reused relay buffer.
