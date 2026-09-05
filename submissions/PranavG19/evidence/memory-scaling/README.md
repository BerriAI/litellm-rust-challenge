# Peak memory vs. soak concurrency: custom HTTP/1 splice vs. axum + reqwest

This directory is the raw evidence behind the submission's headline claim. Two
binaries share identical routing semantics, identical release profile, same host,
same harness, same config, and same mock upstreams. **The only variable is the
HTTP stack.**

| | binary | source |
|---|---|---|
| **submitted** | `target/release/router` | `submissions/PranavG19/src/`, hand-rolled HTTP/1 splice, one reused 4 KiB relay buffer per stream |
| **reference** | `router-reqwest` | `submissions/PranavG19/reference/reqwest-core/src/`, axum server + reqwest/hyper client |

These numbers were regenerated on the final shipped tree (commit `8d5c1c8`),
which adds rustls `https://` upstream support and inter-byte idle timers to the
router. Those additions cost the submitted binary ~1.8 MiB of steady-state
resident set versus the pre-TLS measurement (5,000-stream peak moved from
~36.8 MiB to ~38.6 MiB); it still passes the 64 MiB cap with ~40% headroom. The
reference stack is unchanged and rebuilt identically.

Reproduce with:

```sh
sh submissions/PranavG19/reproduce.sh              # headline 5,000-stream run
sh submissions/PranavG19/reproduce.sh --scaling    # the full table below
```

## How this was measured

- Metric: `VmHWM` from `/proc/<router-pid>/status`, the router process's
  peak resident set. Sampled every 25 ms during the soak by
  `harness/src/bench.rs`, plus one read after the run. The value reported here
  is `max(sampled peak, post-run read)`, which is exactly what `bench` compares
  against the cap.
- Cap: 65,536 KiB (64 MiB), from `harness/src/bench.rs`
  (`memory_cap_kb = 64 * 1024`). Exceeding it is DISQUALIFICATION, not a
  penalty.
- Soak: `--soak-concurrency N` with `soak_requests` defaulting to `N`, so all
  N streams are open simultaneously. Upstream profile
  `harness/profiles/hotpath.json`; two mock upstreams (9101 primary weight 3,
  9102 secondary weight 1) from `baseline/deployments.json`.
- **`ulimit -n 65536` is mandatory.** One inbound + one outbound socket per live
  stream means 5,000 streams need >10,000 fds. At the default 1024 even a 1,000-
  stream soak fails with "soak incomplete", an fd limit masquerading as a
  router bug.
- Environment: `litellm-baseline:bd0579e-rust197`, Debian 12, `rustc 1.97.0`,
  Linux 6.8.0 aarch64 (Colima VM, Apple M5 Pro host), release profile
  `opt-level=3, lto="thin", codegen-units=1, strip=true` for both binaries.
  Submitted router built `--offline --locked` with rustls + tokio-rustls pinned.
- **3 replicates** of the whole sweep, all reported. Nothing dropped.

## Measured table (KiB, `max(sampled, post-run)`)

Every run is shown; the median of the three is used for the ratio and the MiB
column.

| streams | submitted run1 | run2 | run3 | **median** | MiB | verdict | reference run1 | run2 | run3 | **median** | MiB | verdict | reference/submitted |
|--------:|---:|---:|---:|---:|---:|:--|---:|---:|---:|---:|---:|:--|---:|
|   100 |  5,108 |  5,156 |  4,784 |  **5,108** |   5.0 | PASS |  10,128 |   9,880 |   9,880 |   **9,880** |   9.6 | PASS | 1.93x |
|   500 |  7,144 |  7,000 |  7,140 |  **7,140** |   7.0 | PASS |  24,992 |  24,312 |  24,120 |  **24,312** |  23.7 | PASS | 3.40x |
| 1,000 | 10,660 | 10,636 | 10,620 | **10,636** |  10.4 | PASS |  42,776 |  43,000 |  44,936 |  **43,000** |  42.0 | PASS | 4.04x |
| 2,000 | 17,876 | 17,868 | 17,868 | **17,868** |  17.4 | PASS |  80,992 |  80,524 |  81,928 |  **80,992** |  79.1 | **DISQUALIFIED** | 4.53x |
| 5,000 | 39,528 | 39,536 | 39,524 | **39,528** |  38.6 | PASS | 188,760 | 187,892 | 190,684 | **188,760** | 184.3 | **DISQUALIFIED** | 4.78x |

Raw logs: `run{1,2,3}/{custom,reqwest}-c{100,500,1000,2000,5000}.txt`. These are
the complete `bench` stdout for each cell, including the JSON report, the ASCII
table, the `BENCH_EXIT` code, and the post-run `VmHWM` read.

Full `reproduce.sh` transcripts, so you can compare what the script prints to
what is claimed here:

- `reproduce-sh-headline-transcript.txt`: `sh submissions/PranavG19/reproduce.sh`
- `reproduce-sh-scaling-transcript.txt`: `sh submissions/PranavG19/reproduce.sh --scaling`

## The crossover

**The reference crosses the 64 MiB cap between 1,000 and 2,000 concurrent
streams.** It passes at 1,000 (42.0 MiB) and is disqualified at 2,000
(79.1 MiB). Its marginal cost is **36.5 KiB per concurrent stream** (slope of the
500 to 5,000 segment: (188,760 - 24,312) / 4,500), so the cap is reached at
roughly **1,600 streams**, under a third of the 5,000 the challenge requires. At
the required 5,000 it lands at **2.9x the cap**.

The submitted router's marginal cost is **7.2 KiB per concurrent stream**
((39,528 - 7,140) / 4,500). At 5,000 streams it uses 38.6 MiB, ~60% of the cap.
Extrapolating the same slope, it would not reach the cap until roughly **8,600
concurrent streams**.

## Why: the per-connection buffer law

The 36.5 vs 7.2 KiB-per-stream slope is the whole story, and it is not a tuning
difference. hyper allocates a read buffer and a write buffer per connection,
floor 8 KiB each. The router holds one inbound connection and one outbound
connection per live stream:

```
predicted, reference:  8 KiB rd + 8 KiB wr  (inbound, hyper server)
                     + 8 KiB rd + 8 KiB wr  (outbound, hyper client)
                     = 32 KiB / stream          measured slope: 36.5 KiB
                     x 5,000 streams = 160 MiB of buffers alone, cap is 64 MiB

predicted, submitted:  one reused 4 KiB relay buffer per stream
                     + task frame + socket bookkeeping
                     ~ 7 KiB / stream           measured slope:  7.2 KiB
                     x 5,000 streams = ~36 MiB total
```

The measured slopes land within ~15% of the predicted per-stream buffer cost on
both sides, which is the point: this is a structural floor, not a constant factor
you can tune away. The buffer sizes are not configurable, and the soak holds
every stream open at once, so connection pooling cannot amortise them. The only
way under the cap is to stop paying per-connection buffers, hence one reused
4 KiB buffer per stream, owned by the relay loop.

## Honest caveats

- **At 100 streams the whole-run peak is set by phase 2, not by the soak.** With
  only 100 concurrent streams the soak is cheaper than `bench`'s phase-2 warmup,
  so the 100-stream row measures warmup rather than concurrency. That is why the
  submitted 100-stream post-run `VmHWM` (4,784–5,156 KiB) exceeds its phase-1
  sampled peak (~4,012–4,040 KiB). From 500 streams up, phase 1 dominates and the
  rows measure what they claim to.
- **`VmHWM` can read slightly lower after the run than during it.** Linux reports
  `VmHWM` as `max(stored hiwater_rss, current RSS)`, and `hiwater_rss` is only
  synced on mmap/munmap, so a single post-run read can land a few hundred KiB
  below the sampled peak. Both this table and `bench` take the max of the two;
  neither number is cherry-picked.
- **Run-to-run spread is small but real.** Pooling every 5,000-stream
  observation taken during this regeneration, the 3 sweep replicates plus the
  `reproduce.sh` verdict runs (headline several times, `--scaling` headline,
  `--scaling` table), gives 10 submitted and 11 reference observations:
  - submitted: one low outlier at 37,084 KiB (36.2 MiB); the other nine cluster
    at 39,524 / 39,528 / 39,528 / 39,536 / 39,540 / 39,540 / 39,544 / 39,548 /
    39,564 KiB → **36.2–38.6 MiB**, modal ~38.6 MiB, i.e. ~57–60% of the cap;
  - reference: 187,892 / 188,144 / 188,160 / 188,760 / 188,800 / 189,024 /
    189,068 / 189,400 / 190,684 / 193,104 / 195,532 KiB → **183.5–190.9 MiB**,
    median ~185 MiB, i.e. **2.9–3.0x the cap**.

  No cell changes its verdict across any replicate: submitted always PASSES
  with >40% headroom, reference is always DISQUALIFIED. The 5,000-stream ratio
  stays in **4.8x-5.1x**, and the gap is far outside the spread.
- **This is a memory measurement, not a latency measurement.** These runs were
  collected on a machine with other concurrent work. `VmHWM` is steady under CPU
  contention; the `SCORE`/TTFT numbers in the raw logs are not, and should be
  ignored. Added TTFT for this router is at the measurement noise floor and is
  discussed separately in `WRITEUP.md`.
- **The reference is not a straw man.** It passed all 7 harness correctness
  checks when it was the candidate submission. It is disqualified on memory
  alone. See `../../reference/reqwest-core/README.md`.
