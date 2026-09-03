# `router-reqwest`: reference baseline, **NOT the submission**

> **Read this first.** This directory is *not* the router being submitted. It is
> the **losing** implementation, kept in the tree on purpose so that the
> submission's single most load-bearing claim can be *reproduced* rather than
> merely believed.

| | shipped submission | this reference |
|---|---|---|
| path | `submissions/PranavG19/src/` | `submissions/PranavG19/reference/reqwest-core/src/` |
| crate | `litellm-router-pranavg19` | `litellm-router-reqwest-reference` |
| binary | **`router`** | **`router-reqwest`** |
| HTTP stack | hand-rolled HTTP/1 splice over raw `tokio::net::TcpStream` + `httparse` | `axum` (server) + `reqwest`/`hyper` (client) |
| 5,000-stream soak | **PASS**, 36.1-36.9 MiB peak VmHWM (8 runs) | **DISQUALIFIED**, 179.7-186.1 MiB peak VmHWM (8 runs), ~2.9x the cap |
| offline build | required and green | green (with the committed `Cargo.lock`) |
| status | submitted | reference only; do not score, do not ship |

## What it is

An axum + reqwest router for Anthropic `POST /v1/messages` with **identical
routing semantics** to the shipped router: the same config schema, the same
precomputed weight-expanded cursor tables, the same increment-first RPM
reservation that is never refunded, the same 5xx/timeout failover, the same
2-consecutive-failure 10 s cooldown, the same "4xx is terminal, forward it
verbatim, do not retry, do not penalise" rule, and the same byte-for-byte
streaming of the upstream body.

That identity is the point. Because routing, health, and framing policy are the
same, the **only** variable between the two binaries is the HTTP stack, so the
memory delta measured by `../../reproduce.sh` is attributable to the stack and
nothing else.

## It is contract-correct, and still disqualified

This crate is not a straw man. It passed **all 7** harness correctness checks
(`target/release/verify`) at the time it was the candidate submission. It is not
slow, either. It fails on exactly one axis, and it is not fixable by tuning:

hyper allocates a **read buffer and a write buffer per connection**, with a
floor of 8 KiB each. At 5,000 concurrent streams the router holds ~5,000 inbound
connections plus ~5,000 outbound ones, so the buffers *alone* are on the order of

```
5,000 inbound  x (8 KiB read + 8 KiB write)  =  ~80 MiB
5,000 outbound x (8 KiB read + 8 KiB write)  =  ~80 MiB
                                    total   = ~160 MiB   before any task state
```

against a **64 MiB** cap. Knobs do not reach it: the buffer floor is not
configurable, and the challenge's 5,000-stream soak holds every stream open
simultaneously, so pooling cannot amortise it. That is the "per-connection
buffer law" the write-up names.

The shipped router's answer is to own the buffer: **one reused 4 KiB relay
buffer per stream**, no per-connection read/write pair at all. Same work, ~5x
less resident memory, and it stays flat as concurrency climbs.

## How to build and run it

Never build this crate with the shipped crate's manifest. It is a standalone
workspace (`[workspace]` in its own `Cargo.toml`), so
`cargo build/clippy/fmt/test --manifest-path submissions/PranavG19/Cargo.toml`
does not see it, and adding it to the tree cannot affect the shipped router's
gates. Likewise `lints/run.sh` scans `../src` only, and its rules are re-pointed at
the shipped hand-rolled idioms (`connect_send_head`, `Framing::feed`,
`read_response_head`) and would be meaningless against the reqwest surface. It
is verified separately: this crate is `cargo fmt --check` clean and
`cargo clippy -- -D warnings` clean, and it is `#![forbid(unsafe_code)]` like the
shipped router.

```sh
# builds ./target/release/router-reqwest
cargo build --release --offline --locked \
  --manifest-path submissions/PranavG19/reference/reqwest-core/Cargo.toml

./submissions/PranavG19/reference/reqwest-core/target/release/router-reqwest \
  --config baseline/deployments.json --port 8080
```

The CLI is flag-compatible with the shipped `router` (`--config`, `--port`), so
the harness drives both binaries with the same command line.

You do not need to do any of this by hand: **`../../reproduce.sh` builds both
binaries and runs the soak against each, side by side.**

### A note on the lockfile

The `Cargo.lock` here was regenerated inside the pinned bench image
(`litellm-baseline:bd0579e-rust197`) so that the reference also builds fully
`--offline --locked` from that image's vendored registry cache. The lockfile
inherited from the original candidate branch pinned `syn 3.0.4`, which is *not*
in the image's cache (it has `3.0.3`), so that lockfile failed `--offline`.
Resolving against the cache produced the committed lock. Unlike the shipped
crate, this crate's dependency requirements are the loose ranges the challenge
root workspace uses (`axum = "0.8"`, `reqwest = "0.12"`), not `=x.y.z` pins;
if you build it on a different image, delete `Cargo.lock` and let cargo resolve.

**The shipped router's offline build never depends on this crate, on this
lockfile, or on the network.**
