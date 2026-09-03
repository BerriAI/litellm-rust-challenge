# Router lint suite

A small, self-contained lint suite that encodes the **challenge-specific
correctness and performance invariants** of this Anthropic `/v1/messages`
router, the ones a general-purpose linter (clippy, rustfmt) cannot express
because they are about *this* proxy's contract: byte-splice the response stream
verbatim, reuse pooled connections, reserve-don't-refund RPM, never panic or
block on the request path.

> **Re-pointed for the hand-rolled HTTP/1 stack.** The router no longer uses
> reqwest/hyper/axum: outbound traffic goes through a per-deployment keep-alive
> pool of `tokio::net::TcpStream`, and streaming is a raw byte splice
> (`Framing::feed` + `write_all`) in `proxy.rs`, not
> `Body::from_stream(response.bytes_stream())`. Every rule below has been
> re-pointed at the shipped idioms in `../src/{main,config,proxy,http1}.rs`
> (function-name scopes, `TcpStream::connect`, `read_to_end`, numeric status
> ranges) rather than the retired reqwest surface.

It is both a **CI quality gate** (the suite must stay green as `src/` evolves)
and a **recruiting artifact**: every rule is one file, self-documenting, with a
live fixture that fails the build if the detector ever goes dead.

Engine: [ast-grep](https://ast-grep.github.io/), structural (AST) matching over
YAML rule files. This is intentionally *not* regex-over-text: the rules match
Rust syntax nodes (method calls, match arms, `let` bindings, async modifiers),
which is what lets them stay silent on the correct core yet fire on the
production-shaped mistake.

## Design (borrowed from the stella `.oxlint-plugins` pattern)

- **One detector per invariant, one file.** `rules/<intent-prefixed-id>.yml`.
  The id says what it wants (`require-pooled-connect`, `no-double-json-parse`),
  not what it bans in the abstract.
- **Self-documenting headers.** Every rule file opens with a comment block
  stating its **invariant**, **accepted shapes**, **rejected shapes**, and its
  **analysis limit** (what the structural check can and cannot prove).
- **A synced registry.** `registry.txt` lists every rule id. `run.sh` fails if
  `rules/` and the registry drift, so you cannot land a rule without registering
  it, or delete one without noticing.
- **Per-rule fixtures with a live violation.** Each rule has
  `fixtures/<id>/accepted.rs` (must stay silent) and
  `fixtures/<id>/violation.rs` (exactly one production-shaped violation that
  MUST fire). A rule that fires on neither is **dead** and fails CI. This is
  what keeps a rule from silently rotting into a no-op after a refactor.
- **Detect-only, no autofix (deterministic-only autofix, taken to its
  conclusion).** None of these invariants has a single deterministic rewrite:
  fixing a bare `.unwrap()` might mean `unwrap_or_default()`, `?`, or a
  restructure, and the choice needs a human. So the suite ships **zero** autofixes
  rather than an unsafe guess.

## How to run

The host has no Rust/ast-grep toolchain; run inside the benchmark container.

```sh
export DOCKER_HOST="unix:///Users/pranavgk/.colima/litellm-bench/docker.sock"
CTR=litellm-lints-$$
docker rm -f $CTR >/dev/null 2>&1
docker run -d --name $CTR litellm-baseline:bd0579e-rust197 sleep infinity

# Install ast-grep (prebuilt aarch64 binary, see "Tooling" below).
docker exec $CTR sh -c '
  cd /tmp &&
  curl -sSL -o ag.zip https://github.com/ast-grep/ast-grep/releases/download/0.45.2/app-aarch64-unknown-linux-gnu.zip &&
  unzip -o ag.zip -d agbin &&
  install -m755 agbin/ast-grep /usr/local/bin/ast-grep'

docker cp submissions/PranavG19 $CTR:/work/submissions/PranavG19
docker exec $CTR sh -c 'cd /work/submissions/PranavG19 && sh lints/run.sh'
docker rm -f $CTR >/dev/null 2>&1
```

`run.sh` locates itself, so `sh lints/run.sh` works from the package root. It
scans `../src` (i.e. `submissions/PranavG19/src`) and never modifies `src/`.

## What `run.sh` checks (three gates, all must pass)

1. **Registry drift.** The ids in `rules/*.yml` must exactly equal
   `registry.txt` (sorted). New/removed/renamed unregistered rule ⇒ fail.
2. **Suite vs. core.** The whole suite over `../src` must produce **0
   findings**. The core already satisfies every invariant; any hit is either a
   real regression in `src` (report it, don't edit `src`) or an over-broad rule
   (tighten it). Rule parse errors are also caught here.
3. **Fixture self-test.** Each rule must **fire** on its `violation.rs` and be
   **silent** on its `accepted.rs`. A dead detector fails the build.

No `jq` dependency: findings are counted from `ast-grep --json=compact` output.

## The rules

| id | Invariant it protects | Fires on (rejected) |
|----|----------------------|---------------------|
| `no-unwrap-on-request-path` | The serve/dispatch/relay path never panics | bare `.unwrap()`/`.expect()`/`panic!` in `serve_one`/`dispatch`/`send_and_relay`/`relay_to_client`/`connect_send_head`/`try_reused`/`read_response_head`/`handle_client` |
| `no-sse-reconstruction` | Byte-splice the SSE stream verbatim | hand-built `"event: "`/`"data: "` framing or `.split("\n\n")` inside a relay fn (`relay_to_client`/`send_and_relay`/`build_client_head`/`forward`) |
| `no-body-buffering-before-first-byte` | Stream, never buffer, the upstream body | `up.read_to_end(..)`/`read_to_string(..)` inside a relay fn (drains the whole body before the first write) |
| `require-pooled-connect` | Outbound connects come from the pool-acquire helper | `TcpStream::connect(..)` outside `connect_send_head` |
| `no-double-json-parse` | Parse the request body exactly once | a 2nd `serde_json::from_slice(body)` following a 1st in `serve_one` |
| `require-terminal-4xx-no-retry` | 4xx is terminal: forward, don't retry/penalize | `record_failure`/`continue` inside an `if (400..500).contains(..)`/`(400..=499)`/`.is_client_error()` branch |
| `no-rpm-refund-on-failure` | RPM reservation is never refunded | `used -= …` / `used.fetch_sub(…)` |
| `no-blocking-in-async` | Don't block the Tokio worker | `std::thread::sleep`/`std::fs::*` in a non-startup async fn (startup `run`/`main` exempt); std Mutex guard held across `.await` |
| `no-panic-on-config-untrusted` | Empty/malformed config errors, not panics | `raw.first().unwrap()` / `raw[0]` (unguarded first-element access) |

Each rule file carries the full accepted/rejected/limit detail in its header.

## Analysis limits (global)

ast-grep is a **structural matcher, not a verifier.** Suite-wide caveats, on top
of the per-rule "Analysis limit" notes:

- **Scoping is by function *name*, not call graph.** Request-path rules key on
  the enclosing fn being one of the shipped serve/dispatch/relay functions
  (`serve_one`, `dispatch`, `send_and_relay`, `relay_to_client`,
  `connect_send_head`, `read_response_head`, `try_reused`, `handle_client`), and
  `connect_send_head` for the connection-pool boundary. Startup fns (`main`,
  `run`, `build_state`, `from_raw`) are exempt. A panic/blocking call laundered
  through a differently-named helper is out of scope. This matches the boundary
  the codebase itself uses, which is why the `http1.rs` unit tests, which unwrap
  freely and hold SSE-shaped strings, stay silent (they live under other names).
- **No dataflow.** `no-double-json-parse` counts textual parse *statements*, not
  runtime parses; two parses on mutually exclusive branches would still be
  flagged, and a re-parse hidden in a helper would not.
- **Heuristic rules are labelled as such.** `require-terminal-4xx-no-retry`
  keys on a client-error *range* guard (`(400..500)`/`(400..=499)`) or
  `.is_client_error()` co-located with `record_failure`/`continue`, and is
  deliberately silent on the correct `(500..600)` server-error branch;
  `no-blocking-in-async`'s guard-across-await arm only sees same-block siblings
  and exempts startup `run`/`main`; `require-pooled-connect` guards the
  *location* of `TcpStream::connect`, not that `pool_get` was consulted first;
  `no-panic-on-config-untrusted` assumes the canonical `bail!`-guarded style.
  They are tuned to be silent on the correct core and to catch the obvious wrong
  shape, not to be proofs.

## Adding a rule

1. Write `rules/<intent-prefixed-id>.yml` with the header block (invariant /
   accepted / rejected / analysis limit), `severity: error`, and a `message`.
2. Add `fixtures/<id>/accepted.rs` and `fixtures/<id>/violation.rs`
   (one production-shaped violation).
3. Add the id to `registry.txt`.
4. `sh lints/run.sh`: all three gates must pass.
