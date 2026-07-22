# Submissions

Create `submissions/<github-handle>/` as an independent Cargo crate. It must
build with `cargo build --release --manifest-path submissions/<github-handle>/Cargo.toml`.
The resulting binary must be named `router` and accept
`--config deployments.json --port <port>`. Keep source and documentation in
your directory; never commit secrets or `target/`.

Every submission must include `WRITEUP.md` with:

* a concise explanation of the routing and streaming design;
* the hot-path tradeoffs you made; and
* profiling evidence such as a flamegraph, `perf` output, or an equivalent
  measurement.

Write-up quality matters for recognition, not only the final benchmark number.
