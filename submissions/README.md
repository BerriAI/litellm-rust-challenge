# Submissions

Create `submissions/<github-handle>/` as an independent Cargo crate. It must
build with `cargo build --release --manifest-path submissions/<github-handle>/Cargo.toml`.
The resulting binary must be named `router` and accept
`--config deployments.json --port <port>`. Keep source and documentation in
your directory; never commit secrets or `target/`.
