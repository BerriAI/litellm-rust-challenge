//! REFERENCE BASELINE, **NOT THE SUBMISSION**.
//!
//! This is the axum + reqwest/hyper implementation of the same router. It is
//! kept only so a reviewer can reproduce the submission's headline memory
//! comparison (`reproduce.sh`) rather than take it on trust. It is
//! contract-correct, it passed all 7 harness checks, but it is
//! **DISQUALIFIED** at 5,000 concurrent streams: hyper's per-connection read +
//! write buffers (8 KiB each, minimum) put ~160 MiB of buffers alone on the
//! floor, and measured peak VmHWM lands at 180-186 MiB against a 64 MiB cap.
//!
//! The shipped router lives at `submissions/PranavG19/src/` and builds the
//! binary named `router`. This crate builds `router-reqwest`. See
//! `../README.md`.
//!
//! Behaviour: load balances across configured deployments with deterministic
//! weighting, per-deployment RPM limits, failover on 5xx/timeout/connection
//! errors, and a cooldown after consecutive failures. Streaming responses are
//! forwarded byte for byte. Routing semantics are identical to the shipped
//! router, so the only variable in the memory comparison is the HTTP stack.

#![forbid(unsafe_code)]

mod config;
mod proxy;

use std::net::Ipv4Addr;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;

use crate::config::RawDeployment;

#[derive(Parser)]
#[command(name = "router")]
struct Args {
    /// Path to the deployments JSON array.
    #[arg(long)]
    config: PathBuf,
    /// Port to listen on (localhost only).
    #[arg(long, default_value_t = 8080)]
    port: u16,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    let bytes = tokio::fs::read(&args.config)
        .await
        .with_context(|| format!("failed to read config file {}", args.config.display()))?;
    let raw: Vec<RawDeployment> = serde_json::from_slice(&bytes)
        .context("failed to parse deployments config as a JSON array")?;

    let state = proxy::build_state(raw)?;
    let app = proxy::router(state);

    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, args.port))
        .await
        .with_context(|| format!("failed to bind 127.0.0.1:{}", args.port))?;
    axum::serve(listener, app)
        .await
        .context("router server terminated with an error")
}
