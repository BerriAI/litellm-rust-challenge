//! A memory-frugal router for the Anthropic `POST /v1/messages` API.
//!
//! Load balances across configured deployments with deterministic weighting,
//! per-deployment RPM limits, failover on 5xx/timeout/connection errors, and a
//! cooldown after consecutive failures, the same semantics as the reqwest-core
//! reference. The transport, however, is a hand-rolled safe-Rust HTTP/1 splice
//! proxy (no hyper/reqwest): it parses only the response head and byte-splices
//! the body straight through, so 5,000 concurrent streams cost roughly one small
//! relay buffer each instead of tens of KiB of framework buffers. Streaming
//! responses are forwarded byte for byte.
//!
//! Upstreams may be `http://` or `https://`. TLS is real rustls with the Mozilla
//! root program and hostname verification (see `tls`); its client config is built
//! once at startup and only when some deployment actually needs it, so the
//! plaintext path, the only one the benchmark exercises, pays nothing for it.

#![forbid(unsafe_code)]

use std::net::Ipv4Addr;
use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use tokio::net::TcpListener;

use litellm_router_pranavg19::config::RawDeployment;
use litellm_router_pranavg19::proxy;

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

fn main() -> Result<()> {
    let args = Args::parse();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build tokio runtime")?;
    runtime.block_on(run(args))
}

async fn run(args: Args) -> Result<()> {
    let bytes = std::fs::read(&args.config)
        .with_context(|| format!("failed to read config file {}", args.config.display()))?;
    let raw: Vec<RawDeployment> = serde_json::from_slice(&bytes)
        .context("failed to parse deployments config as a JSON array")?;

    let state = proxy::build_state(raw)?;

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, args.port))
        .await
        .with_context(|| format!("failed to bind 127.0.0.1:{}", args.port))?;

    loop {
        match listener.accept().await {
            Ok((stream, _peer)) => {
                let state = state.clone();
                tokio::spawn(proxy::handle_client(state, stream));
            }
            // Transient accept errors (fd exhaustion, etc.) must not kill the
            // server; back off a touch and keep serving.
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
    }
}
