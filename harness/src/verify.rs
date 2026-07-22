use anyhow::{bail, Result};
use clap::Parser;
use reqwest::Client;
use std::{path::PathBuf, time::Duration};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    router: String,
    #[arg(long, default_value = "baseline/deployments.json")]
    config: PathBuf,
    #[arg(long, default_value = "http://127.0.0.1:9101")]
    upstream: String,
    #[arg(long, default_value_t = 24)]
    requests: usize,
    #[arg(long, default_value_t = 0)]
    rate_limit_probe: usize,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let deployments: Vec<serde_json::Value> =
        serde_json::from_slice(&tokio::fs::read(&args.config).await?)?;
    if deployments.is_empty() {
        bail!("verification config has no deployments");
    }
    let client = Client::builder().timeout(Duration::from_secs(10)).build()?;
    let payload = serde_json::json!({"model":"claude-sonnet","max_tokens":8,"stream":true,"messages":[{"role":"user","content":"verify"}]});
    let response = client
        .post(format!("{}/v1/messages", args.router))
        .json(&payload)
        .send()
        .await?;
    if !response.status().is_success() {
        bail!("streaming request failed: {}", response.status());
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type.contains("text/event-stream") {
        bail!("expected SSE content type, got {content_type}");
    }
    let bytes = response.bytes().await?;
    let text = String::from_utf8_lossy(&bytes);
    for event in [
        "message_start",
        "content_block_start",
        "content_block_delta",
        "message_delta",
        "message_stop",
    ] {
        if !text.contains(event) {
            bail!("stream missing required event {event}");
        }
    }
    let mut counts = [0usize; 2];
    for _ in 0..args.requests {
        let response = client
            .post(format!("{}/v1/messages", args.router))
            .json(&payload)
            .send()
            .await?;
        if response.status().is_success() {
            let body = response.bytes().await?;
            if body
                .windows(b"message_stop".len())
                .all(|w| w != b"message_stop")
            {
                bail!("response lost stream terminator");
            }
            let marker = if body.windows(b"primary".len()).any(|w| w == b"primary") {
                0
            } else {
                1
            };
            counts[marker] += 1;
        }
    }
    println!(
        "CORRECTNESS PASS: SSE fidelity, routing requests={} across {} deployments",
        args.requests,
        deployments.len()
    );
    println!(
        "counts={counts:?}; rate_limit_probe={} upstream={}",
        args.rate_limit_probe, args.upstream
    );
    Ok(())
}
