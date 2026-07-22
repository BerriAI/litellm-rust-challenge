use anyhow::{ensure, Context, Result};
use clap::Parser;
use futures_util::stream::{self, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Instant};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    router: String,
    #[arg(long, default_value = "http://127.0.0.1:9101")]
    upstream: String,
    #[arg(long, default_value_t = 2_000)]
    requests: usize,
    #[arg(long, default_value_t = 1_000)]
    concurrency: usize,
    #[arg(long, default_value_t = 200)]
    warmup: usize,
    #[arg(long, default_value = "harness/profiles/hotpath.json")]
    profile: PathBuf,
    #[arg(long)]
    router_pid: u32,
}
#[derive(Serialize)]
struct Report {
    requests: usize,
    concurrency: usize,
    warmup: usize,
    profile: String,
    router_ttft_us: Percentiles,
    direct_ttft_us: Percentiles,
    added_overhead_us: Percentiles,
    throughput_rps: f64,
    peak_rss_kb: u64,
    memory_cap_kb: u64,
    disqualified: bool,
    score_us: f64,
}
#[derive(Clone, Copy, Serialize)]
struct Percentiles {
    p50: f64,
    p95: f64,
    p99: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.concurrency > 0, "--concurrency must be positive");
    ensure!(args.requests > 0, "--requests must be positive");
    let profile: HotpathProfile = serde_json::from_slice(
        &tokio::fs::read(&args.profile)
            .await
            .with_context(|| format!("read profile {}", args.profile.display()))?,
    )?;
    ensure!(
        profile.ttft_ms == 0 && profile.inter_token_ms == 0,
        "scored benchmark profile must have ttft_ms=0 and inter_token_ms=0"
    );
    let client = Client::new();
    let payload = serde_json::json!({"model":"claude-sonnet","max_tokens":16,"stream":true,"messages":[{"role":"user","content":"hello"}]});
    warmup(
        &client,
        &args.router,
        &args.upstream,
        &payload,
        args.warmup,
        args.concurrency,
    )
    .await;
    let started = Instant::now();
    let router_times = measure_many(
        &client,
        &args.router,
        &payload,
        args.requests,
        args.concurrency,
    )
    .await;
    let router_elapsed = started.elapsed();
    let direct_times = measure_many(
        &client,
        &args.upstream,
        &payload,
        args.requests,
        args.concurrency,
    )
    .await;
    let mut router_values: Vec<f64> = router_times.into_iter().filter_map(Result::ok).collect();
    let mut direct_values: Vec<f64> = direct_times.into_iter().filter_map(Result::ok).collect();
    ensure!(
        router_values.len() == args.requests && direct_values.len() == args.requests,
        "all scored requests must succeed (router={}, direct={})",
        router_values.len(),
        direct_values.len()
    );
    router_values.sort_by(f64::total_cmp);
    direct_values.sort_by(f64::total_cmp);
    let router_ttft = percentile(&router_values);
    let direct_ttft = percentile(&direct_values);
    let overhead = Percentiles {
        p50: (router_ttft.p50 - direct_ttft.p50).max(0.0),
        p95: (router_ttft.p95 - direct_ttft.p95).max(0.0),
        p99: (router_ttft.p99 - direct_ttft.p99).max(0.0),
    };
    let rss = read_hwm(args.router_pid).context("read router VmHWM")?;
    let memory_cap_kb = 64 * 1024;
    let disqualified = rss >= memory_cap_kb;
    let score = 0.7 * overhead.p99.max(0.0) + 0.3 * overhead.p50.max(0.0);
    let report = Report {
        requests: args.requests,
        concurrency: args.concurrency,
        warmup: args.warmup,
        profile: args.profile.display().to_string(),
        router_ttft_us: router_ttft,
        direct_ttft_us: direct_ttft,
        added_overhead_us: overhead,
        throughput_rps: args.requests as f64 / router_elapsed.as_secs_f64(),
        peak_rss_kb: rss,
        memory_cap_kb,
        disqualified,
        score_us: score,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    println!(
        "\n+----------------------+----------------+\n| metric               | value          |\n+----------------------+----------------+"
    );
    println!(
        "| router TTFT p50/p99 µs | {:>6.2}/{:>6.2} |\n| direct TTFT p50 µs     | {:>14.2} |\n| overhead p50/p99 µs    | {:>6.2}/{:>6.2} |\n| throughput req/s       | {:>14.1} |\n| peak RSS / cap KiB     | {:>6}/{:>6} |\n+----------------------+----------------+",
        router_ttft.p50,
        router_ttft.p99,
        direct_ttft.p50,
        overhead.p50,
        overhead.p99,
        report.throughput_rps,
        rss,
        memory_cap_kb
    );
    println!("SCORE {:.2} µs (0.7*p99 + 0.3*p50)", score);
    if disqualified {
        anyhow::bail!("DISQUALIFIED: peak RSS {rss} KiB exceeds the {memory_cap_kb} KiB cap");
    }
    Ok(())
}

#[derive(Deserialize)]
struct HotpathProfile {
    ttft_ms: u64,
    inter_token_ms: u64,
}

async fn warmup(
    client: &Client,
    router: &str,
    upstream: &str,
    payload: &serde_json::Value,
    count: usize,
    concurrency: usize,
) {
    let _ = measure_many(client, router, payload, count, concurrency).await;
    let _ = measure_many(client, upstream, payload, count, concurrency).await;
}

async fn measure_many(
    c: &Client,
    url: &str,
    p: &serde_json::Value,
    n: usize,
    concurrency: usize,
) -> Vec<Result<f64, reqwest::Error>> {
    stream::iter(0..n)
        .map(|_| measure(c, url, p))
        .buffer_unordered(concurrency)
        .collect()
        .await
}
async fn measure(c: &Client, url: &str, p: &serde_json::Value) -> Result<f64, reqwest::Error> {
    let start = Instant::now();
    let response = c.post(format!("{url}/v1/messages")).json(p).send().await?;
    let mut body = response.bytes_stream();
    let _ = body.next().await;
    Ok(start.elapsed().as_secs_f64() * 1_000_000.0)
}
fn percentile(v: &[f64]) -> Percentiles {
    if v.is_empty() {
        return Percentiles {
            p50: 0.0,
            p95: 0.0,
            p99: 0.0,
        };
    }
    Percentiles {
        p50: at(v, 0.50),
        p95: at(v, 0.95),
        p99: at(v, 0.99),
    }
}
fn at(v: &[f64], p: f64) -> f64 {
    v[((v.len() - 1) as f64 * p) as usize]
}
fn read_hwm(pid: u32) -> Result<u64> {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .with_context(|| format!("read /proc/{pid}/status"))?
        .lines()
        .find(|l| l.starts_with("VmHWM:"))
        .context("VmHWM missing")?
        .split_whitespace()
        .nth(1)
        .context("VmHWM value missing")?
        .parse()
        .context("VmHWM is not an integer")
}
