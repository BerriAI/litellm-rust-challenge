use anyhow::Result;
use clap::Parser;
use futures_util::stream::{self, StreamExt};
use reqwest::Client;
use serde::Serialize;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    router: String,
    #[arg(long, default_value = "http://127.0.0.1:9101")]
    upstream: String,
    #[arg(long, default_value_t = 100)]
    requests: usize,
    #[arg(long, default_value_t = 16)]
    concurrency: usize,
    #[arg(long)]
    router_pid: Option<u32>,
}
#[derive(Serialize)]
struct Report {
    requests: usize,
    ttft_ms: Percentiles,
    direct_ttft_ms: Percentiles,
    overhead_ms: f64,
    throughput_rps: f64,
    peak_rss_kb: Option<u64>,
    score: f64,
}
#[derive(Serialize, Clone, Copy)]
struct Percentiles {
    p50: f64,
    p95: f64,
    p99: f64,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let client = Client::new();
    let payload = serde_json::json!({"model":"claude-sonnet","max_tokens":16,"stream":true,"messages":[{"role":"user","content":"hello"}]});
    let started = Instant::now();
    let router_times = stream::iter(0..args.requests)
        .map(|_| {
            let c = client.clone();
            let u = args.router.clone();
            let p = payload.clone();
            async move { measure(&c, &u, p).await }
        })
        .buffer_unordered(args.concurrency)
        .collect::<Vec<_>>()
        .await;
    let direct = measure_many(
        &client,
        &args.upstream,
        &payload,
        args.requests,
        args.concurrency,
    )
    .await;
    let mut values: Vec<f64> = router_times.into_iter().filter_map(Result::ok).collect();
    let mut direct_values: Vec<f64> = direct.into_iter().filter_map(Result::ok).collect();
    values.sort_by(f64::total_cmp);
    direct_values.sort_by(f64::total_cmp);
    let ttft = percentile(&values);
    let direct_ttft = percentile(&direct_values);
    let overhead = (ttft.p50 - direct_ttft.p50).max(0.0);
    let rss = args.router_pid.and_then(read_hwm);
    let score = (1000.0 / ttft.p50.max(1.0)) * 0.5
        + (100.0 / overhead.max(1.0)) * 0.3
        + (100_000.0 / rss.unwrap_or(100_000) as f64) * 0.2;
    let report = Report {
        requests: args.requests,
        ttft_ms: ttft,
        direct_ttft_ms: direct_ttft,
        overhead_ms: overhead,
        throughput_rps: args.requests as f64 / started.elapsed().as_secs_f64(),
        peak_rss_kb: rss,
        score,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    println!(
        "\n+----------------------+----------------+\n| metric               | value          |\n+----------------------+----------------+"
    );
    println!(
        "| TTFT p50/p95/p99 ms  | {:>5.2}/{:>5.2}/{:>5.2} |\n| direct p50 ms         | {:>14.2} |\n| added overhead ms     | {:>14.2} |\n| throughput req/s      | {:>14.1} |\n| peak RSS KB           | {:>14} |\n+----------------------+----------------+",
        ttft.p50,
        ttft.p95,
        ttft.p99,
        direct_ttft.p50,
        overhead,
        report.throughput_rps,
        rss.map_or_else(|| "n/a".to_owned(), |value| value.to_string())
    );
    println!("SCORE {:.2}", score);
    Ok(())
}
async fn measure_many(
    c: &Client,
    url: &str,
    p: &serde_json::Value,
    n: usize,
    concurrency: usize,
) -> Vec<Result<f64, reqwest::Error>> {
    stream::iter(0..n)
        .map(|_| measure(c, url, p.clone()))
        .buffer_unordered(concurrency)
        .collect()
        .await
}
async fn measure(c: &Client, url: &str, p: serde_json::Value) -> Result<f64, reqwest::Error> {
    let start = Instant::now();
    let response = c.post(format!("{url}/v1/messages")).json(&p).send().await?;
    let mut body = response.bytes_stream();
    let _ = body.next().await;
    Ok(start.elapsed().as_secs_f64() * 1000.0)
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
fn read_hwm(pid: u32) -> Option<u64> {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()?
        .lines()
        .find(|l| l.starts_with("VmHWM:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
