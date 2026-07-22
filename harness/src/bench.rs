use anyhow::{ensure, Context, Result};
use clap::Parser;
use futures_util::{stream, StreamExt};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, time::Instant};
use tokio::time::{interval, Duration};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    router: String,
    #[arg(long, default_value = "http://127.0.0.1:9101")]
    upstream: String,
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "http://127.0.0.1:9101,http://127.0.0.1:9102"
    )]
    soak_upstreams: Vec<String>,
    #[arg(long, default_value_t = 5_000)]
    requests: usize,
    #[arg(long, default_value_t = 32)]
    concurrency: usize,
    #[arg(long, default_value_t = 500)]
    warmup: usize,
    #[arg(long, default_value_t = 1_000)]
    soak_concurrency: usize,
    #[arg(long)]
    soak_requests: Option<usize>,
    #[arg(long, default_value = "harness/profiles/hotpath.json")]
    profile: PathBuf,
    #[arg(long, default_value = "harness/profiles/soak.json")]
    soak_profile: PathBuf,
    #[arg(long)]
    router_pid: u32,
}

#[derive(Serialize)]
struct Report {
    phase1_soak_requests: usize,
    phase1_soak_concurrency: usize,
    phase1_complete: bool,
    phase1_peak_rss_kb: u64,
    phase2_requests: usize,
    phase2_concurrency: usize,
    warmup: usize,
    profile: String,
    router_ttft_us: Percentiles,
    direct_ttft_us: Percentiles,
    added_overhead_us: Percentiles,
    throughput_rps: f64,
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

#[derive(Deserialize, Serialize)]
struct Profile {
    ttft_ms: u64,
    inter_token_ms: u64,
    #[serde(flatten)]
    _rest: serde_json::Map<String, serde_json::Value>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.concurrency > 0, "--concurrency must be positive");
    ensure!(
        args.soak_concurrency > 0,
        "--soak-concurrency must be positive"
    );
    ensure!(args.requests > 0, "--requests must be positive");
    let hotpath: Profile = read_profile(&args.profile).await?;
    let soakpath: serde_json::Value = serde_json::from_slice(
        &tokio::fs::read(&args.soak_profile)
            .await
            .with_context(|| format!("read profile {}", args.soak_profile.display()))?,
    )?;
    ensure!(
        hotpath.ttft_ms == 0 && hotpath.inter_token_ms == 0,
        "scored profile must have ttft_ms=0 and inter_token_ms=0"
    );
    ensure!(
        soakpath
            .get("inter_token_ms")
            .and_then(serde_json::Value::as_u64)
            .is_some_and(|value| value > 0),
        "soak profile must have a positive inter_token_ms"
    );
    let client = Client::builder()
        .pool_max_idle_per_host(args.soak_concurrency.max(args.concurrency) + 64)
        .tcp_nodelay(true)
        .build()?;
    let payload = serde_json::json!({
        "model": "claude-sonnet",
        "max_tokens": 16,
        "stream": true,
        "messages": [{"role": "user", "content": "hello"}]
    });
    let soak_requests = args.soak_requests.unwrap_or(args.soak_concurrency);

    for upstream in &args.soak_upstreams {
        set_profile(&client, upstream, &soakpath).await?;
    }
    let phase1_peak_rss_kb = run_soak(
        &client,
        &args.router,
        &payload,
        soak_requests,
        args.soak_concurrency,
        args.router_pid,
    )
    .await?;
    println!(
        "PHASE 1 PASS: soak completed {soak_requests} streams at {} concurrency; peak RSS {phase1_peak_rss_kb} KiB",
        args.soak_concurrency
    );
    for upstream in &args.soak_upstreams {
        set_profile(&client, upstream, &serde_json::to_value(&hotpath)?).await?;
    }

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
        "all phase-2 requests must succeed (router={}, direct={})",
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
    let phase2_rss_kb = read_hwm(args.router_pid)?;
    let peak_rss_kb = phase1_peak_rss_kb.max(phase2_rss_kb);
    let memory_cap_kb = 64 * 1024;
    let disqualified = peak_rss_kb > memory_cap_kb;
    let score = 0.7 * overhead.p99 + 0.3 * overhead.p50;
    let report = Report {
        phase1_soak_requests: soak_requests,
        phase1_soak_concurrency: args.soak_concurrency,
        phase1_complete: true,
        phase1_peak_rss_kb,
        phase2_requests: args.requests,
        phase2_concurrency: args.concurrency,
        warmup: args.warmup,
        profile: args.profile.display().to_string(),
        router_ttft_us: router_ttft,
        direct_ttft_us: direct_ttft,
        added_overhead_us: overhead,
        throughput_rps: args.requests as f64 / router_elapsed.as_secs_f64(),
        memory_cap_kb,
        disqualified,
        score_us: score,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    println!(
        "\n+------------------------+----------------+\n| metric                 | value          |\n+------------------------+----------------+"
    );
    println!(
        "| phase-2 router p50/p99 µs | {:>6.2}/{:>6.2} |\n| phase-2 direct p50 µs      | {:>14.2} |\n| overhead p50/p99 µs        | {:>6.2}/{:>6.2} |\n| throughput req/s           | {:>14.1} |\n| phase-1 peak RSS / cap KiB | {:>6}/{:>6} |\n+------------------------+----------------+",
        router_ttft.p50,
        router_ttft.p99,
        direct_ttft.p50,
        overhead.p50,
        overhead.p99,
        report.throughput_rps,
        phase1_peak_rss_kb,
        memory_cap_kb
    );
    println!("SCORE {:.2} µs (0.7*p99 + 0.3*p50)", score);
    if args.router == args.upstream {
        println!(
            "SELF-CHECK PASS: router==upstream; measured overhead p50/p99 {:.2}/{:.2} µs",
            overhead.p50, overhead.p99
        );
    }
    if disqualified {
        anyhow::bail!(
            "DISQUALIFIED: peak RSS {peak_rss_kb} KiB exceeds the {memory_cap_kb} KiB cap"
        );
    }
    Ok(())
}

async fn read_profile(path: &PathBuf) -> Result<Profile> {
    Ok(serde_json::from_slice(&tokio::fs::read(path).await?)?)
}

async fn set_profile(client: &Client, upstream: &str, profile: &serde_json::Value) -> Result<()> {
    client
        .post(format!("{upstream}/admin/profile"))
        .json(profile)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn run_soak(
    client: &Client,
    router: &str,
    payload: &serde_json::Value,
    requests: usize,
    concurrency: usize,
    pid: u32,
) -> Result<u64> {
    let mut pending = stream::iter(0..requests)
        .map(|_| measure_complete(client, router, payload))
        .buffer_unordered(concurrency);
    let mut ticks = interval(Duration::from_millis(25));
    let mut completed = 0usize;
    let mut peak_rss = read_hwm(pid)?;
    while completed < requests {
        tokio::select! {
            result = pending.next() => {
                match result {
                    Some(result) => {
                        result?;
                        completed += 1;
                    }
                    None => break,
                }
            }
            _ = ticks.tick() => {
                peak_rss = peak_rss.max(read_hwm(pid)?);
            }
        }
    }
    peak_rss = peak_rss.max(read_hwm(pid)?);
    ensure!(
        completed == requests,
        "soak incomplete: completed {completed}/{requests}"
    );
    Ok(peak_rss)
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
    client: &Client,
    url: &str,
    payload: &serde_json::Value,
    count: usize,
    concurrency: usize,
) -> Vec<Result<f64, reqwest::Error>> {
    stream::iter(0..count)
        .map(|_| measure(client, url, payload))
        .buffer_unordered(concurrency)
        .collect()
        .await
}

async fn measure(
    client: &Client,
    url: &str,
    payload: &serde_json::Value,
) -> Result<f64, reqwest::Error> {
    let start = Instant::now();
    let response = client
        .post(format!("{url}/v1/messages"))
        .json(payload)
        .send()
        .await?;
    let mut body = response.bytes_stream();
    let _ = body.next().await;
    Ok(start.elapsed().as_secs_f64() * 1_000_000.0)
}

async fn measure_complete(client: &Client, url: &str, payload: &serde_json::Value) -> Result<()> {
    let response = client
        .post(format!("{url}/v1/messages"))
        .json(payload)
        .send()
        .await?
        .error_for_status()?;
    let body = response.text().await?;
    if !body.contains("message_stop") {
        anyhow::bail!("stream missing message_stop");
    }
    Ok(())
}

fn percentile(values: &[f64]) -> Percentiles {
    Percentiles {
        p50: at(values, 0.50),
        p95: at(values, 0.95),
        p99: at(values, 0.99),
    }
}

fn at(values: &[f64], percentile: f64) -> f64 {
    values[((values.len() - 1) as f64 * percentile) as usize]
}

fn read_hwm(pid: u32) -> Result<u64> {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .with_context(|| format!("read /proc/{pid}/status"))?
        .lines()
        .find(|line| line.starts_with("VmHWM:"))
        .context("VmHWM missing")?
        .split_whitespace()
        .nth(1)
        .context("VmHWM value missing")?
        .parse()
        .context("VmHWM is not an integer")
}
