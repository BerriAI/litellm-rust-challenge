use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{bail, Context, Result};
use clap::Parser;
use reqwest::{Client, Response};
use serde::{Deserialize, Serialize};
use tokio::{
    process::{Child, Command},
    time::{sleep, timeout},
};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "target/release/router")]
    router_bin: PathBuf,
    #[arg(long, default_value = "target/release/mock-upstream")]
    mock_bin: PathBuf,
    #[arg(long, default_value = "harness/profiles/default.json")]
    profile: PathBuf,
    #[arg(long, default_value_t = 40)]
    requests: usize,
}

#[derive(Clone, Deserialize, Serialize)]
struct Deployment {
    name: String,
    base_url: String,
    model: String,
    aliases: Vec<String>,
    weight: u32,
    rpm: u32,
}

#[derive(Clone, Deserialize, Serialize)]
struct Profile {
    ttft_ms: u64,
    inter_token_ms: u64,
    jitter_ms: u64,
    error_rate: f64,
    tokens: usize,
    #[serde(default)]
    timeout_ms: Option<u64>,
}

struct ChildGuard(Vec<Child>);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        for child in &mut self.0 {
            let _ = child.start_kill();
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let result = run(Args::parse()).await;
    if let Err(error) = &result {
        eprintln!("FAIL {error:#}");
    }
    result
}

async fn run(args: Args) -> Result<()> {
    let client = Client::builder().timeout(Duration::from_secs(30)).build()?;
    let root = std::env::temp_dir().join(format!("litellm-rust-verify-{}", std::process::id()));
    tokio::fs::create_dir_all(&root).await?;
    let profile: Profile = serde_json::from_slice(&tokio::fs::read(&args.profile).await?)?;
    let mut stable_profile = profile.clone();
    stable_profile.error_rate = 0.0;
    let stable_profile_path = root.join("stable.json");
    tokio::fs::write(&stable_profile_path, serde_json::to_vec(&stable_profile)?).await?;
    let mut children = Vec::new();
    children.push(
        spawn_mock(
            &args.mock_bin,
            19_101,
            "weighted-a",
            &stable_profile_path,
            &client,
        )
        .await?,
    );
    children.push(
        spawn_mock(
            &args.mock_bin,
            19_102,
            "weighted-b",
            &stable_profile_path,
            &client,
        )
        .await?,
    );
    let mut children = ChildGuard(children);
    let router_url = "http://127.0.0.1:18080";
    let weighted_config = write_config(
        &root,
        "weighted",
        &[
            deployment("weighted-a", 19_101, 3, 10_000),
            deployment("weighted-b", 19_102, 1, 10_000),
        ],
    )
    .await?;
    let mut router = spawn_router(&args.router_bin, &weighted_config, 18_080).await?;
    wait_for_router(&client, router_url).await?;
    reset_stats(&client, 19_101).await?;
    reset_stats(&client, 19_102).await?;
    check_streaming(&client, router_url).await?;
    println!("PASS streaming SSE fidelity");
    check_non_streaming(&client, router_url).await?;
    println!("PASS non-streaming Anthropic JSON");
    let (a, b) = run_requests(&client, router_url, args.requests, true).await?;
    let ratio = a as f64 / b.max(1) as f64;
    if a + b != args.requests || !(2.0..=6.0).contains(&ratio) {
        bail!("weighted distribution failed: weighted-a={a}, weighted-b={b}, ratio={ratio:.2}");
    }
    println!("PASS weighted distribution ({a}:{b}, ratio {ratio:.2}, tolerance 2.0..=6.0)");
    stop_router(&mut router).await?;

    reset_stats(&client, 19_101).await?;
    reset_stats(&client, 19_102).await?;
    let rpm_config = write_config(
        &root,
        "rpm",
        &[
            deployment("weighted-a", 19_101, 1, 2),
            deployment("weighted-b", 19_102, 1, 10_000),
        ],
    )
    .await?;
    router = spawn_router(&args.router_bin, &rpm_config, 18_080).await?;
    wait_for_router(&client, router_url).await?;
    let burst = args.requests.max(8);
    let (a, b) = run_requests(&client, router_url, burst, false).await?;
    if a > 2 || b <= 2 {
        bail!("RPM enforcement failed: low-rpm={a}, spillover={b}");
    }
    println!("PASS RPM enforcement (low deployment={a}, spillover={b})");
    stop_router(&mut router).await?;

    let failing_profile = root.join("always-fail.json");
    let mut failing = profile;
    failing.error_rate = 1.0;
    tokio::fs::write(&failing_profile, serde_json::to_vec(&failing)?).await?;
    children
        .0
        .push(spawn_mock(&args.mock_bin, 19_103, "failing", &failing_profile, &client).await?);
    children.0.push(
        spawn_mock(
            &args.mock_bin,
            19_104,
            "healthy",
            &stable_profile_path,
            &client,
        )
        .await?,
    );
    let failover_config = write_config(
        &root,
        "failover",
        &[
            deployment("failing", 19_103, 1, 10_000),
            deployment("healthy", 19_104, 1, 10_000),
        ],
    )
    .await?;
    reset_stats(&client, 19_103).await?;
    reset_stats(&client, 19_104).await?;
    router = spawn_router(&args.router_bin, &failover_config, 18_080).await?;
    wait_for_router(&client, router_url).await?;
    let (_, healthy) = run_requests(&client, router_url, 6, false).await?;
    if healthy != 6 {
        bail!("failover failed: healthy deployment completed {healthy}/6 requests");
    }
    println!("PASS failover (healthy deployment completed all requests)");
    let failing_before = stats(&client, 19_103).await?;
    if failing_before < 2 {
        bail!("cooldown setup failed: failing deployment saw {failing_before} attempts");
    }
    run_requests(&client, router_url, 4, false).await?;
    let failing_during = stats(&client, 19_103).await?;
    if failing_during != failing_before {
        bail!("cooldown failed: failing deployment grew from {failing_before} to {failing_during}");
    }
    println!("PASS cooldown (failing deployment stayed at {failing_during} attempts)");
    sleep(Duration::from_secs(11)).await;
    run_requests(&client, router_url, 2, false).await?;
    let failing_after = stats(&client, 19_103).await?;
    if failing_after <= failing_during {
        bail!("cooldown recovery failed: no post-window failing attempt observed");
    }
    println!("PASS cooldown recovery (post-window attempt observed)");
    stop_router(&mut router).await?;
    Ok(())
}

async fn spawn_mock(
    binary: &Path,
    port: u16,
    name: &str,
    profile: &Path,
    client: &Client,
) -> Result<Child> {
    let port_arg = port.to_string();
    let profile_arg = profile.to_str().context("profile path is not UTF-8")?;
    let child = Command::new(binary)
        .args([
            "--port",
            &port_arg,
            "--profile",
            profile_arg,
            "--name",
            name,
        ])
        .spawn()
        .with_context(|| format!("spawn mock-upstream {name}"))?;
    wait_for_stats(client, port).await?;
    Ok(child)
}

async fn spawn_router(binary: &Path, config: &Path, port: u16) -> Result<Child> {
    let config_arg = config.to_str().context("config path is not UTF-8")?;
    let port_arg = port.to_string();
    Command::new(binary)
        .args(["--config", config_arg, "--port", &port_arg])
        .spawn()
        .context("spawn router")
}

async fn stop_router(child: &mut Child) -> Result<()> {
    child.start_kill()?;
    let _ = timeout(Duration::from_secs(2), child.wait()).await;
    Ok(())
}

async fn wait_for_router(client: &Client, url: &str) -> Result<()> {
    for _ in 0..100 {
        if client
            .post(format!("{url}/v1/messages"))
            .json(&serde_json::json!({
                "model": "unknown",
                "stream": false,
                "max_tokens": 1,
                "messages": []
            }))
            .send()
            .await
            .is_ok()
        {
            return Ok(());
        }
        sleep(Duration::from_millis(20)).await;
    }
    bail!("router did not become ready")
}

async fn wait_for_stats(client: &Client, port: u16) -> Result<()> {
    let url = format!("http://127.0.0.1:{port}/stats");
    for _ in 0..100 {
        if client.get(&url).send().await.is_ok() {
            return Ok(());
        }
        sleep(Duration::from_millis(20)).await;
    }
    bail!("mock-upstream on port {port} did not become ready")
}

async fn reset_stats(client: &Client, port: u16) -> Result<()> {
    client
        .post(format!("http://127.0.0.1:{port}/stats/reset"))
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn stats(client: &Client, port: u16) -> Result<usize> {
    Ok(client
        .get(format!("http://127.0.0.1:{port}/stats"))
        .send()
        .await?
        .error_for_status()?
        .json::<serde_json::Value>()
        .await?
        .get("requests")
        .and_then(serde_json::Value::as_u64)
        .context("stats response missing requests")? as usize)
}

async fn check_streaming(client: &Client, router: &str) -> Result<()> {
    let response = client
        .post(format!("{router}/v1/messages"))
        .json(&payload(true))
        .send()
        .await?;
    assert_success_sse(response).await
}

async fn check_non_streaming(client: &Client, router: &str) -> Result<()> {
    let response = client
        .post(format!("{router}/v1/messages"))
        .json(&payload(false))
        .send()
        .await?
        .error_for_status()?;
    let body = response.json::<serde_json::Value>().await?;
    if body.get("type").and_then(serde_json::Value::as_str) != Some("message")
        || body
            .get("content")
            .and_then(serde_json::Value::as_array)
            .is_none()
    {
        bail!("non-streaming response is not an Anthropic message");
    }
    Ok(())
}

async fn assert_success_sse(response: Response) -> Result<()> {
    let response = response.error_for_status()?;
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type.contains("text/event-stream") {
        bail!("expected SSE content type, got {content_type}");
    }
    let text = response.text().await?;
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
    Ok(())
}

async fn run_requests(
    client: &Client,
    router: &str,
    count: usize,
    streaming: bool,
) -> Result<(usize, usize)> {
    let mut counts = [0usize; 2];
    for _ in 0..count {
        let body = client
            .post(format!("{router}/v1/messages"))
            .json(&payload(streaming))
            .send()
            .await?
            .error_for_status()?
            .text()
            .await?;
        if body.contains("\"id\":\"msg_weighted-a\"") || body.contains("\"id\":\"msg_failing\"") {
            counts[0] += 1;
        } else if body.contains("\"id\":\"msg_weighted-b\"")
            || body.contains("\"id\":\"msg_healthy\"")
        {
            counts[1] += 1;
        } else {
            bail!("response did not contain a recognized upstream marker");
        }
    }
    Ok((counts[0], counts[1]))
}

fn payload(stream: bool) -> serde_json::Value {
    serde_json::json!({
        "model": "claude-sonnet",
        "max_tokens": 8,
        "stream": stream,
        "messages": [{"role": "user", "content": "verify"}]
    })
}

fn deployment(name: &str, port: u16, weight: u32, rpm: u32) -> Deployment {
    Deployment {
        name: name.to_owned(),
        base_url: format!("http://127.0.0.1:{port}"),
        model: "claude-3-5-sonnet".to_owned(),
        aliases: vec!["claude-sonnet".to_owned()],
        weight,
        rpm,
    }
}

async fn write_config(root: &Path, name: &str, deployments: &[Deployment]) -> Result<PathBuf> {
    let path = root.join(format!("{name}.json"));
    tokio::fs::write(&path, serde_json::to_vec(deployments)?).await?;
    Ok(path)
}
