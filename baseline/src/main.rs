use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::Response,
    routing::post,
    Router,
};
use clap::Parser;
use futures_util::StreamExt;
use reqwest::Client;
use serde::Deserialize;
use tokio::sync::Mutex;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long, default_value_t = 8080)]
    port: u16,
}

#[derive(Clone, Deserialize)]
struct Deployment {
    #[serde(rename = "name")]
    _name: String,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    model: String,
    #[serde(default)]
    aliases: Vec<String>,
    weight: u32,
    rpm: u32,
}

struct Health {
    window: Instant,
    requests: u32,
    failures: u32,
    cooldown_until: Option<Instant>,
}

#[derive(Clone)]
struct App {
    deployments: Arc<Vec<Deployment>>,
    health: Arc<Vec<Mutex<Health>>>,
    cursor: Arc<AtomicU64>,
    client: Client,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let deployments: Vec<Deployment> =
        serde_json::from_slice(&tokio::fs::read(args.config).await?)?;
    anyhow::ensure!(
        !deployments.is_empty(),
        "at least one deployment is required"
    );
    let health = deployments
        .iter()
        .map(|_| {
            Mutex::new(Health {
                window: Instant::now(),
                requests: 0,
                failures: 0,
                cooldown_until: None,
            })
        })
        .collect();
    let app = App {
        deployments: Arc::new(deployments),
        health: Arc::new(health),
        cursor: Arc::new(AtomicU64::new(0)),
        client: Client::builder().timeout(Duration::from_secs(30)).build()?,
    };
    let router = Router::new()
        .route("/v1/messages", post(messages))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", args.port)).await?;
    axum::serve(listener, router).await?;
    Ok(())
}

async fn messages(State(app): State<App>, headers: HeaderMap, body: Bytes) -> Response {
    let stream = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("stream").and_then(|s| s.as_bool()))
        .unwrap_or(false);
    let model = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("model").and_then(|m| m.as_str()).map(str::to_owned));
    let candidates = app.candidates(model.as_deref());
    if candidates.is_empty() {
        return (StatusCode::BAD_REQUEST, "no deployment matches model").into_response();
    }
    let mut last_status = StatusCode::BAD_GATEWAY;
    for index in app.order(&candidates) {
        if !app.reserve(index).await {
            continue;
        }
        let deployment = &app.deployments[index];
        let mut request = app
            .client
            .post(format!(
                "{}/v1/messages",
                deployment.base_url.trim_end_matches('/')
            ))
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.clone());
        if let Some(key) = &deployment.api_key {
            request = request.header("x-api-key", key);
        }
        for name in ["anthropic-version", "anthropic-beta"] {
            if let Some(value) = headers.get(name) {
                request = request.header(name, value);
            }
        }
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                app.success(index).await;
                let mut builder = Response::builder().status(response.status());
                if let Some(content_type) = response.headers().get(header::CONTENT_TYPE) {
                    builder = builder.header(header::CONTENT_TYPE, content_type);
                } else if stream {
                    builder = builder.header(header::CONTENT_TYPE, "text/event-stream");
                }
                let body = if stream {
                    Body::from_stream(
                        response
                            .bytes_stream()
                            .map(|chunk| chunk.map_err(std::io::Error::other)),
                    )
                } else {
                    Body::from_stream(
                        response
                            .bytes_stream()
                            .map(|chunk| chunk.map_err(std::io::Error::other)),
                    )
                };
                return builder
                    .body(body)
                    .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response());
            }
            Ok(response) => {
                last_status = response.status();
                if response.status().is_client_error() {
                    return response_to_axum(response).await;
                }
                app.failure(index).await;
            }
            Err(_) => {
                app.failure(index).await;
            }
        }
    }
    (last_status, "all deployments unavailable").into_response()
}

async fn response_to_axum(response: reqwest::Response) -> Response {
    let status =
        StatusCode::from_u16(response.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
    let body = Body::from_stream(
        response
            .bytes_stream()
            .map(|chunk| chunk.map_err(std::io::Error::other)),
    );
    let mut builder = Response::builder().status(status);
    if let Some(value) = content_type {
        builder = builder.header(header::CONTENT_TYPE, value);
    }
    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

impl App {
    fn candidates(&self, model: Option<&str>) -> Vec<usize> {
        self.deployments
            .iter()
            .enumerate()
            .filter_map(|(i, d)| {
                if model.is_none_or(|m| m == d.model || d.aliases.iter().any(|a| a == m)) {
                    Some(i)
                } else {
                    None
                }
            })
            .collect()
    }
    fn order(&self, candidates: &[usize]) -> Vec<usize> {
        let mut weighted = Vec::new();
        for &i in candidates {
            weighted.extend(std::iter::repeat_n(
                i,
                self.deployments[i].weight.max(1) as usize,
            ));
        }
        if weighted.is_empty() {
            return Vec::new();
        }
        let start = self.cursor.fetch_add(1, Ordering::Relaxed) as usize % weighted.len();
        let mut result = Vec::new();
        for offset in 0..weighted.len() {
            let i = weighted[(start + offset) % weighted.len()];
            if !result.contains(&i) {
                result.push(i);
            }
        }
        result
    }
    async fn reserve(&self, index: usize) -> bool {
        let mut health = self.health[index].lock().await;
        let now = Instant::now();
        if health.cooldown_until.is_some_and(|until| until > now) {
            return false;
        }
        if now.duration_since(health.window) >= Duration::from_secs(60) {
            health.window = now;
            health.requests = 0;
        }
        if health.requests >= health_limit(self.deployments[index].rpm) {
            return false;
        }
        health.requests += 1;
        true
    }
    async fn success(&self, index: usize) {
        let mut h = self.health[index].lock().await;
        h.failures = 0;
        h.cooldown_until = None;
    }
    async fn failure(&self, index: usize) {
        let mut h = self.health[index].lock().await;
        h.failures += 1;
        if h.failures >= 2 {
            h.cooldown_until = Some(Instant::now() + Duration::from_secs(10));
            h.failures = 0;
        }
    }
}
fn health_limit(rpm: u32) -> u32 {
    rpm.max(1)
}

use axum::response::IntoResponse;
