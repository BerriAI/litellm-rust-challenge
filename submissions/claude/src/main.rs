use axum::{
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::post,
    Router,
};
use bytes::Bytes;
use clap::Parser;
use hyper::body::Incoming;
use hyper_util::{
    client::legacy::{connect::HttpConnector, Client},
    rt::TokioExecutor,
};
use pin_project::pin_project;
use serde::Deserialize;
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::sync::RwLock;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: String,
    #[arg(long)]
    port: u16,
}

#[derive(Debug, Clone, Deserialize)]
struct Deployment {
    #[allow(dead_code)]
    name: String,
    base_url: String,
    #[serde(default)]
    api_key: Option<String>,
    model: String,
    #[serde(default)]
    aliases: Vec<String>,
    weight: u32,
    rpm: u64,
}

struct DeploymentState {
    config: Deployment,
    last_minute_start: AtomicU64,
    requests_this_minute: AtomicUsize,
    consecutive_failures: AtomicUsize,
    cooldown_until: RwLock<Option<Instant>>,
}

struct AppState {
    client: Client<HttpConnector, Body>,
    deployments: Vec<Arc<DeploymentState>>,
    model_map: HashMap<String, Vec<usize>>,
    request_counter: AtomicU64,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let config: Vec<Deployment> = serde_json::from_str(
        &std::fs::read_to_string(&args.config).expect("failed to read config"),
    )
    .expect("failed to parse config");

    let mut model_map: HashMap<String, Vec<usize>> = HashMap::new();
    let deployments: Vec<_> = config
        .into_iter()
        .enumerate()
        .map(|(idx, cfg)| {
            model_map.entry(cfg.model.clone()).or_default().push(idx);
            for alias in &cfg.aliases {
                model_map.entry(alias.clone()).or_default().push(idx);
            }
            Arc::new(DeploymentState {
                config: cfg,
                last_minute_start: AtomicU64::new(0),
                requests_this_minute: AtomicUsize::new(0),
                consecutive_failures: AtomicUsize::new(0),
                cooldown_until: RwLock::new(None),
            })
        })
        .collect();

    let state = Arc::new(AppState {
        client: Client::builder(TokioExecutor::new()).build_http(),
        deployments,
        model_map,
        request_counter: AtomicU64::new(0),
    });

    let app = Router::new()
        .route("/v1/messages", post(handle_messages))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", args.port))
        .await
        .expect("failed to bind");

    axum::serve(listener, app).await.expect("server failed");
}

#[derive(Deserialize)]
struct MessagesRequest {
    model: String,
    #[serde(default)]
    #[allow(dead_code)]
    stream: bool,
}

async fn handle_messages(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    req: Request,
) -> Result<Response, StatusCode> {
    let (_parts, body) = req.into_parts();
    let body_bytes = axum::body::to_bytes(body, usize::MAX)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;

    let req_json: MessagesRequest =
        serde_json::from_slice(&body_bytes).map_err(|_| StatusCode::BAD_REQUEST)?;

    let eligible_indices = state
        .model_map
        .get(&req_json.model)
        .ok_or(StatusCode::NOT_FOUND)?;

    let now = Instant::now();
    let now_secs = now.elapsed().as_secs();

    let mut attempts = Vec::new();
    for &idx in eligible_indices {
        let dep = &state.deployments[idx];
        if let Some(cooldown_until) = *dep.cooldown_until.read().await {
            if now < cooldown_until {
                continue;
            }
        }

        let minute_start = dep.last_minute_start.load(Ordering::Relaxed);
        let current_minute = now_secs / 60;

        if minute_start != current_minute {
            dep.last_minute_start
                .store(current_minute, Ordering::Relaxed);
            dep.requests_this_minute.store(0, Ordering::Relaxed);
        }

        let count = dep.requests_this_minute.fetch_add(1, Ordering::Relaxed);
        if count >= dep.config.rpm as usize {
            continue;
        }

        attempts.push((idx, dep.config.weight));
    }

    if attempts.is_empty() {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }

    let total_weight: u64 = attempts.iter().map(|(_, w)| *w as u64).sum();
    let roll = state.request_counter.fetch_add(1, Ordering::Relaxed) % total_weight;
    let mut acc = 0u64;
    let mut chosen_indices = vec![];
    for &(idx, w) in &attempts {
        acc += w as u64;
        if roll < acc {
            chosen_indices.push(idx);
            break;
        }
    }
    for &(idx, _) in &attempts {
        if !chosen_indices.contains(&idx) {
            chosen_indices.push(idx);
        }
    }

    let mut last_error_status = None;
    for &chosen_idx in &chosen_indices {
        let dep = &state.deployments[chosen_idx];

        let mut upstream_req = hyper::Request::builder()
            .method("POST")
            .uri(format!("{}/v1/messages", dep.config.base_url));

        if let Some(ref key) = dep.config.api_key {
            upstream_req = upstream_req.header("x-api-key", key);
        }
        if let Some(ct) = headers.get("content-type") {
            upstream_req = upstream_req.header("content-type", ct);
        }

        let upstream_req = match upstream_req.body(Body::from(body_bytes.clone())) {
            Ok(r) => r,
            Err(_) => continue,
        };

        let upstream_res = match state.client.request(upstream_req).await {
            Ok(r) => r,
            Err(_) => {
                dep.consecutive_failures.fetch_add(1, Ordering::Relaxed);
                last_error_status = Some(StatusCode::BAD_GATEWAY);
                continue;
            }
        };

        let status = upstream_res.status();

        if status.is_server_error() {
            let failures = dep.consecutive_failures.fetch_add(1, Ordering::Relaxed) + 1;
            if failures >= 2 {
                *dep.cooldown_until.write().await = Some(now + Duration::from_secs(10));
            }
            last_error_status = Some(StatusCode::BAD_GATEWAY);
            continue;
        }

        if status.is_client_error() {
            return Err(status);
        }

        if status.is_success() {
            dep.consecutive_failures.store(0, Ordering::Relaxed);
        }

        let mut builder = Response::builder().status(status);
        for (k, v) in upstream_res.headers() {
            builder = builder.header(k, v);
        }

        let body = Body::from_stream(PassthroughStream::new(upstream_res.into_body()));

        return builder
            .body(body)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR);
    }

    Err(last_error_status.unwrap_or(StatusCode::BAD_GATEWAY))
}

#[pin_project]
struct PassthroughStream {
    #[pin]
    inner: Incoming,
}

impl PassthroughStream {
    fn new(inner: Incoming) -> Self {
        Self { inner }
    }
}

impl futures::Stream for PassthroughStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        match futures::ready!(hyper::body::Body::poll_frame(this.inner, cx)) {
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    Poll::Ready(Some(Ok(data)))
                } else {
                    Poll::Ready(None)
                }
            }
            Some(Err(e)) => Poll::Ready(Some(Err(std::io::Error::other(e)))),
            None => Poll::Ready(None),
        }
    }
}
