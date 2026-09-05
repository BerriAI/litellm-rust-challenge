//! HTTP surface: shared state, per-deployment health, and the `/v1/messages`
//! handler that selects a deployment, forwards the request, and streams the
//! upstream response back unchanged.

use std::borrow::Cow;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use futures_util::StreamExt;
use reqwest::Client;
use serde::Deserialize;

use crate::config::{Config, RawDeployment};

/// Per-deployment RPM window length.
const RPM_WINDOW: Duration = Duration::from_secs(60);
/// How long a deployment is skipped after two consecutive failures.
const COOLDOWN: Duration = Duration::from_secs(10);
/// Consecutive failures that trigger a cooldown.
const COOLDOWN_THRESHOLD: u32 = 2;
/// Upstream request timeout (also the connect timeout ceiling).
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
/// Idle connections kept per upstream host.
const POOL_IDLE_PER_HOST: usize = 512;

/// Mutable health for one deployment. Guarded by a per-deployment mutex; the
/// critical section never awaits, so a std mutex is appropriate.
struct Health {
    window_start: Instant,
    used: u32,
    consecutive_failures: u32,
    cooldown_until: Option<Instant>,
}

impl Health {
    fn new() -> Self {
        Self {
            window_start: Instant::now(),
            used: 0,
            consecutive_failures: 0,
            cooldown_until: None,
        }
    }
}

pub struct AppState {
    config: Config,
    health: Box<[Mutex<Health>]>,
    client: Client,
}

impl AppState {
    fn guard(&self, index: usize) -> MutexGuard<'_, Health> {
        self.health[index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Increment-first RPM reservation. Returns `false` (skip this deployment,
    /// try the next) when it is cooling down or has exhausted its window quota.
    /// A reserved slot is never refunded, including on a later dispatch failure.
    fn reserve(&self, index: usize) -> bool {
        let rpm = self.config.deployments[index].rpm;
        let mut health = self.guard(index);
        let now = Instant::now();
        if let Some(until) = health.cooldown_until {
            if until > now {
                return false;
            }
            health.cooldown_until = None;
        }
        if now.duration_since(health.window_start) >= RPM_WINDOW {
            health.window_start = now;
            health.used = 0;
        }
        if health.used >= rpm {
            return false;
        }
        health.used += 1;
        true
    }

    fn record_success(&self, index: usize) {
        let mut health = self.guard(index);
        health.consecutive_failures = 0;
        health.cooldown_until = None;
    }

    fn record_failure(&self, index: usize) {
        let mut health = self.guard(index);
        health.consecutive_failures += 1;
        if health.consecutive_failures >= COOLDOWN_THRESHOLD {
            health.cooldown_until = Some(Instant::now() + COOLDOWN);
            health.consecutive_failures = 0;
        }
    }
}

/// Build shared state from parsed config.
pub fn build_state(raw: Vec<RawDeployment>) -> anyhow::Result<Arc<AppState>> {
    let config = Config::from_raw(raw)?;
    let health = (0..config.deployments.len())
        .map(|_| Mutex::new(Health::new()))
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let client = Client::builder()
        .pool_max_idle_per_host(POOL_IDLE_PER_HOST)
        .tcp_nodelay(true)
        .connect_timeout(UPSTREAM_TIMEOUT)
        .timeout(UPSTREAM_TIMEOUT)
        .build()?;
    Ok(Arc::new(AppState {
        config,
        health,
        client,
    }))
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/v1/messages", post(messages))
        .with_state(state)
}

/// The only client-facing field we read: everything else is forwarded verbatim.
#[derive(Deserialize, Default)]
struct RequestMeta<'a> {
    #[serde(default, borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(default)]
    stream: Option<bool>,
}

async fn messages(State(app): State<Arc<AppState>>, headers: HeaderMap, body: Bytes) -> Response {
    // Parse the body exactly once to read `model` and `stream`; the original
    // bytes are then forwarded unchanged.
    let meta: RequestMeta = serde_json::from_slice(&body).unwrap_or_default();
    let streaming = meta.stream.unwrap_or(false);
    let Some(route) = app.config.route(meta.model.as_deref()) else {
        return (
            StatusCode::BAD_REQUEST,
            "no deployment matches the requested model",
        )
            .into_response();
    };

    let candidates = route.candidates();
    let count = candidates.len();
    let start = route.next_start();

    let mut dispatched = false;
    let mut last_failure = StatusCode::BAD_GATEWAY;

    for step in 0..count {
        let index = candidates[(start + step) % count];
        if !app.reserve(index) {
            continue;
        }
        dispatched = true;

        let deployment = &app.config.deployments[index];
        let mut request = app
            .client
            .post(&deployment.messages_url)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body.clone());
        if let Some(api_key) = &deployment.api_key {
            request = request.header("x-api-key", api_key.clone());
        }
        for name in ["anthropic-version", "anthropic-beta"] {
            if let Some(value) = headers.get(name) {
                request = request.header(name, value);
            }
        }

        match request.send().await {
            Ok(response) if response.status().is_success() => {
                app.record_success(index);
                return forward(response, streaming);
            }
            Ok(response) if response.status().is_server_error() => {
                // 5xx: count the failure and fail over to the next deployment.
                app.record_failure(index);
                last_failure = to_status(response.status());
            }
            // 4xx (and any non-5xx, non-2xx) is a final answer: return it as-is
            // with no retry and without touching the failure counter.
            Ok(response) => return forward(response, streaming),
            Err(_) => {
                // Timeout or connection error: treat as a failure and fail over.
                app.record_failure(index);
                last_failure = StatusCode::BAD_GATEWAY;
            }
        }
    }

    if dispatched {
        (last_failure, "all eligible deployments failed").into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "no eligible deployment available",
        )
            .into_response()
    }
}

/// Stream the upstream response to the client without buffering it, preserving
/// the status and content-type.
fn forward(response: reqwest::Response, streaming: bool) -> Response {
    let status = to_status(response.status());
    let content_type = response.headers().get(header::CONTENT_TYPE).cloned();
    let body = Body::from_stream(
        response
            .bytes_stream()
            .map(|chunk| chunk.map_err(std::io::Error::other)),
    );

    let mut builder = Response::builder().status(status);
    match content_type {
        Some(value) => builder = builder.header(header::CONTENT_TYPE, value),
        None if streaming => builder = builder.header(header::CONTENT_TYPE, "text/event-stream"),
        None => {}
    }
    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn to_status(status: reqwest::StatusCode) -> StatusCode {
    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY)
}
