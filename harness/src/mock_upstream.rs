use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
    Router,
};
use clap::Parser;
use futures_util::stream;
use rand::Rng;
use serde::Deserialize;
use std::{path::PathBuf, time::Duration};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 9101)]
    port: u16,
    #[arg(long)]
    profile: PathBuf,
    #[arg(long, default_value = "mock")]
    name: String,
}
#[derive(Clone, Deserialize)]
struct Profile {
    ttft_ms: u64,
    inter_token_ms: u64,
    jitter_ms: u64,
    error_rate: f64,
    tokens: usize,
    #[serde(default)]
    timeout_ms: Option<u64>,
}
#[derive(Clone)]
struct App(Profile, String);

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let profile: Profile = serde_json::from_slice(&tokio::fs::read(args.profile).await?)?;
    let app = Router::new()
        .route("/v1/messages", post(messages))
        .with_state(App(profile, args.name));
    axum::serve(
        tokio::net::TcpListener::bind(("127.0.0.1", args.port)).await?,
        app,
    )
    .await?;
    Ok(())
}
async fn messages(State(App(profile, name)): State<App>, _body: Bytes) -> Response {
    if rand::rng().random::<f64>() < profile.error_rate {
        return (StatusCode::SERVICE_UNAVAILABLE, "injected upstream failure").into_response();
    }
    let jitter = |max: u64| {
        if max == 0 {
            0
        } else {
            rand::rng().random_range(0..=max)
        }
    };
    tokio::time::sleep(Duration::from_millis(
        profile.ttft_ms + jitter(profile.jitter_ms),
    ))
    .await;
    let mut events = vec![
        format!("event: message_start\ndata: {{\"type\":\"message_start\",\"message\":{{\"id\":\"msg_{name}\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-3-5-sonnet\",\"stop_reason\":null,\"usage\":{{\"input_tokens\":1,\"output_tokens\":0}}}}}}\n\n"),
        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n".to_owned(),
    ];
    for i in 0..profile.tokens {
        events.push(format!("event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\" token{i}\"}}}}\n\n"));
    }
    events.extend([
        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n".to_owned(),
        "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\",\"stop_sequence\":null},\"usage\":{\"output_tokens\":8}}\n\n".to_owned(),
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n".to_owned(),
    ]);
    if let Some(timeout_ms) = profile.timeout_ms {
        tokio::time::sleep(Duration::from_millis(timeout_ms)).await;
    }
    let interval = profile.inter_token_ms;
    let jitter_ms = profile.jitter_ms;
    let body = Body::from_stream(stream::unfold(
        (events, 0usize, interval, jitter_ms),
        |(events, index, interval, jitter_ms)| async move {
            if index >= events.len() {
                return None;
            }
            if (2..events.len().saturating_sub(2)).contains(&index) {
                let extra = if jitter_ms == 0 {
                    0
                } else {
                    rand::rng().random_range(0..=jitter_ms)
                };
                tokio::time::sleep(Duration::from_millis(interval + extra)).await;
            }
            Some((
                Ok::<_, std::convert::Infallible>(Bytes::from(events[index].clone())),
                (events, index + 1, interval, jitter_ms),
            ))
        },
    ));
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(body)
        .unwrap()
}
