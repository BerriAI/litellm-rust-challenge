//! Router core: shared state, per-deployment health, an outbound HTTP/1
//! keep-alive connection pool, and the per-connection serving loop.
//!
//! Routing, RPM, failover and cooldown semantics are ported verbatim from the
//! reqwest-core router (which passes all seven gate checks); only the transport
//! is different: a hand-rolled HTTP/1 client that byte-splices the response
//! body instead of going through reqwest/hyper.

use std::borrow::Cow;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use rustls::pki_types::ServerName;
use serde::Deserialize;
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

use crate::config::{Config, Deployment, RawDeployment};
use crate::http1::{self, Framing};
use crate::tls;

// End-to-end tests live in their own file but inside this module, so they can
// reach `assemble`, `Timeouts` and the private helpers without widening the
// crate's API for the sake of testing.
#[cfg(test)]
#[path = "proxy_tests.rs"]
mod tests;

/// Per-deployment RPM window length.
const RPM_WINDOW: Duration = Duration::from_secs(60);
/// How long a deployment is skipped after two consecutive failures.
const COOLDOWN: Duration = Duration::from_secs(10);
/// Consecutive failures that trigger a cooldown.
const COOLDOWN_THRESHOLD: u32 = 2;
/// Upstream connect + TLS handshake + request + response-head timeout (the
/// failover ceiling). The streaming body phase is intentionally not bounded in
/// total duration so long SSE streams flow; [`IDLE_TIMEOUT`] bounds its silence.
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum inter-byte SILENCE tolerated on either socket of a running stream.
///
/// This bounds silence, never total duration. A twenty-minute SSE response that
/// emits a token every few seconds is untouched; a stalled upstream, or a client
/// that stops reading, is reaped instead of pinning a task, a 4 KiB relay buffer
/// and two sockets forever. Without it the "5,000 streams at ~36 MiB" figure
/// quietly assumes every stream keeps progressing.
///
/// 120 s is deliberately generous: Anthropic's streaming API emits `ping` events
/// far inside that window, and the longest legitimate gap, a large prompt's
/// initial latency before the first token, is tens of seconds. The same value
/// doubles as the keep-alive idle timeout for an inbound connection sitting
/// between requests, which is ordinary HTTP server behaviour.
const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// Total wall-clock budget for receiving one complete inbound request (head plus
/// its `Content-Length` body) once that request's first byte has arrived.
///
/// An inter-byte bound alone does not stop slowloris: a client dribbling one byte
/// every 119 s never trips [`IDLE_TIMEOUT`], yet can hold a connection open for
/// days (`HEAD_CAP` bytes x `IDLE_TIMEOUT`). A request to this router is a small
/// JSON document that real clients put on the wire in one segment, so a total
/// bound on *receiving a request* costs nothing and closes the hole. Note the
/// asymmetry is deliberate: the *response* relay has no total bound at all,
/// because that is where multi-second SSE gaps legitimately live.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Idle connections kept per upstream origin (mirrors the reqwest-core cap).
const POOL_MAX_IDLE_PER_HOST: usize = 512;
/// The single reused relay buffer size, the whole per-stream heap floor.
const RELAY: usize = 4096;
/// Bounded cold-connect retries; a 5,000-way burst overruns the accept queue.
const CONNECT_ATTEMPTS: usize = 64;
/// Reject absurd request bodies rather than growing the buffer unbounded.
const MAX_BODY: usize = 16 * 1024 * 1024;

/// Socket deadlines. Held in [`AppState`] rather than read from the constants
/// directly so a test can prove the reaping behaviour in milliseconds instead of
/// waiting out a production-sized timeout.
pub struct Timeouts {
    /// Connect + TLS handshake + request write + response head.
    pub upstream: Duration,
    /// Inter-byte silence on a running stream, and inbound keep-alive idle.
    pub request_idle: Duration,
    /// Total budget to receive one whole inbound request once it has started.
    pub request_total: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            upstream: UPSTREAM_TIMEOUT,
            request_idle: IDLE_TIMEOUT,
            request_total: REQUEST_TIMEOUT,
        }
    }
}

/// An upstream connection: plaintext TCP, or the same socket wrapped in TLS for
/// an `https://` upstream.
///
/// An enum rather than `Box<dyn AsyncRead + AsyncWrite + ...>` so the plaintext
/// path, the only one the scored benchmark exercises, keeps static dispatch:
/// each relay read costs a two-way branch on a discriminant, not a vtable
/// indirection. The TLS variant is boxed because a `TlsStream` owns rustls'
/// record buffers and is orders of magnitude larger than a `TcpStream`; inlining
/// it would make every pooled *plaintext* connection that big too.
///
/// Everything above this type, framing, chunk decoding, the splice loop, sees
/// only decrypted bytes and needed no change for TLS.
enum Upstream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for Upstream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Upstream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Upstream::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Upstream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Upstream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Upstream::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Upstream::Plain(s) => Pin::new(s).poll_flush(cx),
            Upstream::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Upstream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Upstream::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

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
    /// Idle keep-alive connections, one bucket per deployment index. A
    /// per-deployment mutex keeps the hot path off a single global pool lock.
    pool: Box<[Mutex<Vec<Upstream>>]>,
    /// The shared TLS client config, built once at startup and only when some
    /// deployment is `https://`. `None` on an all-plaintext deployment set, so
    /// the scored path never allocates a root store or a rustls session cache.
    tls: Option<TlsConnector>,
    timeouts: Timeouts,
}

/// Lock a std mutex, recovering the guard if a previous holder panicked while
/// holding it. Every critical section here never awaits, so a poisoned lock
/// carries no torn invariant worth propagating as a panic.
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl AppState {
    fn guard(&self, index: usize) -> MutexGuard<'_, Health> {
        lock(&self.health[index])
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

    fn pool_get(&self, index: usize) -> Option<Upstream> {
        lock(&self.pool[index]).pop()
    }

    fn pool_put(&self, index: usize, conn: Upstream) {
        let mut idle = lock(&self.pool[index]);
        if idle.len() < POOL_MAX_IDLE_PER_HOST {
            idle.push(conn);
        }
        // Otherwise drop `conn`, closing it.
    }
}

/// Build shared state from parsed config.
///
/// The TLS client config is built here, once, and only if the deployment set
/// actually contains an `https://` upstream.
pub fn build_state(raw: Vec<RawDeployment>) -> Result<Arc<AppState>> {
    let config = Config::from_raw(raw)?;
    let tls = if config.needs_tls() {
        Some(tls::connector(tls::web_pki_roots())?)
    } else {
        None
    };
    Ok(assemble(config, tls, Timeouts::default()))
}

/// Shared assembly for [`build_state`]. Tests call this directly to inject a
/// throwaway test CA and millisecond deadlines; production always goes through
/// [`build_state`], so there is no test-only branch on the request path.
fn assemble(config: Config, tls: Option<TlsConnector>, timeouts: Timeouts) -> Arc<AppState> {
    let n = config.deployments.len();
    let health = (0..n)
        .map(|_| Mutex::new(Health::new()))
        .collect::<Box<[_]>>();
    let pool = (0..n)
        .map(|_| Mutex::new(Vec::new()))
        .collect::<Box<[_]>>();
    Arc::new(AppState {
        config,
        health,
        pool,
        tls,
        timeouts,
    })
}

/// The only client-facing fields the router reads; the body is forwarded as-is.
#[derive(Deserialize, Default)]
struct Meta<'a> {
    #[serde(borrow)]
    model: Option<Cow<'a, str>>,
    stream: Option<bool>,
}

/// Outcome of one deployment attempt.
enum Attempt {
    /// A final response was written to the client. `reusable` is whether the
    /// inbound connection may serve another request.
    Final { reusable: bool },
    /// Upstream returned 5xx (nothing written to the client); fail over.
    ServerError(u16),
    /// Connect/timeout/transport error before commit; fail over.
    ConnError,
}

/// Serve a single accepted client connection, looping while keep-alive holds.
pub async fn handle_client(state: Arc<AppState>, mut client: TcpStream) {
    client.set_nodelay(true).ok();
    // These three buffers are allocated once per connection and reused for every
    // keep-alive request, so the steady-state per-stream heap is ~one relay buffer.
    let mut inbuf: Vec<u8> = Vec::with_capacity(512);
    let mut rbuf: Vec<u8> = vec![0u8; RELAY];
    let mut reqbuf: Vec<u8> = Vec::with_capacity(256);
    while let Ok(true) = serve_one(&state, &mut client, &mut inbuf, &mut rbuf, &mut reqbuf).await {}
    let _ = client.shutdown().await;
}

/// Read, route, and answer one request. Returns whether the connection may be
/// kept alive for another request.
async fn serve_one(
    state: &AppState,
    client: &mut TcpStream,
    inbuf: &mut Vec<u8>,
    rbuf: &mut Vec<u8>,
    reqbuf: &mut Vec<u8>,
) -> Result<bool> {
    let idle = state.timeouts.request_idle;
    // A request that has not started yet is just an idle keep-alive socket, so it
    // is bounded by `idle` alone. From its first byte onward the whole head+body
    // must land inside `request_total`, which is what actually kills slowloris.
    let mut deadline = if inbuf.is_empty() {
        None
    } else {
        Some(Instant::now() + state.timeouts.request_total)
    };

    // ---- Read the request head (grow 512B at a time up to HEAD_CAP). ----
    let head = loop {
        if let Some(h) = http1::parse_request_head(inbuf)? {
            break h;
        }
        if inbuf.len() >= http1::HEAD_CAP {
            write_all_flush(
                client,
                &http1::simple_response(
                    431,
                    "Request Header Fields Too Large",
                    "request header too large",
                    false,
                ),
                idle,
            )
            .await?;
            return Ok(false);
        }
        match fill_bounded(client, inbuf, 512, idle, deadline).await? {
            // Clean close (idle keep-alive) or a truncated head, either way, done.
            Filled::Eof => return Ok(false),
            Filled::Expired => return expire(client, deadline.is_some(), idle).await,
            Filled::Data => {
                if deadline.is_none() {
                    deadline = Some(Instant::now() + state.timeouts.request_total);
                }
            }
        }
    };

    let head_len = head.head_len;

    // ---- Reject a chunked (or otherwise transfer-encoded) request body. ----
    // Framing such a request as a 0-length body would leave its body bytes in
    // `inbuf` to be parsed as the *next* request on this keep-alive connection,
    // textbook request smuggling. We do not implement chunked request bodies and
    // rejecting is the honest answer: real Anthropic clients send Content-Length.
    // The connection is closed because we cannot know where this body ends.
    if head.transfer_encoding {
        write_all_flush(
            client,
            &http1::simple_response(
                400,
                "Bad Request",
                "chunked request bodies are not supported; send Content-Length",
                false,
            ),
            idle,
        )
        .await?;
        return Ok(false);
    }

    // ---- Reject an unframeable Content-Length. ----
    // More than one Content-Length field with differing values, or a value that
    // is not a valid non-negative integer (RFC 7230 §3.3.3). Framing such a
    // request would mean guessing where its body ends; the undeclared bytes
    // would then be parsed as the next request on this keep-alive connection,
    // the same request-smuggling desync the Transfer-Encoding reject closes. We
    // answer 400 and close, and never forward it upstream.
    if head.bad_content_length {
        write_all_flush(
            client,
            &http1::simple_response(
                400,
                "Bad Request",
                "invalid or conflicting Content-Length",
                false,
            ),
            idle,
        )
        .await?;
        return Ok(false);
    }

    if head.content_length > MAX_BODY {
        write_all_flush(
            client,
            &http1::simple_response(413, "Payload Too Large", "request body too large", false),
            idle,
        )
        .await?;
        return Ok(false);
    }

    // ---- Method/path gate (hoisted ABOVE the body read). ----
    // A wrong-path/wrong-method request is answered 404/405 + Connection: close
    // and its socket is torn down, so any body bytes are discarded with the
    // connection, there is nothing to smuggle onto a reused connection. Rejecting
    // here means we never buffer a body we are about to throw away. The order
    // relative to the framing rejects above (Transfer-Encoding, bad
    // Content-Length, 413) is preserved, so every request keeps its exact prior
    // status; the scored path is a valid POST to /v1/messages and passes both
    // gates as a no-op, reaching the body read exactly as before.
    if !head.is_messages_path {
        write_all_flush(
            client,
            &http1::simple_response(404, "Not Found", "not found", false),
            idle,
        )
        .await?;
        return Ok(false);
    }
    if !head.is_post {
        write_all_flush(
            client,
            &http1::simple_response(405, "Method Not Allowed", "method not allowed", false),
            idle,
        )
        .await?;
        return Ok(false);
    }

    let want = head_len + head.content_length;

    // ---- Read the request body by Content-Length. ----
    while inbuf.len() < want {
        match fill_bounded(client, inbuf, 8192, idle, deadline).await? {
            Filled::Eof => return Ok(false), // truncated body
            Filled::Expired => return expire(client, true, idle).await,
            Filled::Data => {}
        }
    }

    let keep_alive = head.keep_alive;

    // ---- Parse just `model`/`stream`; the body is forwarded verbatim. ----
    let (route_opt, streaming) = {
        let body = &inbuf[head_len..want];
        let meta: Meta = serde_json::from_slice(body).unwrap_or_default();
        let streaming = meta.stream.unwrap_or(false);
        (state.config.route(meta.model.as_deref()), streaming)
    };

    let reusable = match route_opt {
        None => {
            write_all_flush(
                client,
                &http1::simple_response(
                    400,
                    "Bad Request",
                    "no deployment matches the requested model",
                    keep_alive,
                ),
                idle,
            )
            .await?;
            keep_alive
        }
        Some(route) => {
            let (candidates, start) = (route.candidates(), route.next_start());
            dispatch(
                state, candidates, start, head_len, want, &head, streaming, keep_alive, client,
                rbuf, reqbuf, inbuf,
            )
            .await?
        }
    };

    // Preserve any pipelined bytes that arrived past this request.
    inbuf.drain(0..want);
    Ok(reusable)
}

/// Weighted failover across candidate deployments (ported from proxy.rs).
// Per-request scratch buffers + state threaded through this routing+relay call, packing
// them into a struct only adds lifetime/borrow noise, no real benefit; arg count is deliberate.
#[allow(clippy::too_many_arguments)]
async fn dispatch(
    state: &AppState,
    candidates: &[usize],
    start: usize,
    head_len: usize,
    want: usize,
    head: &http1::RequestHead,
    streaming: bool,
    keep_alive: bool,
    client: &mut TcpStream,
    rbuf: &mut Vec<u8>,
    reqbuf: &mut Vec<u8>,
    inbuf: &[u8],
) -> Result<bool> {
    let count = candidates.len();
    let mut dispatched = false;
    let mut last_failure = 502u16;

    for step in 0..count {
        let index = candidates[(start + step) % count];
        if !state.reserve(index) {
            continue;
        }
        dispatched = true;
        let dep = &state.config.deployments[index];
        let body = &inbuf[head_len..want];
        match send_and_relay(
            state, index, dep, body, head, streaming, keep_alive, client, rbuf, reqbuf,
        )
        .await
        {
            Attempt::Final { reusable } => return Ok(reusable),
            Attempt::ServerError(status) => last_failure = status,
            Attempt::ConnError => last_failure = 502,
        }
    }

    let (code, reason, msg) = if dispatched {
        (
            last_failure,
            reason_for(last_failure),
            "all eligible deployments failed",
        )
    } else {
        (
            503,
            "Service Unavailable",
            "no eligible deployment available",
        )
    };
    write_all_flush(
        client,
        &http1::simple_response(code, reason, msg, keep_alive),
        state.timeouts.request_idle,
    )
    .await?;
    Ok(keep_alive)
}

/// One deployment attempt: obtain a connection, send the request, read the
/// response head, and, for a committed (2xx/terminal) response, splice the
/// body to the client. Records health exactly like the reqwest-core router:
/// success on 2xx, failure on 5xx and on connect/timeout errors, nothing on a
/// terminal 4xx.
// Per-request scratch buffers + state threaded through this one upstream attempt, packing
// them into a struct only adds lifetime/borrow noise, no real benefit; arg count is deliberate.
#[allow(clippy::too_many_arguments)]
async fn send_and_relay(
    state: &AppState,
    index: usize,
    dep: &Deployment,
    body: &[u8],
    head: &http1::RequestHead,
    streaming: bool,
    keep_alive: bool,
    client: &mut TcpStream,
    rbuf: &mut Vec<u8>,
    reqbuf: &mut Vec<u8>,
) -> Attempt {
    let opened = match timeout(
        state.timeouts.upstream,
        connect_send_head(state, index, dep, body, head, reqbuf, rbuf),
    )
    .await
    {
        Ok(Ok(v)) => v,
        Ok(Err(_)) | Err(_) => {
            state.record_failure(index);
            return Attempt::ConnError;
        }
    };
    let (mut up, head_len, filled) = opened;

    let info = match http1::analyze_response(&rbuf[..head_len]) {
        Ok(i) => i,
        Err(_) => {
            state.record_failure(index);
            return Attempt::ConnError;
        }
    };
    let status = info.status;

    if (500..600).contains(&status) {
        state.record_failure(index);
        // Discard `up` (don't pool a connection whose body we won't drain).
        return Attempt::ServerError(status);
    }
    if (200..300).contains(&status) {
        state.record_success(index);
    }
    // Terminal (4xx/3xx): forward as-is, no health change.

    match relay_to_client(
        client,
        &mut up,
        rbuf,
        head_len,
        filled,
        info,
        streaming,
        keep_alive,
        state.timeouts.request_idle,
    )
    .await
    {
        Ok(outcome) => {
            if outcome.upstream_poolable {
                state.pool_put(index, up);
            }
            Attempt::Final {
                reusable: outcome.inbound_reusable,
            }
        }
        // Already committed to the client; a mid-stream error can't fail over.
        Err(_) => Attempt::Final { reusable: false },
    }
}

struct RelayOutcome {
    inbound_reusable: bool,
    upstream_poolable: bool,
}

/// Splice the upstream response body to the client verbatim, tracking framing to
/// find the exact end of body. Forwards the first bytes immediately (TTFT).
///
/// `idle` bounds inter-byte SILENCE on both sockets, never the total duration of
/// the stream: an SSE response may take as long as it likes provided it keeps
/// making progress, but a stalled upstream (or a client that stops draining) is
/// reaped rather than holding this task, its relay buffer and two sockets open
/// indefinitely.
// Per-request scratch buffers + state threaded through this byte-splice loop, packing them
// into a struct only adds lifetime/borrow noise, no real benefit; arg count is deliberate.
#[allow(clippy::too_many_arguments)]
async fn relay_to_client(
    client: &mut TcpStream,
    up: &mut Upstream,
    rbuf: &mut [u8],
    head_len: usize,
    filled: usize,
    info: http1::ResponseInfo,
    streaming: bool,
    keep_alive: bool,
    idle: Duration,
) -> Result<RelayOutcome> {
    let is_close_framing = matches!(info.framing, Framing::Close);
    // If the body ends only at EOF, the client can't be told keep-alive.
    let client_ka = keep_alive && !is_close_framing;
    let upstream_ka = info.upstream_keep_alive;
    let mut framing = info.framing;

    // Rewrite the head and coalesce it with whatever body bytes already arrived
    // with it into a single write, so the client's first-byte segment carries the
    // head (and often the whole small response) in one shot.
    let mut head_bytes = http1::build_client_head(&rbuf[..head_len], client_ka, streaming)?;
    let mut done = false;
    let mut leftover = 0usize;
    {
        let feed = framing.feed(&rbuf[head_len..filled])?;
        if feed.consumed > 0 {
            head_bytes.extend_from_slice(&rbuf[head_len..head_len + feed.consumed]);
        }
        if feed.done {
            done = true;
            leftover = (filled - head_len) - feed.consumed;
        }
    }
    write_all_flush(client, &head_bytes, idle).await?;
    drop(head_bytes);

    // Relay the rest, forwarding each read immediately.
    while !done {
        let n = match timeout(idle, up.read(rbuf)).await {
            Ok(r) => r?,
            Err(_) => return Err(anyhow!("upstream sent no byte for {idle:?} mid-body")),
        };
        if n == 0 {
            if framing.eof_is_clean() {
                done = true;
                break;
            }
            return Err(anyhow!("upstream closed mid-body (truncated response)"));
        }
        let feed = framing.feed(&rbuf[..n])?;
        if feed.consumed > 0 {
            write_all_flush(client, &rbuf[..feed.consumed], idle).await?;
        }
        if feed.done {
            done = true;
            leftover = n - feed.consumed;
            break;
        }
    }

    Ok(RelayOutcome {
        // Extra bytes past the body would be a pipelined next response; don't
        // trust such a connection for reuse.
        upstream_poolable: upstream_ka && done && leftover == 0,
        inbound_reusable: client_ka && done,
    })
}

/// Obtain an upstream connection (reusing a pooled one when possible), send the
/// request, and read the response head into `rbuf`. Returns `(conn, head_len,
/// filled)`. Handles the keep-alive race: a pooled connection that the upstream
/// silently closed is retried once on a fresh connection (safe, the request
/// was never received).
async fn connect_send_head(
    state: &AppState,
    index: usize,
    dep: &Deployment,
    body: &[u8],
    head: &http1::RequestHead,
    reqbuf: &mut Vec<u8>,
    rbuf: &mut Vec<u8>,
) -> Result<(Upstream, usize, usize)> {
    // Build the entire request (head + body) into one buffer so it goes out in a
    // single write/segment; the upstream then reads the whole request in one shot.
    build_request(reqbuf, dep, head, body);

    // First try a pooled keep-alive connection. A silently-closed idle
    // connection is retried on a fresh one (the request was never received).
    if let Some(mut up) = state.pool_get(index) {
        match try_reused(&mut up, reqbuf, rbuf).await {
            Reused::Ok(head_len, filled) => return Ok((up, head_len, filled)),
            Reused::Stale => { /* fall through to a fresh connection */ }
            Reused::Hard => return Err(anyhow!("reused upstream connection failed mid-response")),
        }
    }

    // Fresh connection, with a bounded retry that covers both a failed connect
    // and a connection the upstream reset *before sending any response byte*.
    // A 5,000-way cold-connect burst overruns the upstream accept queue, which
    // (with tcp_abort_on_overflow) shows up as connect errors or an immediate
    // reset on the first read; no response was produced, so retrying is safe and
    // avoids a spurious failover + cooldown. Any *partial* response is a genuine
    // error and is surfaced so the caller fails over.
    let mut last = anyhow!("upstream {} unavailable", dep.addr);
    for attempt in 0..CONNECT_ATTEMPTS {
        match TcpStream::connect(dep.addr).await {
            Ok(sock) => {
                sock.set_nodelay(true).ok();
                // For an https:// deployment, wrap the socket in TLS before a
                // single application byte moves. The whole of `connect_send_head`
                // (and therefore this handshake) runs inside the caller's
                // `timeouts.upstream` budget.
                let mut up = handshake(state, dep, sock).await?;
                if let Err(e) = send_request(&mut up, reqbuf).await {
                    last = anyhow!("send upstream: {e}");
                } else {
                    match read_response_head(&mut up, rbuf).await {
                        Ok((head_len, filled)) => return Ok((up, head_len, filled)),
                        Err(ReadHeadErr::ResetBeforeResponse) => {
                            last = anyhow!("upstream reset before responding");
                        }
                        Err(ReadHeadErr::Other(reason)) => {
                            return Err(anyhow!("read upstream head: {reason}"));
                        }
                    }
                }
            }
            Err(e) => last = anyhow!("connect {}: {e}", dep.addr),
        }
        let backoff = (2 * (attempt as u64 + 1)).min(25);
        tokio::time::sleep(Duration::from_millis(backoff)).await;
    }
    Err(last)
}

/// Wrap a freshly connected socket in TLS when the deployment is `https://`,
/// otherwise hand it back as plaintext.
///
/// A handshake failure, untrusted certificate, hostname mismatch, protocol
/// error, is permanent for this deployment, so it is surfaced immediately
/// instead of being fed back into the cold-connect retry loop, which exists only
/// to absorb a 5,000-way burst overrunning the upstream accept queue. The caller
/// records the failure and fails over to the next deployment.
async fn handshake(state: &AppState, dep: &Deployment, sock: TcpStream) -> Result<Upstream> {
    let Some(name) = dep.tls_name.clone() else {
        return Ok(Upstream::Plain(sock));
    };
    let connector = state
        .tls
        .as_ref()
        .ok_or_else(|| anyhow!("no TLS client config built for https upstream {}", dep.host))?
        .clone();
    // Box the handshake rather than awaiting it inline. rustls' `ClientConnection`
    // lives *inside* the tokio-rustls handshake future, so an inline await would
    // add its whole size to the `handle_client` task future, for every task,
    // including the 5,000 plaintext ones that never touch TLS. Measured: inlining
    // it grew the per-task future from 1176 to 2216 bytes, i.e. ~5 MB of the
    // 5,000-stream soak's RSS. One heap allocation per TLS handshake is free next
    // to the handshake itself.
    Box::pin(tls_handshake(connector, name, sock, &dep.host)).await
}

/// The TLS half of [`handshake`], kept in its own `async fn` so its (large)
/// state machine can be boxed instead of inlined into every serving task.
async fn tls_handshake(
    connector: TlsConnector,
    name: ServerName<'static>,
    sock: TcpStream,
    host: &str,
) -> Result<Upstream> {
    let stream = connector
        .connect(name, sock)
        .await
        .map_err(|e| anyhow!("TLS handshake with {host}: {e}"))?;
    Ok(Upstream::Tls(Box::new(stream)))
}

enum Reused {
    Ok(usize, usize),
    /// Definitely safe to retry on a fresh connection: the request bytes were
    /// never accepted (write failed, or EOF before any response byte).
    Stale,
    /// Upstream produced a partial/garbled response after (maybe) reading the
    /// request; do not silently re-send.
    Hard,
}

async fn try_reused(up: &mut Upstream, reqbuf: &[u8], rbuf: &mut Vec<u8>) -> Reused {
    if send_request(up, reqbuf).await.is_err() {
        return Reused::Stale;
    }
    match read_response_head(up, rbuf).await {
        Ok((head_len, filled)) => Reused::Ok(head_len, filled),
        Err(ReadHeadErr::ResetBeforeResponse) => Reused::Stale,
        Err(_) => Reused::Hard,
    }
}

async fn send_request(up: &mut Upstream, reqbuf: &[u8]) -> io::Result<()> {
    up.write_all(reqbuf).await?;
    up.flush().await?;
    Ok(())
}

#[derive(Debug)]
enum ReadHeadErr {
    /// EOF or reset before any response byte arrived, the request was never
    /// answered, so a retry on a fresh connection is safe.
    ResetBeforeResponse,
    /// Anything else: a partial/garbled head, a parse error, or a head that
    /// grew past the cap. Callers only ever distinguish `ResetBeforeResponse`
    /// from everything else, so one variant with a reason covers the rest.
    Other(&'static str),
}

/// Read into `rbuf` until a complete response head is parsed. Returns
/// `(head_len, bytes_filled)` where `filled >= head_len` (any surplus is the
/// first body bytes).
async fn read_response_head(
    up: &mut Upstream,
    rbuf: &mut Vec<u8>,
) -> std::result::Result<(usize, usize), ReadHeadErr> {
    let mut filled = 0usize;
    loop {
        {
            let mut headers = [httparse::EMPTY_HEADER; http1::MAX_HEADERS];
            let mut resp = httparse::Response::new(&mut headers);
            match resp.parse(&rbuf[..filled]) {
                Ok(httparse::Status::Complete(n)) => return Ok((n, filled)),
                Ok(httparse::Status::Partial) => {}
                Err(_) => return Err(ReadHeadErr::Other("malformed response head")),
            }
        }
        if filled == rbuf.len() {
            if rbuf.len() >= http1::HEAD_CAP {
                return Err(ReadHeadErr::Other("response head too large"));
            }
            let new_len = (rbuf.len() * 2).min(http1::HEAD_CAP);
            rbuf.resize(new_len, 0);
        }
        match up.read(&mut rbuf[filled..]).await {
            Ok(0) => {
                return Err(if filled == 0 {
                    ReadHeadErr::ResetBeforeResponse
                } else {
                    ReadHeadErr::Other("connection closed mid-head")
                });
            }
            Ok(n) => filled += n,
            Err(_) => {
                return Err(if filled == 0 {
                    ReadHeadErr::ResetBeforeResponse
                } else {
                    ReadHeadErr::Other("io error reading response head")
                });
            }
        }
    }
}

/// Build the full outbound request (head + body) into `reqbuf` (reused each
/// request). Mirrors the reqwest-core forwarding: fixed `Content-Type:
/// application/json`, the configured `x-api-key`, and any
/// `anthropic-version`/`anthropic-beta` passed by the client.
fn build_request(reqbuf: &mut Vec<u8>, dep: &Deployment, head: &http1::RequestHead, body: &[u8]) {
    reqbuf.clear();
    reqbuf.extend_from_slice(b"POST ");
    reqbuf.extend_from_slice(dep.path.as_bytes());
    reqbuf.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    reqbuf.extend_from_slice(dep.host.as_bytes());
    reqbuf.extend_from_slice(b"\r\nContent-Type: application/json\r\nContent-Length: ");
    http1::push_u64(reqbuf, body.len() as u64);
    reqbuf.extend_from_slice(b"\r\n");
    if let Some(key) = &dep.api_key {
        reqbuf.extend_from_slice(b"x-api-key: ");
        reqbuf.extend_from_slice(key);
        reqbuf.extend_from_slice(b"\r\n");
    }
    if let Some(v) = &head.anthropic_version {
        reqbuf.extend_from_slice(b"anthropic-version: ");
        reqbuf.extend_from_slice(v);
        reqbuf.extend_from_slice(b"\r\n");
    }
    if let Some(b) = &head.anthropic_beta {
        reqbuf.extend_from_slice(b"anthropic-beta: ");
        reqbuf.extend_from_slice(b);
        reqbuf.extend_from_slice(b"\r\n");
    }
    reqbuf.extend_from_slice(b"Connection: keep-alive\r\n\r\n");
    reqbuf.extend_from_slice(body);
}

/// How one bounded inbound read ended.
enum Filled {
    /// At least one byte arrived and was appended to the buffer.
    Data,
    /// The peer closed cleanly.
    Eof,
    /// The deadline (or, before a request has started, the idle bound) expired.
    Expired,
}

/// Read more bytes from `client` into `buf`, growing by `chunk`.
///
/// Bounded two ways: `deadline` is an absolute cap on finishing the request now
/// in flight, and `idle` covers the case where no request has started yet (an
/// idle keep-alive socket). `buf` is always truncated back to exactly the bytes
/// that arrived, including when the read is cancelled by the timeout, otherwise
/// a cancelled read would leave zero padding behind in the request buffer.
async fn fill_bounded(
    client: &mut TcpStream,
    buf: &mut Vec<u8>,
    chunk: usize,
    idle: Duration,
    deadline: Option<Instant>,
) -> io::Result<Filled> {
    let old = buf.len();
    buf.resize(old + chunk, 0);
    let read = client.read(&mut buf[old..]);
    let dur = deadline
        .map(|at| at.saturating_duration_since(Instant::now()))
        .unwrap_or(idle);
    let outcome = timeout(dur, read).await;
    match outcome {
        Ok(Ok(n)) => {
            buf.truncate(old + n);
            Ok(if n == 0 { Filled::Eof } else { Filled::Data })
        }
        Ok(Err(e)) => {
            buf.truncate(old);
            Err(e)
        }
        Err(_) => {
            buf.truncate(old);
            Ok(Filled::Expired)
        }
    }
}

/// A read bound expired. If the client had already started a request, tell it so
/// with a 408; if the socket was merely an idle keep-alive one there is no
/// request to answer, so close in silence. Either way this connection is done.
async fn expire(client: &mut TcpStream, in_flight: bool, idle: Duration) -> Result<bool> {
    if in_flight {
        write_all_flush(
            client,
            &http1::simple_response(408, "Request Timeout", "request timed out", false),
            idle,
        )
        .await?;
    }
    Ok(false)
}

/// Write and flush `bytes` to the client, bounded by `idle`.
///
/// This bounds *silence*, not throughput: `write_all` only blocks once the socket
/// send buffer is full, i.e. when the client has stopped draining altogether. A
/// slow-but-progressing consumer drains faster than `idle` and is never cut off.
async fn write_all_flush(client: &mut TcpStream, bytes: &[u8], idle: Duration) -> Result<()> {
    let write = async {
        client.write_all(bytes).await?;
        client.flush().await
    };
    match timeout(idle, write).await {
        Ok(r) => Ok(r?),
        Err(_) => Err(anyhow!(
            "client accepted no byte for {idle:?} while receiving {} bytes",
            bytes.len()
        )),
    }
}

fn reason_for(code: u16) -> &'static str {
    match code {
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Error",
    }
}
