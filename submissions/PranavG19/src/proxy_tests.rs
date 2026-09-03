//! End-to-end tests for the serve path: real sockets, a real rustls upstream, a
//! real router accept loop. Included from `proxy.rs` so they can reach
//! `assemble`/`Timeouts` without widening the crate's API.
//!
//! Everything here drives the *production* code path. The only test-shaped
//! substitutions are (a) a throwaway root store containing the test CA, injected
//! the same way `build_state` injects the Mozilla roots, and (b) millisecond
//! timeouts instead of the production minutes. Certificate verification,
//! hostname checking, SNI, framing and the splice loop are the shipped ones.

use std::net::{Ipv4Addr, SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::{RootCertStore, ServerConfig};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

use super::{assemble, handle_client, AppState, Timeouts};
use crate::config::{Config, RawDeployment};
use crate::tls;

// ---------------------------------------------------------------------------
// Test PKI. See src/testdata/README.md: a throwaway P-256 CA and a `localhost`
// leaf, generated once with openssl and valid until 2126. The private key is
// public by construction and is only ever loaded by #[cfg(test)] code.
// ---------------------------------------------------------------------------
const TEST_CA_DER: &[u8] = include_bytes!("testdata/ca.cert.der");
const TEST_LEAF_DER: &[u8] = include_bytes!("testdata/leaf.cert.der");
const TEST_LEAF_KEY_DER: &[u8] = include_bytes!("testdata/leaf.key.der");

const BODY: &str = r#"{"model":"m","stream":true}"#;

/// A root store trusting only the test CA. This is how a self-signed upstream is
/// trusted for a test: by supplying roots, exactly as `build_state` supplies the
/// Mozilla ones, never by weakening verification in the router.
fn test_root_store() -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(TEST_CA_DER))
        .expect("test CA is a valid trust anchor");
    roots
}

/// TLS server config for the mock upstream: the `localhost` leaf and its key.
fn test_server_config() -> Arc<ServerConfig> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(TEST_LEAF_DER)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(TEST_LEAF_KEY_DER)),
        )
        .expect("test leaf certificate and key");
    Arc::new(config)
}

// ---------------------------------------------------------------------------
// Scripted mock upstream (plaintext or TLS).
// ---------------------------------------------------------------------------

/// One scripted upstream write: wait `after`, then send `bytes`.
#[derive(Clone)]
struct Step {
    after: Duration,
    bytes: Vec<u8>,
}

impl Step {
    fn now(bytes: Vec<u8>) -> Self {
        Self {
            after: Duration::ZERO,
            bytes,
        }
    }

    fn after(after: Duration, bytes: Vec<u8>) -> Self {
        Self { after, bytes }
    }
}

/// What the mock does once its script is exhausted.
#[derive(Clone, Copy)]
enum Ending {
    /// Close the connection (ends a `Connection: close`-style response).
    Close,
    /// Keep the connection open and replay the script for the next request.
    Keep,
    /// Send nothing more, ever, and never close: the stalled upstream that the
    /// relay idle bound exists to reap.
    HangForever,
}

async fn serve_scripted<S>(mut sock: S, steps: Vec<Step>, ending: Ending)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut scratch = [0u8; 8192];
    loop {
        // The router writes head+body in a single segment, so one read is enough
        // to know a request arrived; the contents do not matter to the script.
        match sock.read(&mut scratch).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        for step in &steps {
            if !step.after.is_zero() {
                tokio::time::sleep(step.after).await;
            }
            if sock.write_all(&step.bytes).await.is_err() || sock.flush().await.is_err() {
                return;
            }
        }
        match ending {
            Ending::Close => {
                let _ = sock.shutdown().await;
                return;
            }
            Ending::Keep => {}
            Ending::HangForever => std::future::pending::<()>().await,
        }
    }
}

/// A plaintext mock upstream. Returns its address and its TCP accept counter.
async fn plain_upstream(steps: Vec<Step>, ending: Ending) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind plaintext mock");
    let addr = listener.local_addr().expect("mock address");
    let accepts = Arc::new(AtomicUsize::new(0));
    let counter = accepts.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(serve_scripted(sock, steps.clone(), ending));
        }
    });
    (addr, accepts)
}

/// A TLS mock upstream on whatever address `localhost` resolves to first,
/// which is precisely the address `config::parse_base_url` will resolve for
/// `https://localhost:<port>`. Binding 127.0.0.1 outright would break on a host
/// whose resolver prefers `::1`. Returns the port and the TCP accept counter.
async fn tls_upstream(steps: Vec<Step>, ending: Ending) -> (u16, Arc<AtomicUsize>) {
    let bind = ("localhost", 0u16)
        .to_socket_addrs()
        .expect("resolve localhost")
        .next()
        .expect("localhost has an address");
    let listener = TcpListener::bind(bind).await.expect("bind TLS mock");
    let port = listener.local_addr().expect("mock address").port();
    let acceptor = TlsAcceptor::from(test_server_config());
    let accepts = Arc::new(AtomicUsize::new(0));
    let counter = accepts.clone();
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            let acceptor = acceptor.clone();
            let steps = steps.clone();
            tokio::spawn(async move {
                if let Ok(tls) = acceptor.accept(sock).await {
                    serve_scripted(tls, steps, ending).await;
                }
            });
        }
    });
    (port, accepts)
}

// ---------------------------------------------------------------------------
// Router + client harness.
// ---------------------------------------------------------------------------

async fn spawn_router(state: Arc<AppState>) -> SocketAddr {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind router");
    let addr = listener.local_addr().expect("router address");
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(handle_client(state.clone(), sock));
        }
    });
    addr
}

fn deployment(base_url: &str) -> RawDeployment {
    RawDeployment {
        name: "d".to_owned(),
        base_url: base_url.to_owned(),
        model: "m".to_owned(),
        weight: 1,
        rpm: 100_000,
        api_key: None,
        aliases: Vec::new(),
    }
}

fn request(body: &str, keep_alive: bool) -> Vec<u8> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    format!(
        "POST /v1/messages HTTP/1.1\r\nHost: router\r\nConnection: {conn}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Read until the peer closes. Returns `true` if it closed inside `cap`, and
/// appends everything received either way (so a partial stream is inspectable).
async fn read_until_close<S: AsyncRead + Unpin>(
    sock: &mut S,
    out: &mut Vec<u8>,
    cap: Duration,
) -> bool {
    let deadline = Instant::now() + cap;
    let mut scratch = [0u8; 4096];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        match timeout(left, sock.read(&mut scratch)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return true,
            Ok(Ok(n)) => out.extend_from_slice(&scratch[..n]),
            Err(_) => return false,
        }
    }
}

/// Read until `out` ends with `marker` (used to consume exactly one chunked
/// response from a keep-alive connection).
async fn read_until_marker<S: AsyncRead + Unpin>(
    sock: &mut S,
    out: &mut Vec<u8>,
    marker: &[u8],
    cap: Duration,
) -> bool {
    let deadline = Instant::now() + cap;
    let mut scratch = [0u8; 4096];
    loop {
        if out.ends_with(marker) {
            return true;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        match timeout(left, sock.read(&mut scratch)).await {
            Ok(Ok(0)) | Ok(Err(_)) | Err(_) => return false,
            Ok(Ok(n)) => out.extend_from_slice(&scratch[..n]),
        }
    }
}

/// Open an *inbound* client connection to the router under test.
///
/// The only place these tests call `TcpStream::connect`. It is deliberately a
/// single named helper because the `require-pooled-connect` lint guards where
/// *upstream* connections may be opened, and this is the opposite direction,
/// the rule names this function as the second permitted site so the detector
/// stays sharp on the production path instead of being loosened.
async fn connect_client(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.expect("connect router")
}

/// One request on a fresh connection, read until the router closes.
async fn round_trip(addr: SocketAddr, req: &[u8], cap: Duration) -> (Vec<u8>, bool) {
    let mut sock = connect_client(addr).await;
    sock.write_all(req).await.expect("write request");
    sock.flush().await.expect("flush request");
    let mut out = Vec::new();
    let closed = read_until_close(&mut sock, &mut out, cap).await;
    (out, closed)
}

/// Split a raw HTTP response into its head (through the blank line) and body.
fn split_head(resp: &[u8]) -> (&[u8], &[u8]) {
    match resp.windows(4).position(|w| w == b"\r\n\r\n") {
        Some(i) => resp.split_at(i + 4),
        None => (resp, &[]),
    }
}

fn sse_head() -> Vec<u8> {
    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n"
        .to_vec()
}

const TERMINATOR: &[u8] = b"0\r\n\r\n";

/// Wrap `payload` as one HTTP chunk.
fn chunk(payload: &str) -> Vec<u8> {
    format!("{:x}\r\n{payload}\r\n", payload.len()).into_bytes()
}

/// Three SSE frames as chunks, plus the terminator: returns the script steps and
/// the exact wire bytes the upstream will emit after its head.
fn sse_script(gap: Duration) -> (Vec<Step>, Vec<u8>) {
    let frames = [
        "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
        "event: content_block_delta\ndata: {\"delta\":{\"text\":\"hi\"}}\n\n",
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
    ];
    let mut steps = vec![Step::now(sse_head())];
    let mut wire = Vec::new();
    for frame in frames {
        let c = chunk(frame);
        wire.extend_from_slice(&c);
        steps.push(Step::after(gap, c));
    }
    wire.extend_from_slice(TERMINATOR);
    steps.push(Step::after(gap, TERMINATOR.to_vec()));
    (steps, wire)
}

const CLOSE_HEAD: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";

// ---------------------------------------------------------------------------
// (1) TLS upstreams.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn https_upstream_relays_sse_byte_exact() {
    let (steps, wire) = sse_script(Duration::ZERO);
    let (port, _) = tls_upstream(steps, Ending::Close).await;

    let config = Config::from_raw(vec![deployment(&format!("https://localhost:{port}"))])
        .expect("https config parses");
    assert!(config.needs_tls(), "https deployment must request TLS");
    let connector = tls::connector(test_root_store()).expect("test TLS connector");
    let state = assemble(config, Some(connector), Timeouts::default());
    let addr = spawn_router(state).await;

    let (got, closed) = round_trip(addr, &request(BODY, false), Duration::from_secs(20)).await;
    assert!(closed, "router should close a Connection: close request");
    let (head, body) = split_head(&got);
    assert_eq!(
        String::from_utf8_lossy(head),
        String::from_utf8_lossy(CLOSE_HEAD)
    );
    // The whole point: the SSE bytes are the upstream's bytes, unchanged.
    assert_eq!(body, wire.as_slice());
}

#[tokio::test]
async fn https_upstream_rejects_an_untrusted_certificate() {
    let (steps, _) = sse_script(Duration::ZERO);
    let (port, _) = tls_upstream(steps, Ending::Close).await;

    let config = Config::from_raw(vec![deployment(&format!("https://localhost:{port}"))])
        .expect("https config parses");
    // Production roots. The throwaway test CA is not in the Mozilla root
    // program, so the handshake must fail and the client must see 502. There is
    // no configuration or code path in this crate that can bypass this.
    let connector = tls::connector(tls::web_pki_roots()).expect("production TLS connector");
    let state = assemble(config, Some(connector), Timeouts::default());
    let addr = spawn_router(state).await;

    let (got, _) = round_trip(addr, &request(BODY, false), Duration::from_secs(20)).await;
    let text = String::from_utf8_lossy(&got);
    assert!(
        text.starts_with("HTTP/1.1 502 "),
        "untrusted certificate must not be accepted, got: {text}"
    );
}

#[tokio::test]
async fn tls_upstream_connection_is_pooled_across_requests() {
    let (steps, wire) = sse_script(Duration::ZERO);
    let (port, accepts) = tls_upstream(steps, Ending::Keep).await;

    let config = Config::from_raw(vec![deployment(&format!("https://localhost:{port}"))])
        .expect("https config parses");
    let connector = tls::connector(test_root_store()).expect("test TLS connector");
    let state = assemble(config, Some(connector), Timeouts::default());
    let addr = spawn_router(state).await;

    let mut sock = connect_client(addr).await;
    for attempt in 0..2 {
        sock.write_all(&request(BODY, true)).await.expect("write");
        sock.flush().await.expect("flush");
        let mut out = Vec::new();
        assert!(
            read_until_marker(&mut sock, &mut out, TERMINATOR, Duration::from_secs(20)).await,
            "attempt {attempt} did not complete"
        );
        let (_, body) = split_head(&out);
        assert_eq!(body, wire.as_slice(), "attempt {attempt} body differs");
    }
    // One TCP accept for two requests: the TLS session was pooled, so the second
    // request paid no handshake.
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        1,
        "the TLS upstream connection must be reused, not re-handshaked"
    );
}

#[tokio::test]
async fn http_upstream_is_unaffected_by_tls_support() {
    let (steps, wire) = sse_script(Duration::ZERO);
    let (up, _) = plain_upstream(steps, Ending::Close).await;

    let config =
        Config::from_raw(vec![deployment(&format!("http://{up}"))]).expect("http config parses");
    assert!(
        !config.needs_tls(),
        "a plaintext deployment set must not request TLS"
    );
    let state = assemble(config, None, Timeouts::default());
    assert!(
        state.tls.is_none(),
        "no TLS client config may be built for a plaintext deployment set"
    );
    let addr = spawn_router(state).await;

    let (got, closed) = round_trip(addr, &request(BODY, false), Duration::from_secs(20)).await;
    assert!(closed);
    let (head, body) = split_head(&got);
    assert_eq!(
        String::from_utf8_lossy(head),
        String::from_utf8_lossy(CLOSE_HEAD)
    );
    assert_eq!(body, wire.as_slice());
}

// ---------------------------------------------------------------------------
// (1b) Byte-exact SSE streaming over plaintext, including an unknown event type,
// with proof the first byte is delivered before the stream completes.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn streaming_sse_relayed_byte_exact_including_unknown_event() {
    // Per-frame gaps make streaming observable: a proxy that buffered the whole
    // body would deliver nothing until the last frame, so the client's first
    // byte would arrive at ~the same time as completion.
    let gap = Duration::from_millis(150);
    let frames = [
        "event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
        // A deliberately unknown/future event type: the router forwards bytes
        // verbatim, so it must survive untouched even though it is not one of the
        // Anthropic event types the harness knows about.
        "event: some_future_event_2099\ndata: {\"speculative\":true,\"n\":1}\n\n",
        "event: content_block_delta\ndata: {\"delta\":{\"text\":\"hi\"}}\n\n",
        "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
    ];
    let mut steps = vec![Step::now(sse_head())];
    let mut wire = Vec::new();
    for f in frames {
        let c = chunk(f);
        wire.extend_from_slice(&c);
        steps.push(Step::after(gap, c));
    }
    wire.extend_from_slice(TERMINATOR);
    steps.push(Step::after(gap, TERMINATOR.to_vec()));

    let (up, _) = plain_upstream(steps, Ending::Close).await;
    let config =
        Config::from_raw(vec![deployment(&format!("http://{up}"))]).expect("config parses");
    let state = assemble(config, None, Timeouts::default());
    let addr = spawn_router(state).await;

    let mut sock = connect_client(addr).await;
    sock.write_all(&request(BODY, false)).await.expect("write");
    sock.flush().await.expect("flush");

    let started = Instant::now();
    let mut out = Vec::new();
    let mut first_byte: Option<Duration> = None;
    let mut scratch = [0u8; 4096];
    let complete;
    loop {
        match timeout(Duration::from_secs(20), sock.read(&mut scratch)).await {
            Ok(Ok(0)) => {
                complete = started.elapsed();
                break;
            }
            Ok(Ok(n)) => {
                if first_byte.is_none() {
                    first_byte = Some(started.elapsed());
                }
                out.extend_from_slice(&scratch[..n]);
            }
            Ok(Err(e)) => panic!("read error: {e}"),
            Err(_) => panic!("stream did not complete in time"),
        }
    }
    let first_byte = first_byte.expect("received at least one byte");

    let (head, body) = split_head(&out);
    assert_eq!(
        String::from_utf8_lossy(head),
        String::from_utf8_lossy(CLOSE_HEAD)
    );
    // The unknown/future event type is forwarded unchanged.
    assert!(
        body.windows(b"some_future_event_2099".len())
            .any(|w| w == b"some_future_event_2099"),
        "the unknown event type was not forwarded verbatim"
    );
    // Byte-exact: the client's SSE bytes ARE the upstream's bytes, in order.
    assert_eq!(body, wire.as_slice(), "SSE body was not byte-identical");
    // Streaming, not whole-body buffering: the first byte arrived at least one
    // inter-frame gap before the stream completed.
    assert!(
        complete >= first_byte + gap,
        "no evidence of streaming: first byte at {first_byte:?}, complete at {complete:?}"
    );
}

// ---------------------------------------------------------------------------
// (2) Slowloris / idle reaping.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stalled_upstream_stream_is_reaped() {
    let first = chunk("event: ping\ndata: {}\n\n");
    let steps = vec![Step::now(sse_head()), Step::now(first.clone())];
    // The mock sends the head and one frame, then goes silent for ever without
    // closing, the exact shape that used to pin a task, a relay buffer and two
    // sockets indefinitely.
    let (up, _) = plain_upstream(steps, Ending::HangForever).await;

    let idle = Duration::from_millis(300);
    let config =
        Config::from_raw(vec![deployment(&format!("http://{up}"))]).expect("http config parses");
    let state = assemble(
        config,
        None,
        Timeouts {
            request_idle: idle,
            ..Timeouts::default()
        },
    );
    let addr = spawn_router(state).await;

    let started = Instant::now();
    let (got, closed) = round_trip(addr, &request(BODY, false), Duration::from_secs(15)).await;
    let elapsed = started.elapsed();

    assert!(closed, "a stalled stream must be closed, not held open");
    assert!(
        elapsed >= idle,
        "reaped before the idle bound elapsed: {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "stalled stream was not reaped promptly: {elapsed:?}"
    );
    // The bytes that did arrive were forwarded first: this is a reap of a stalled
    // stream, not a failure to stream.
    let (_, body) = split_head(&got);
    assert_eq!(body, first.as_slice());
}

#[tokio::test]
async fn slow_but_progressing_stream_is_not_truncated() {
    let gap = Duration::from_millis(120);
    let idle = Duration::from_millis(400);
    // Four writes 120 ms apart run ~480 ms in total, past the 400 ms idle bound.
    // If the bound were on total duration rather than on silence, this stream
    // would be cut off mid-body. Real SSE looks exactly like this.
    let (steps, wire) = sse_script(gap);

    let (up, _) = plain_upstream(steps, Ending::Close).await;
    let config =
        Config::from_raw(vec![deployment(&format!("http://{up}"))]).expect("http config parses");
    let state = assemble(
        config,
        None,
        Timeouts {
            request_idle: idle,
            ..Timeouts::default()
        },
    );
    let addr = spawn_router(state).await;

    let started = Instant::now();
    let (got, closed) = round_trip(addr, &request(BODY, false), Duration::from_secs(15)).await;
    let elapsed = started.elapsed();

    assert!(closed);
    assert!(
        elapsed > idle,
        "test is not exercising the bound: stream finished in {elapsed:?}"
    );
    let (_, body) = split_head(&got);
    assert_eq!(
        body,
        wire.as_slice(),
        "a slow but progressing stream must arrive complete"
    );
}

#[tokio::test]
async fn dribbled_request_head_is_reaped_with_408() {
    let config = Config::from_raw(vec![deployment("http://127.0.0.1:1")]).expect("config parses");
    let total = Duration::from_millis(400);
    let state = assemble(
        config,
        None,
        Timeouts {
            // Silence is tolerated for a long time; the request as a whole is not.
            request_idle: Duration::from_secs(60),
            request_total: total,
            ..Timeouts::default()
        },
    );
    let addr = spawn_router(state).await;

    let sock = connect_client(addr).await;
    let (mut rd, mut wr) = sock.into_split();
    // Classic slowloris: a header that never ends, dribbled one byte at a time so
    // no inter-byte bound ever fires.
    tokio::spawn(async move {
        if wr
            .write_all(b"POST /v1/messages HTTP/1.1\r\nHost: r\r\nX-Pad: ")
            .await
            .is_err()
        {
            return;
        }
        for _ in 0..200 {
            if wr.write_all(b"a").await.is_err() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });

    let started = Instant::now();
    let mut out = Vec::new();
    let closed = read_until_close(&mut rd, &mut out, Duration::from_secs(15)).await;
    let elapsed = started.elapsed();

    assert!(closed, "a dribbling client must be disconnected");
    assert!(
        elapsed >= total && elapsed < Duration::from_secs(5),
        "expected a reap shortly after {total:?}, got {elapsed:?}"
    );
    let text = String::from_utf8_lossy(&out);
    assert!(
        text.starts_with("HTTP/1.1 408 "),
        "expected 408, got: {text}"
    );
}

#[tokio::test]
async fn silent_client_connection_is_closed_without_a_response() {
    let config = Config::from_raw(vec![deployment("http://127.0.0.1:1")]).expect("config parses");
    let idle = Duration::from_millis(250);
    let state = assemble(
        config,
        None,
        Timeouts {
            request_idle: idle,
            ..Timeouts::default()
        },
    );
    let addr = spawn_router(state).await;

    let mut sock = connect_client(addr).await;
    let started = Instant::now();
    let mut out = Vec::new();
    let closed = read_until_close(&mut sock, &mut out, Duration::from_secs(10)).await;

    assert!(closed, "an idle connection must eventually be closed");
    assert!(started.elapsed() >= idle);
    // No request was ever sent, so there is nothing to answer.
    assert!(out.is_empty(), "unexpected response bytes: {out:?}");
}

// ---------------------------------------------------------------------------
// (3) Inbound chunked request = explicit reject.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn chunked_request_body_is_rejected_and_not_smuggled() {
    // Port 1 is never listening: reaching dispatch at all would produce a 502,
    // so a 400 proves the request was rejected before any upstream was touched.
    let config = Config::from_raw(vec![deployment("http://127.0.0.1:1")]).expect("config parses");
    let state = assemble(config, None, Timeouts::default());
    let addr = spawn_router(state).await;

    // A CL.TE-style smuggling attempt: the chunked body is itself a complete
    // second request. Framing this as a 0-length body would leave that request
    // in the buffer to be served on the same keep-alive connection.
    let smuggled = concat!(
        "POST /v1/messages HTTP/1.1\r\nHost: r\r\n",
        "Content-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n",
        "56\r\n", // 0x56 = 86 = the length of the smuggled request below
        "POST /v1/messages HTTP/1.1\r\nHost: r\r\nContent-Length: 27\r\n\r\n",
        "{\"model\":\"m\",\"stream\":true}",
        "\r\n0\r\n\r\n",
    )
    .as_bytes();

    let (got, closed) = round_trip(addr, smuggled, Duration::from_secs(10)).await;
    let text = String::from_utf8_lossy(&got);
    assert!(
        text.starts_with("HTTP/1.1 400 "),
        "expected 400, got: {text}"
    );
    assert!(
        text.contains("Content-Length"),
        "the rejection should say what to send instead: {text}"
    );
    assert!(closed, "an unframeable request must close the connection");
    // Exactly one response: the smuggled request was never served.
    assert_eq!(
        text.matches("HTTP/1.1 ").count(),
        1,
        "smuggled request was answered: {text}"
    );
}

// ---------------------------------------------------------------------------
// (3b) Inbound Content-Length desync = explicit reject (RFC 7230 §3.3.3).
// ---------------------------------------------------------------------------

/// A minimal non-streaming 200 the mock upstream can replay, so an *accepted*
/// request produces an observable success and one upstream accept.
fn simple_200() -> Vec<u8> {
    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{}".to_vec()
}

/// Drive a crafted request end-to-end and assert it is rejected the same way an
/// unframeable Transfer-Encoding is: exactly one `400`, `Connection: close`, the
/// connection closed, and, critically, zero upstream connections, so nothing
/// was smuggled through as a second request.
async fn assert_cl_rejected_no_upstream(craft: &[u8]) {
    // A real, counting upstream that *would* answer if the router ever dispatched
    // (or parsed a smuggled second request). `Keep` so a smuggled follow-up could
    // be served on the same upstream socket if the desync were still present.
    let (up, accepts) = plain_upstream(vec![Step::now(simple_200())], Ending::Keep).await;
    let config =
        Config::from_raw(vec![deployment(&format!("http://{up}"))]).expect("config parses");
    let state = assemble(config, None, Timeouts::default());
    let addr = spawn_router(state).await;

    let (got, closed) = round_trip(addr, craft, Duration::from_secs(10)).await;
    let text = String::from_utf8_lossy(&got);
    assert!(
        text.starts_with("HTTP/1.1 400 "),
        "expected 400, got: {text}"
    );
    assert!(
        text.to_ascii_lowercase().contains("connection: close"),
        "an unframeable request must close the connection: {text}"
    );
    assert_eq!(
        text.matches("HTTP/1.1 ").count(),
        1,
        "exactly one response, a second means the smuggled request was served: {text}"
    );
    assert!(closed, "the connection must be closed after the 400");
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        0,
        "no upstream request may be made for a rejected framing: {text}"
    );
}

#[tokio::test]
async fn duplicate_content_length_is_rejected_and_not_smuggled() {
    // The reviewer's headline exploit: `Content-Length: 111` then
    // `Content-Length: 0`, followed by 111 bytes that are themselves a complete,
    // valid POST /v1/messages. Last-wins framing (the old bug) took the body as
    // 0 bytes and left the second request in the buffer to be served on this
    // keep-alive connection, two responses from one client-intended request.
    let mut craft =
        b"POST /v1/messages HTTP/1.1\r\nHost: r\r\nContent-Length: 111\r\nContent-Length: 0\r\n\r\n"
            .to_vec();
    craft.extend_from_slice(
        b"POST /v1/messages HTTP/1.1\r\nHost: r\r\nContent-Length: 27\r\n\r\n\
          {\"model\":\"m\",\"stream\":true}",
    );
    assert_cl_rejected_no_upstream(&craft).await;
}

#[tokio::test]
async fn invalid_content_length_values_are_rejected() {
    // Every non-integer / conflicting value the reviewer measured. Each must
    // become one 400 + close with no upstream touched.
    for value in [
        &b"-1"[..],
        b"5abc",
        b"0x1b",
        b"'2 7'",
        b"1e3",
        b"",     // empty `Content-Length:`
        b"5, 6", // comma list with differing values
    ] {
        let mut craft = b"POST /v1/messages HTTP/1.1\r\nHost: r\r\nContent-Length: ".to_vec();
        craft.extend_from_slice(value);
        // A body follows so a 0-length desync would have something to smuggle.
        craft.extend_from_slice(b"\r\n\r\n{\"model\":\"m\",\"stream\":true}");
        assert_cl_rejected_no_upstream(&craft).await;
    }
}

#[tokio::test]
async fn identical_comma_content_length_is_accepted_and_forwarded() {
    // RFC 7230 permits a repeated *identical* value, expressed here as a single
    // comma list `N, N`. We accept it, frame the body normally, and forward it.
    let (up, accepts) = plain_upstream(vec![Step::now(simple_200())], Ending::Close).await;
    let config =
        Config::from_raw(vec![deployment(&format!("http://{up}"))]).expect("config parses");
    let state = assemble(config, None, Timeouts::default());
    let addr = spawn_router(state).await;

    let body = r#"{"model":"m","stream":false}"#;
    let craft = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: r\r\nConnection: close\r\nContent-Length: {n}, {n}\r\n\r\n{body}",
        n = body.len()
    )
    .into_bytes();

    let (got, _) = round_trip(addr, &craft, Duration::from_secs(10)).await;
    let text = String::from_utf8_lossy(&got);
    assert!(
        text.starts_with("HTTP/1.1 200 "),
        "an identical comma Content-Length must be accepted and forwarded, got: {text}"
    );
    assert_eq!(
        accepts.load(Ordering::SeqCst),
        1,
        "the accepted request must reach the upstream exactly once"
    );
}

// ---------------------------------------------------------------------------
// (3c) Method/path gate is applied BEFORE the request body is read.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn wrong_path_is_rejected_without_reading_the_body() {
    // Port 1 is never listening, so a 404 (rather than a 502) also confirms no
    // upstream was dispatched. The request declares a large Content-Length but
    // puts no body on the wire: a build that buffered the body before the path
    // gate would block until `request_total` and answer 408, while the hoisted
    // gate answers 404 at once, which is what discriminates the two.
    let config = Config::from_raw(vec![deployment("http://127.0.0.1:1")]).expect("config parses");
    let total = Duration::from_millis(1000);
    let state = assemble(
        config,
        None,
        Timeouts {
            // Idle is generous so it never fires; a (reverted) body read is bounded
            // by `request_total` instead, giving a 408 we can tell apart from 404.
            request_idle: Duration::from_secs(5),
            request_total: total,
            ..Timeouts::default()
        },
    );
    let addr = spawn_router(state).await;

    // Head only: a wrong path, a ~5 MB Content-Length (< MAX_BODY, so not a 413),
    // and zero body bytes sent.
    let head_only = b"GET /not/here HTTP/1.1\r\nHost: r\r\nContent-Length: 5000000\r\n\r\n";

    let started = Instant::now();
    let (got, closed) = round_trip(addr, head_only, Duration::from_secs(10)).await;
    let elapsed = started.elapsed();
    let text = String::from_utf8_lossy(&got);

    assert!(
        text.starts_with("HTTP/1.1 404 "),
        "a wrong path must be answered 404 before the body is read, got: {text}"
    );
    assert!(
        text.to_ascii_lowercase().contains("connection: close"),
        "a rejected request must close the connection: {text}"
    );
    assert!(closed, "the connection must be closed after the 404");
    // Proof the body was never buffered: the 404 arrived well before the body
    // read could have expired. A build that read the body first would have
    // blocked until `request_total` and answered 408 instead.
    assert!(
        elapsed < total,
        "the router waited to read the body before rejecting (took {elapsed:?})"
    );
}

// ---------------------------------------------------------------------------
// (4) Memory tripwire.
// ---------------------------------------------------------------------------

/// The serving task future is this router's real unit of memory: one per
/// concurrent stream, so 5,000 streams means 5,000 of these and every kilobyte
/// here is 5 MB of RSS. That is the whole reason this design beats a
/// hyper/reqwest build, and it is invisible to every other test.
///
/// This bound is a tripwire, not a target. It caught a real regression while TLS
/// was being added: awaiting the tokio-rustls handshake inline put rustls'
/// `ClientConnection` inside this future and pushed it from 1352 to 2216 bytes,
/// which cost ~5 MB on the 5,000-stream soak even though the soak is entirely
/// plaintext and never runs a handshake. Boxing the handshake fixed it. If this
/// fails, find what was inlined rather than raising the number.
#[tokio::test]
async fn serving_task_future_stays_small() {
    const BUDGET: usize = 1536;

    let config = Config::from_raw(vec![deployment("http://127.0.0.1:1")]).expect("config parses");
    let state = assemble(config, None, Timeouts::default());
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .expect("bind sink");
    let sink = listener.local_addr().expect("sink address");
    let sock = connect_client(sink).await;

    let task = handle_client(state, sock);
    let size = std::mem::size_of_val(&task);
    drop(task);

    assert!(
        size <= BUDGET,
        "the per-connection task future grew to {size} bytes (budget {BUDGET}); \
         at 5,000 concurrent streams that is {} KiB of RSS. Box the large future \
         that was inlined instead of raising this bound.",
        size * 5000 / 1024
    );
}
