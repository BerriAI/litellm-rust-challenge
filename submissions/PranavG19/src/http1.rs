//! Hand-rolled, safe-Rust HTTP/1 framing primitives, plus the small amount of
//! Anthropic Messages head handling this proxy needs.
//!
//! The router never buffers a whole response body. Instead it parses just the
//! response head with `httparse`, decides how the body is framed, and then
//! *byte-splices* the body straight through to the client while a small state
//! machine tracks where the body ends. Getting that end-of-body detection right,
//! including chunk-size lines and CRLF boundaries split across `read`s, is
//! what lets both the inbound and outbound connections be safely reused, and is
//! what preserves SSE bytes exactly (we never reconstruct frames).
//!
//! On the request side, `parse_request_head` also picks out the handful of
//! Anthropic-specific fields the router needs downstream: whether the path is
//! `/v1/messages`, and the `anthropic-version`/`anthropic-beta` header values.
//! `build_client_head` injects `Content-Type: text/event-stream` when the
//! upstream response omits it and the client requested streaming.

/// Hard cap for a request/response head (matches hyper's default head budget).
pub const HEAD_CAP: usize = 8192;
/// Max headers `httparse` will accept.
pub const MAX_HEADERS: usize = 100;
/// Cap on a single chunk-size line; anything larger is treated as malformed.
const CHUNK_LINE_CAP: usize = 64;

/// Parsed inbound request head, reduced to what routing/forwarding needs.
pub struct RequestHead {
    pub head_len: usize,
    pub is_post: bool,
    pub is_messages_path: bool,
    pub content_length: usize,
    /// Whether the request carried a `Transfer-Encoding` header at all. The
    /// router frames inbound bodies by `Content-Length` only, so this is a
    /// hard reject rather than something to interpret: see `serve_one`.
    pub transfer_encoding: bool,
    /// Whether the `Content-Length` header(s) are unusable for framing: more
    /// than one field with *differing* values, or a value that is not a valid
    /// non-negative integer (RFC 7230 §3.3.3). Like `transfer_encoding` this is
    /// a hard reject, not something to interpret: a body whose declared length
    /// we cannot trust must never be framed, or its undeclared bytes would be
    /// parsed as the next request on this keep-alive connection (smuggling).
    pub bad_content_length: bool,
    pub keep_alive: bool,
    /// Copied so they survive the request buffer being cleared for reuse. Absent
    /// on the hot path (the benchmark client sends neither), so no allocation.
    pub anthropic_version: Option<Vec<u8>>,
    pub anthropic_beta: Option<Vec<u8>>,
}

/// Parse a request head from `buf`. Returns `Ok(None)` if more bytes are needed,
/// `Ok(Some(head))` when complete, and `Err` only on a malformed head.
pub fn parse_request_head(buf: &[u8]) -> anyhow::Result<Option<RequestHead>> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut headers);
    let head_len = match req.parse(buf)? {
        httparse::Status::Complete(n) => n,
        httparse::Status::Partial => return Ok(None),
    };

    let is_post = req.method == Some("POST");
    let is_messages_path = req.path == Some("/v1/messages");
    let version_11 = req.version == Some(1);

    let mut content_length_value: Option<u64> = None;
    let mut bad_content_length = false;
    let mut transfer_encoding = false;
    let mut conn_close = false;
    let mut conn_keep_alive = false;
    let mut anthropic_version = None;
    let mut anthropic_beta = None;
    for h in req.headers.iter() {
        if h.name.eq_ignore_ascii_case("transfer-encoding") {
            // Any Transfer-Encoding at all, not just `chunked`: an encoding we
            // do not implement means we cannot locate the end of the body, and
            // a request whose body boundary is unknown must never be framed.
            transfer_encoding = true;
        } else if h.name.eq_ignore_ascii_case("content-length") {
            // RFC 7230 §3.3.3: a Content-Length field may itself be a comma list
            // of identical values (`5, 5`), and a request may repeat the header
            // as long as every value agrees. A single value, differing values,
            // or any non-integer value are the three cases to distinguish.
            match parse_content_length_field(h.value) {
                Some(v) => match content_length_value {
                    None => content_length_value = Some(v),
                    // Repeated *identical* values are permitted; we accept them
                    // rather than reject, matching RFC 7230's allowance.
                    Some(prev) if prev == v => {}
                    // Two Content-Length fields that disagree: unframeable.
                    Some(_) => bad_content_length = true,
                },
                None => bad_content_length = true,
            }
        } else if h.name.eq_ignore_ascii_case("connection") {
            let (close, keep_alive) = connection_tokens(h.value);
            conn_close |= close;
            conn_keep_alive |= keep_alive;
        } else if h.name.eq_ignore_ascii_case("anthropic-version") {
            anthropic_version = Some(h.value.to_vec());
        } else if h.name.eq_ignore_ascii_case("anthropic-beta") {
            anthropic_beta = Some(h.value.to_vec());
        }
    }
    // HTTP/1.1 defaults to keep-alive unless the client says close; HTTP/1.0
    // defaults to close unless the client explicitly opts in.
    let keep_alive = default_keep_alive(version_11, conn_close, conn_keep_alive);

    // A valid value larger than `usize` cannot be a real body on this host, but
    // it is well-formed framing, so let the `MAX_BODY` guard reject it as 413
    // rather than treating it as a smuggling attempt.
    let content_length = match content_length_value {
        Some(v) => usize::try_from(v).unwrap_or(usize::MAX),
        None => 0,
    };

    Ok(Some(RequestHead {
        head_len,
        is_post,
        is_messages_path,
        content_length,
        transfer_encoding,
        bad_content_length,
        keep_alive,
        anthropic_version,
        anthropic_beta,
    }))
}

/// Parse one `Content-Length` header *value*, which RFC 7230 permits to be a
/// comma-separated list of identical values (the wire form of the header having
/// been sent more than once with the same value). Returns the agreed value, or
/// `None` if any element is not a valid non-negative integer or the elements
/// disagree with one another.
fn parse_content_length_field(value: &[u8]) -> Option<u64> {
    let mut agreed: Option<u64> = None;
    for part in value.split(|&b| b == b',') {
        let n = parse_u64_strict(trim_ascii(part))?;
        match agreed {
            None => agreed = Some(n),
            Some(prev) if prev == n => {}
            Some(_) => return None,
        }
    }
    // An empty value (`Content-Length:`) or a lone comma yields no elements and
    // is not a valid length.
    agreed
}

/// Parse an unsigned base-10 integer with no sign, whitespace, or other
/// decoration: `str::parse` would accept a leading `+`, which a Content-Length
/// must not carry. Empty input is rejected.
fn parse_u64_strict(s: &[u8]) -> Option<u64> {
    if s.is_empty() {
        return None;
    }
    let mut n: u64 = 0;
    for &b in s {
        let d = match b {
            b'0'..=b'9' => (b - b'0') as u64,
            _ => return None,
        };
        n = n.checked_mul(10)?.checked_add(d)?;
    }
    Some(n)
}

/// What the router learned from an upstream response head.
pub struct ResponseInfo {
    pub status: u16,
    pub framing: Framing,
    /// Whether the upstream connection can be kept alive after this body.
    pub upstream_keep_alive: bool,
}

/// Analyze the raw upstream response head bytes (exactly `head_len` long).
pub fn analyze_response(raw_head: &[u8]) -> anyhow::Result<ResponseInfo> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut resp = httparse::Response::new(&mut headers);
    if !matches!(resp.parse(raw_head)?, httparse::Status::Complete(_)) {
        anyhow::bail!("upstream response head did not parse as complete");
    }
    let status = resp.code.unwrap_or(502);
    let version_11 = resp.version == Some(1);

    let mut te_chunked = false;
    let mut content_length: Option<u64> = None;
    let mut bad_content_length = false;
    let mut conn_close = false;
    let mut conn_keep_alive = false;
    for h in resp.headers.iter() {
        if h.name.eq_ignore_ascii_case("transfer-encoding") {
            if header_has_token(h.value, b"chunked") {
                te_chunked = true;
            }
        } else if h.name.eq_ignore_ascii_case("content-length") {
            // Reuse the strict request-side parse (RFC 7230 §3.3.3) so a leading
            // '+', embedded spaces, or a conflicting duplicate value is rejected
            // rather than silently trusted. A bad upstream Content-Length degrades
            // to Close framing below (relay until EOF, no connection reuse) on
            // purpose: the safe choice when the declared length is unusable.
            match parse_content_length_field(h.value) {
                Some(v) => match content_length {
                    None => content_length = Some(v),
                    Some(prev) if prev == v => {}
                    Some(_) => bad_content_length = true,
                },
                None => bad_content_length = true,
            }
        } else if h.name.eq_ignore_ascii_case("connection") {
            let (close, keep_alive) = connection_tokens(h.value);
            conn_close |= close;
            conn_keep_alive |= keep_alive;
        }
    }

    // Responses that carry no body regardless of headers (RFC 7230 §3.3.3).
    let bodyless = status < 200 || status == 204 || status == 304;

    let framing = if bodyless {
        Framing::Fixed { remaining: 0 }
    } else if te_chunked {
        // Transfer-Encoding takes precedence over Content-Length.
        Framing::Chunked(ChunkDecoder::new())
    } else if let Some(n) = content_length.filter(|_| !bad_content_length) {
        Framing::Fixed { remaining: n }
    } else {
        // No usable delimiter (absent, or an unparseable/conflicting Content-Length):
        // the body ends at EOF, so the connection cannot be reused.
        Framing::Close
    };

    // A "close" body inherently ends the connection. Otherwise honour the usual
    // HTTP keep-alive rules.
    let upstream_keep_alive = !matches!(framing, Framing::Close)
        && default_keep_alive(version_11, conn_close, conn_keep_alive);

    Ok(ResponseInfo {
        status,
        framing,
        upstream_keep_alive,
    })
}

/// Body framing for an in-flight response.
pub enum Framing {
    /// `Transfer-Encoding: chunked`, relay until the 0-size terminator.
    Chunked(ChunkDecoder),
    /// `Content-Length: N`, relay exactly `remaining` more bytes.
    Fixed { remaining: u64 },
    /// No delimiter (`Connection: close`/HTTP/1.0), relay until EOF.
    Close,
}

/// Result of feeding a slice of freshly-read upstream bytes to the framer.
pub struct Feed {
    /// Bytes from the front of the input that belong to this body and must be
    /// forwarded to the client verbatim.
    pub consumed: usize,
    /// The body is fully delimited; anything past `consumed` is not ours.
    pub done: bool,
}

impl Framing {
    /// Feed a slice of body bytes. Never allocates; safe to call repeatedly with
    /// arbitrary split points (including one byte at a time).
    pub fn feed(&mut self, buf: &[u8]) -> anyhow::Result<Feed> {
        match self {
            Framing::Fixed { remaining } => {
                let take = (*remaining).min(buf.len() as u64) as usize;
                *remaining -= take as u64;
                Ok(Feed {
                    consumed: take,
                    done: *remaining == 0,
                })
            }
            Framing::Close => Ok(Feed {
                consumed: buf.len(),
                done: false,
            }),
            Framing::Chunked(dec) => dec.feed(buf),
        }
    }

    /// Whether reaching EOF now is a clean end of body. For `Close` framing EOF
    /// is the only terminator; for delimited framing an early EOF is truncation.
    pub fn eof_is_clean(&self) -> bool {
        matches!(
            self,
            Framing::Close
                | Framing::Fixed { remaining: 0 }
                | Framing::Chunked(ChunkDecoder { done: true, .. })
        )
    }
}

/// Incremental decoder for `Transfer-Encoding: chunked` bodies. It forwards all
/// bytes verbatim (chunk-size lines, CRLFs and data alike) and only reports the
/// byte offset at which the terminating `0\r\n...\r\n` completes.
pub struct ChunkDecoder {
    phase: Phase,
    /// Accumulates the current chunk-size line so it can be parsed once complete
    /// even if it arrived across several reads.
    line: [u8; CHUNK_LINE_CAP],
    line_len: usize,
    /// Remaining data bytes in the current chunk.
    remaining: u64,
    done: bool,
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum Phase {
    /// Reading a chunk-size line up to and including its LF.
    Size,
    /// Reading `remaining` chunk-data bytes.
    Data,
    /// Just finished chunk data; expecting CR of the trailing CRLF.
    DataCr,
    /// Saw the CR; expecting the LF.
    DataLf,
    /// At the start of a trailer line (or the final blank line).
    TrailerStart,
    /// Consuming a non-empty trailer field line up to its LF.
    TrailerBody,
    /// Saw CR at the start of a line; the following LF ends the body.
    TrailerCr,
    /// Terminal 0-size chunk + trailers fully consumed.
    Done,
}

impl Default for ChunkDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkDecoder {
    pub fn new() -> Self {
        Self {
            phase: Phase::Size,
            line: [0u8; CHUNK_LINE_CAP],
            line_len: 0,
            remaining: 0,
            done: false,
        }
    }

    fn push_line(&mut self, b: u8) -> anyhow::Result<()> {
        if self.line_len >= CHUNK_LINE_CAP {
            anyhow::bail!("chunk-size line exceeds {CHUNK_LINE_CAP} bytes");
        }
        self.line[self.line_len] = b;
        self.line_len += 1;
        Ok(())
    }

    fn feed(&mut self, buf: &[u8]) -> anyhow::Result<Feed> {
        let mut i = 0;
        while i < buf.len() && self.phase != Phase::Done {
            match self.phase {
                Phase::Size => {
                    let b = buf[i];
                    i += 1;
                    self.push_line(b)?;
                    if b == b'\n' {
                        let size = parse_chunk_size(&self.line[..self.line_len])?;
                        self.line_len = 0;
                        if size == 0 {
                            self.phase = Phase::TrailerStart;
                        } else {
                            self.remaining = size;
                            self.phase = Phase::Data;
                        }
                    }
                }
                Phase::Data => {
                    let avail = (buf.len() - i) as u64;
                    let take = self.remaining.min(avail);
                    i += take as usize;
                    self.remaining -= take;
                    if self.remaining == 0 {
                        self.phase = Phase::DataCr;
                    }
                }
                Phase::DataCr => {
                    let b = buf[i];
                    i += 1;
                    if b == b'\r' {
                        self.phase = Phase::DataLf;
                    } else if b == b'\n' {
                        // Tolerate a bare LF terminator.
                        self.phase = Phase::Size;
                    } else {
                        anyhow::bail!("expected CRLF after chunk data, got {b:#x}");
                    }
                }
                Phase::DataLf => {
                    let b = buf[i];
                    i += 1;
                    if b == b'\n' {
                        self.phase = Phase::Size;
                    } else {
                        anyhow::bail!("expected LF after chunk-data CR, got {b:#x}");
                    }
                }
                Phase::TrailerStart => {
                    let b = buf[i];
                    if b == b'\r' {
                        i += 1;
                        self.phase = Phase::TrailerCr;
                    } else if b == b'\n' {
                        i += 1;
                        self.phase = Phase::Done;
                    } else {
                        i += 1;
                        self.phase = Phase::TrailerBody;
                    }
                }
                Phase::TrailerBody => {
                    let b = buf[i];
                    i += 1;
                    if b == b'\n' {
                        self.phase = Phase::TrailerStart;
                    }
                }
                Phase::TrailerCr => {
                    let b = buf[i];
                    i += 1;
                    if b == b'\n' {
                        self.phase = Phase::Done;
                    } else {
                        anyhow::bail!("expected LF ending chunked trailer, got {b:#x}");
                    }
                }
                Phase::Done => unreachable!(),
            }
        }
        self.done = self.phase == Phase::Done;
        Ok(Feed {
            consumed: i,
            done: self.done,
        })
    }
}

/// Parse the hexadecimal chunk size from a chunk-size line (which may carry a
/// `;chunk-ext` suffix and a trailing CRLF).
fn parse_chunk_size(line: &[u8]) -> anyhow::Result<u64> {
    let mut size: u64 = 0;
    let mut seen = false;
    for &b in line {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as u64,
            b'a'..=b'f' => (b - b'a' + 10) as u64,
            b'A'..=b'F' => (b - b'A' + 10) as u64,
            b';' | b'\r' | b'\n' | b' ' | b'\t' => break,
            _ => anyhow::bail!("invalid byte {b:#x} in chunk size"),
        };
        seen = true;
        size = size
            .checked_mul(16)
            .and_then(|s| s.checked_add(digit))
            .ok_or_else(|| anyhow::anyhow!("chunk size overflow"))?;
    }
    if !seen {
        anyhow::bail!("empty chunk size line");
    }
    Ok(size)
}

/// Build the client-facing response head from the raw upstream head bytes.
///
/// Status line and all headers are forwarded verbatim, crucially including the
/// body-framing headers (`Content-Length`/`Transfer-Encoding`) since the body is
/// spliced through unchanged, except the hop-by-hop `Connection`, `Keep-Alive`
/// and `Proxy-Connection` headers. A single `Connection` header is injected to
/// reflect the inbound keep-alive decision. If the upstream sent no
/// `Content-Type` and the client asked to stream, `text/event-stream` is added
/// (matching the reqwest-core default).
pub fn build_client_head(
    raw_head: &[u8],
    client_keep_alive: bool,
    streaming: bool,
) -> anyhow::Result<Vec<u8>> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut resp = httparse::Response::new(&mut headers);
    resp.parse(raw_head)?;
    let code = resp.code.unwrap_or(502);
    let reason = resp.reason.unwrap_or("");

    let mut out = Vec::with_capacity(raw_head.len() + 32);
    out.extend_from_slice(b"HTTP/1.1 ");
    push_u64(&mut out, code as u64);
    out.push(b' ');
    out.extend_from_slice(reason.as_bytes());
    out.extend_from_slice(b"\r\n");

    // RFC 7230 §3.3.3: when the upstream framed the body with `Transfer-Encoding:
    // chunked`, any `Content-Length` it also sent is meaningless and "ought to be
    // removed" before forwarding: TE wins. Presence-based and only fires when
    // BOTH appear; a response carrying just one of them is forwarded unchanged.
    // The scored path never sends both (streaming has TE-chunked but no
    // Content-Length; non-streaming has Content-Length but no TE), so normal
    // traffic stays byte-identical.
    let te_chunked = resp.headers.iter().any(|h| {
        h.name.eq_ignore_ascii_case("transfer-encoding") && header_has_token(h.value, b"chunked")
    });

    let mut has_content_type = false;
    for h in resp.headers.iter() {
        if h.name.is_empty() {
            continue;
        }
        if h.name.eq_ignore_ascii_case("connection")
            || h.name.eq_ignore_ascii_case("keep-alive")
            || h.name.eq_ignore_ascii_case("proxy-connection")
        {
            continue;
        }
        // Drop a Content-Length that conflicts with chunked framing (TE wins).
        if te_chunked && h.name.eq_ignore_ascii_case("content-length") {
            continue;
        }
        if h.name.eq_ignore_ascii_case("content-type") {
            has_content_type = true;
        }
        out.extend_from_slice(h.name.as_bytes());
        out.extend_from_slice(b": ");
        out.extend_from_slice(h.value);
        out.extend_from_slice(b"\r\n");
    }
    if !has_content_type && streaming {
        out.extend_from_slice(b"Content-Type: text/event-stream\r\n");
    }
    out.extend_from_slice(if client_keep_alive {
        b"Connection: keep-alive\r\n"
    } else {
        b"Connection: close\r\n"
    });
    out.extend_from_slice(b"\r\n");
    Ok(out)
}

/// Build a small self-generated response (errors and the like) with a text body.
pub fn simple_response(code: u16, reason: &str, message: &str, keep_alive: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(message.len() + reason.len() + 96);
    out.extend_from_slice(b"HTTP/1.1 ");
    push_u64(&mut out, code as u64);
    out.push(b' ');
    out.extend_from_slice(reason.as_bytes());
    out.extend_from_slice(b"\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: ");
    push_u64(&mut out, message.len() as u64);
    out.extend_from_slice(if keep_alive {
        b"\r\nConnection: keep-alive\r\n\r\n"
    } else {
        b"\r\nConnection: close\r\n\r\n"
    });
    out.extend_from_slice(message.as_bytes());
    out
}

/// Append the decimal ASCII form of `n` to `out` without allocating.
pub fn push_u64(out: &mut Vec<u8>, n: u64) {
    use std::io::Write;
    let _ = write!(out, "{n}");
}

/// True if a comma-separated header value contains `token` as a case-insensitive
/// element (RFC 7230 list rules, good enough for `Connection`/`Transfer-Encoding`).
fn header_has_token(value: &[u8], token: &[u8]) -> bool {
    value
        .split(|&b| b == b',')
        .map(trim_ascii)
        .any(|part| part.eq_ignore_ascii_case(token))
}

/// HTTP/1.1 defaults to keep-alive unless `close` was said; HTTP/1.0 defaults
/// to close unless `keep-alive` was explicitly said. Shared by the request-head
/// and response-head analysis, which both apply this same rule.
fn default_keep_alive(version_11: bool, conn_close: bool, conn_keep_alive: bool) -> bool {
    if version_11 {
        !conn_close
    } else {
        conn_keep_alive && !conn_close
    }
}

/// Scan a `Connection` header value for the `close` and `keep-alive` tokens,
/// returning `(close, keep_alive)`. Shared by the request-head and
/// response-head analysis, which both apply this same scan.
fn connection_tokens(value: &[u8]) -> (bool, bool) {
    (
        header_has_token(value, b"close"),
        header_has_token(value, b"keep-alive"),
    )
}

fn trim_ascii(s: &[u8]) -> &[u8] {
    s.trim_ascii()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Drive a chunked body through the decoder one byte at a time and assert
    /// the total consumed count and completion, the split-boundary torture test.
    fn decode_byte_by_byte(input: &[u8]) -> (usize, bool) {
        let mut dec = ChunkDecoder::new();
        let mut total = 0usize;
        let mut done = false;
        for k in 0..input.len() {
            let feed = dec.feed(&input[k..k + 1]).expect("feed byte");
            total += feed.consumed;
            if feed.done {
                done = true;
                // Remaining bytes after completion must not be consumed.
                break;
            }
        }
        (total, done)
    }

    #[test]
    fn chunked_simple_whole() {
        let input = b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n";
        let mut dec = ChunkDecoder::new();
        let feed = dec.feed(input).unwrap();
        assert_eq!(feed.consumed, input.len());
        assert!(feed.done);
    }

    #[test]
    fn chunked_simple_byte_by_byte() {
        let input = b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n";
        let (total, done) = decode_byte_by_byte(input);
        assert!(done);
        assert_eq!(total, input.len());
    }

    #[test]
    fn chunked_sse_like_byte_by_byte() {
        // Mimic an SSE frame delivered as one chunk, then terminator.
        let frame = "event: message_start\ndata: {\"type\":\"message_start\"}\n\n";
        let input = format!("{:x}\r\n{}\r\n0\r\n\r\n", frame.len(), frame);
        let (total, done) = decode_byte_by_byte(input.as_bytes());
        assert!(done);
        assert_eq!(total, input.len());
    }

    #[test]
    fn chunked_with_extension_and_trailer() {
        // Chunk extension on the size line and a trailer header before the end.
        let input = b"5;foo=bar\r\nhello\r\n0\r\nX-Trailer: 1\r\n\r\n";
        let (total, done) = decode_byte_by_byte(input);
        assert!(done);
        assert_eq!(total, input.len());
        // And in one shot.
        let mut dec = ChunkDecoder::new();
        let feed = dec.feed(input).unwrap();
        assert!(feed.done);
        assert_eq!(feed.consumed, input.len());
    }

    #[test]
    fn chunked_stops_at_terminator_leaving_leftover() {
        // Bytes after the terminator (e.g. a pipelined next response) are not ours.
        let body = b"3\r\nabc\r\n0\r\n\r\n";
        let mut input = body.to_vec();
        input.extend_from_slice(b"HTTP/1.1 200 OK\r\n");
        let mut dec = ChunkDecoder::new();
        let feed = dec.feed(&input).unwrap();
        assert!(feed.done);
        assert_eq!(feed.consumed, body.len());
    }

    #[test]
    fn chunked_multi_chunk_split_at_every_boundary() {
        // Several data chunks; feed in two-byte windows to exercise mid-CRLF splits.
        let input = b"1\r\na\r\n2\r\nbc\r\n3\r\ndef\r\n0\r\n\r\n";
        for window in 1..=5usize {
            let mut dec = ChunkDecoder::new();
            let mut total = 0;
            let mut done = false;
            let mut k = 0;
            while k < input.len() {
                let end = (k + window).min(input.len());
                let feed = dec.feed(&input[k..end]).unwrap();
                total += feed.consumed;
                if feed.done {
                    done = true;
                    break;
                }
                k = end;
            }
            assert!(done, "window {window} did not finish");
            assert_eq!(total, input.len(), "window {window} consumed wrong count");
        }
    }

    #[test]
    fn chunked_large_hex_size() {
        // 0x10 = 16 bytes of data.
        let data = "0123456789abcdef";
        let input = format!("10\r\n{data}\r\n0\r\n\r\n");
        let (total, done) = decode_byte_by_byte(input.as_bytes());
        assert!(done);
        assert_eq!(total, input.len());
    }

    #[test]
    fn fixed_framing_counts_exactly() {
        let mut f = Framing::Fixed { remaining: 5 };
        let feed = f.feed(b"abc").unwrap();
        assert_eq!(feed.consumed, 3);
        assert!(!feed.done);
        let feed = f.feed(b"defgh").unwrap();
        assert_eq!(feed.consumed, 2); // only 2 remaining belong to this body
        assert!(feed.done);
    }

    #[test]
    fn analyze_chunked_response() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
        let info = analyze_response(head).unwrap();
        assert_eq!(info.status, 200);
        assert!(matches!(info.framing, Framing::Chunked(_)));
        assert!(info.upstream_keep_alive);
    }

    #[test]
    fn analyze_content_length_response() {
        let head =
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 42\r\n\r\n";
        let info = analyze_response(head).unwrap();
        assert!(matches!(info.framing, Framing::Fixed { remaining: 42 }));
        assert!(info.upstream_keep_alive);
    }

    #[test]
    fn analyze_connection_close_response() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 5\r\nConnection: close\r\n\r\n";
        let info = analyze_response(head).unwrap();
        assert!(matches!(info.framing, Framing::Fixed { remaining: 5 }));
        assert!(!info.upstream_keep_alive);
    }

    #[test]
    fn analyze_no_length_is_close_framing() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n";
        let info = analyze_response(head).unwrap();
        assert!(matches!(info.framing, Framing::Close));
        assert!(!info.upstream_keep_alive);
    }

    #[test]
    fn analyze_response_content_length_is_parsed_strictly() {
        // A leading '+' is accepted by str::parse but must be rejected by the
        // strict parse, degrading to Close framing (the safe fallback).
        let plus = b"HTTP/1.1 200 OK\r\nContent-Length: +5\r\n\r\n";
        assert!(matches!(analyze_response(plus).unwrap().framing, Framing::Close));
        // Two Content-Length fields that disagree are unusable → Close framing.
        let dup = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n";
        assert!(matches!(analyze_response(dup).unwrap().framing, Framing::Close));
        // A well-formed single value still frames as Fixed, unchanged.
        let ok = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
        assert!(matches!(analyze_response(ok).unwrap().framing, Framing::Fixed { remaining: 5 }));
    }

    #[test]
    fn analyze_204_has_no_body() {
        let head = b"HTTP/1.1 204 No Content\r\n\r\n";
        let info = analyze_response(head).unwrap();
        assert!(matches!(info.framing, Framing::Fixed { remaining: 0 }));
        assert!(info.upstream_keep_alive);
    }

    #[test]
    fn build_client_head_strips_connection_keeps_framing() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n";
        let out = build_client_head(head, true, true).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(text.contains("Transfer-Encoding: chunked\r\n"));
        assert!(text.contains("Content-Type: text/event-stream\r\n"));
        assert!(text.contains("Connection: keep-alive\r\n"));
        // The upstream Connection header must not be duplicated.
        assert_eq!(text.matches("Connection:").count(), 1);
        assert!(text.ends_with("\r\n\r\n"));
    }

    #[test]
    fn build_client_head_close_when_not_keepalive() {
        let head = b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n";
        let out = build_client_head(head, false, false).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Connection: close\r\n"));
        assert!(text.contains("Content-Length: 3\r\n"));
    }

    #[test]
    fn build_client_head_drops_content_length_when_chunked() {
        // Upstream sent BOTH Content-Length and Transfer-Encoding: chunked. TE
        // wins (RFC 7230 §3.3.3), so the built client head keeps the chunked
        // framing and drops the conflicting Content-Length. This assertion fails
        // if the CL+TE strip is reverted (the Content-Length would reappear).
        let both = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n";
        let out = build_client_head(both, true, false).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Transfer-Encoding: chunked\r\n"));
        assert!(
            !text.contains("Content-Length"),
            "Content-Length must be dropped when TE-chunked is present: {text}"
        );
        // A head with ONLY Content-Length is unchanged (single header, no TE).
        let cl_only = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n";
        let out = build_client_head(cl_only, true, false).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Content-Length: 5\r\n"));
    }

    #[test]
    fn build_client_head_adds_sse_type_when_missing_and_streaming() {
        let head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
        let out = build_client_head(head, true, true).unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("Content-Type: text/event-stream\r\n"));
    }

    #[test]
    fn request_head_basics() {
        let buf = b"POST /v1/messages HTTP/1.1\r\nHost: x\r\nContent-Length: 7\r\n\r\n{\"a\":1}";
        let head = parse_request_head(buf).unwrap().unwrap();
        assert!(head.is_post);
        assert!(head.is_messages_path);
        assert_eq!(head.content_length, 7);
        assert!(head.keep_alive);
    }

    #[test]
    fn request_head_partial_returns_none() {
        let buf = b"POST /v1/messages HTTP/1.1\r\nHost: x\r\n";
        assert!(parse_request_head(buf).unwrap().is_none());
    }

    #[test]
    fn request_head_connection_close() {
        let buf = b"POST /v1/messages HTTP/1.1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
        let head = parse_request_head(buf).unwrap().unwrap();
        assert!(!head.keep_alive);
    }

    #[test]
    fn request_head_extracts_anthropic_headers() {
        let buf = b"POST /v1/messages HTTP/1.1\r\nanthropic-version: 2023-06-01\r\nanthropic-beta: b1\r\nContent-Length: 0\r\n\r\n";
        let head = parse_request_head(buf).unwrap().unwrap();
        assert_eq!(head.anthropic_version.as_deref(), Some(&b"2023-06-01"[..]));
        assert_eq!(head.anthropic_beta.as_deref(), Some(&b"b1"[..]));
    }

    #[test]
    fn request_head_flags_transfer_encoding() {
        let buf = b"POST /v1/messages HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n";
        let head = parse_request_head(buf).unwrap().unwrap();
        assert!(head.transfer_encoding);
        assert_eq!(head.content_length, 0);
        // The CL.TE smuggling shape: both headers present must still be flagged.
        let both =
            b"POST /v1/messages HTTP/1.1\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n";
        assert!(parse_request_head(both).unwrap().unwrap().transfer_encoding);
        // A plain Content-Length request is not flagged.
        let plain = b"POST /v1/messages HTTP/1.1\r\nContent-Length: 0\r\n\r\n";
        assert!(
            !parse_request_head(plain)
                .unwrap()
                .unwrap()
                .transfer_encoding
        );
    }

    #[test]
    fn content_length_field_parsing() {
        // Well-formed single value.
        assert_eq!(parse_content_length_field(b"27"), Some(27));
        assert_eq!(parse_content_length_field(b" 27 "), Some(27));
        assert_eq!(parse_content_length_field(b"0"), Some(0));
        // Identical comma list is permitted (RFC 7230).
        assert_eq!(parse_content_length_field(b"5, 5"), Some(5));
        // Every rejected shape from the adversarial review.
        assert_eq!(parse_content_length_field(b""), None); // empty
        assert_eq!(parse_content_length_field(b"-1"), None); // sign
        assert_eq!(parse_content_length_field(b"5abc"), None); // trailing junk
        assert_eq!(parse_content_length_field(b"0x1b"), None); // hex
        assert_eq!(parse_content_length_field(b"'2 7'"), None); // quoted/space
        assert_eq!(parse_content_length_field(b"2 7"), None); // embedded space
        assert_eq!(parse_content_length_field(b"1e3"), None); // exponent
        assert_eq!(parse_content_length_field(b"+7"), None); // leading plus
        assert_eq!(parse_content_length_field(b"5, 6"), None); // differing list
        assert_eq!(parse_content_length_field(b","), None); // lone comma
    }

    #[test]
    fn request_head_flags_bad_content_length() {
        // Two differing Content-Length fields: unframeable.
        let dup = b"POST /v1/messages HTTP/1.1\r\nContent-Length: 111\r\nContent-Length: 0\r\n\r\n";
        assert!(parse_request_head(dup).unwrap().unwrap().bad_content_length);
        // Two identical fields are accepted, not flagged.
        let same = b"POST /v1/messages HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\n";
        let head = parse_request_head(same).unwrap().unwrap();
        assert!(!head.bad_content_length);
        assert_eq!(head.content_length, 5);
        // Every non-integer value flags the request.
        for bad in [&b"-1"[..], b"5abc", b"0x1b", b"'2 7'", b"1e3", b"", b"2 7"] {
            let mut buf = b"POST /v1/messages HTTP/1.1\r\nContent-Length: ".to_vec();
            buf.extend_from_slice(bad);
            buf.extend_from_slice(b"\r\n\r\n");
            assert!(
                parse_request_head(&buf)
                    .unwrap()
                    .unwrap()
                    .bad_content_length,
                "value {:?} should be flagged",
                std::str::from_utf8(bad)
            );
        }
        // A comma value that agrees is fine; one that disagrees is flagged.
        let ok = b"POST /v1/messages HTTP/1.1\r\nContent-Length: 5, 5\r\n\r\n";
        assert!(!parse_request_head(ok).unwrap().unwrap().bad_content_length);
        let no = b"POST /v1/messages HTTP/1.1\r\nContent-Length: 5, 6\r\n\r\n";
        assert!(parse_request_head(no).unwrap().unwrap().bad_content_length);
    }

    #[test]
    fn header_token_matching() {
        assert!(header_has_token(b"keep-alive, close", b"close"));
        assert!(header_has_token(b"chunked", b"chunked"));
        assert!(header_has_token(b"gzip, chunked", b"chunked"));
        assert!(!header_has_token(b"keep-alive", b"close"));
    }
}
