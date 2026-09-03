//! Framing fuzz harness for the `Transfer-Encoding: chunked` splice decoder.
//!
//! The router never buffers a body; it splices bytes through while
//! [`http1::Framing`] tracks where the body ends. The whole memory and
//! correctness thesis rests on that state machine reporting the terminator at
//! exactly the right offset no matter how the bytes are chopped across reads.
//!
//! This harness drives randomized chunked bodies through the *public* framing
//! entry point (`Framing::Chunked(ChunkDecoder::new()).feed(..)`) and checks
//! three properties on every case:
//!
//!   (a) the forwarded bytes are byte-identical to the input up to the
//!       terminator (the decoder forwards everything verbatim);
//!   (b) end-of-body (`done`) is reported at *exactly* the terminator offset;
//!   (c) any trailing/pipelined bytes past the terminator are never consumed.
//!
//! Forwarded bytes are re-decoded with an INDEPENDENT reference decoder written
//! from scratch below, and the recovered payload is compared to the payload the
//! generator started from, so a decoder that forwarded the wrong bytes but
//! happened to stop at the right offset would still be caught.
//!
//! Determinism: the RNG is seeded with a fixed constant (never system time) so
//! the repo's builds stay reproducible. The default case count keeps `cargo
//! test` to a few seconds; set `FUZZ_FRAMING_CASES` to run the heavy sweep, e.g.
//!
//!   FUZZ_FRAMING_CASES=350000 cargo test --release --test fuzz_framing

use litellm_router_pranavg19::http1::{ChunkDecoder, Framing};

// ---------------------------------------------------------------------------
// Deterministic PRNG (SplitMix64). Seeded with a fixed constant.
// ---------------------------------------------------------------------------
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform-ish value in `0..n` (small bias is irrelevant for a fuzzer).
    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }
}

// ---------------------------------------------------------------------------
// Generator: a random well-formed chunked message + the payload it encodes.
// ---------------------------------------------------------------------------
struct Case {
    /// The full chunked message including the terminating `0\r\n...\r\n`.
    wire: Vec<u8>,
    /// The data bytes the chunks encode (what a decoder should recover).
    payload: Vec<u8>,
}

fn gen_case(rng: &mut Rng) -> Case {
    let nchunks = rng.below(7) as usize;
    let mut wire = Vec::new();
    let mut payload = Vec::new();
    for _ in 0..nchunks {
        let sz = 1 + rng.below(40) as usize;
        let mut data = Vec::with_capacity(sz);
        for _ in 0..sz {
            data.push(rng.below(256) as u8);
        }
        let ext = if rng.below(2) == 0 { ";ext=1" } else { "" };
        wire.extend_from_slice(format!("{sz:x}{ext}\r\n").as_bytes());
        wire.extend_from_slice(&data);
        wire.extend_from_slice(b"\r\n");
        payload.extend_from_slice(&data);
    }
    wire.extend_from_slice(b"0\r\n");
    if rng.below(2) == 0 {
        wire.extend_from_slice(b"X-Trailer: v\r\n");
    }
    wire.extend_from_slice(b"\r\n");
    Case { wire, payload }
}

// ---------------------------------------------------------------------------
// Independent reference decoder. Deliberately structured differently from the
// production state machine: it scans whole lines rather than one byte per call.
// Returns (decoded payload, bytes consumed through the terminator).
// ---------------------------------------------------------------------------
fn reference_decode(wire: &[u8]) -> Option<(Vec<u8>, usize)> {
    let mut i = 0usize;
    let mut out = Vec::new();
    loop {
        let (line, next) = read_line(wire, i)?;
        i = next;
        let size = parse_hex(hex_prefix(line))?;
        if size == 0 {
            // Consume trailer lines until a blank line ends the body.
            loop {
                let (tline, tnext) = read_line(wire, i)?;
                i = tnext;
                if tline.is_empty() || tline == b"\r" {
                    return Some((out, i));
                }
            }
        }
        let end = i.checked_add(size as usize)?;
        if end > wire.len() {
            return None;
        }
        out.extend_from_slice(&wire[i..end]);
        i = end;
        // Consume the data-terminating CRLF (bare LF tolerated).
        if wire.get(i) == Some(&b'\r') {
            i += 1;
        }
        if wire.get(i) == Some(&b'\n') {
            i += 1;
        } else {
            return None;
        }
    }
}

/// Return the bytes up to (not including) the next `\n`, and the index just past
/// that `\n`. `None` if there is no `\n`.
fn read_line(wire: &[u8], start: usize) -> Option<(&[u8], usize)> {
    let rel = wire.get(start..)?.iter().position(|&b| b == b'\n')?;
    Some((&wire[start..start + rel], start + rel + 1))
}

/// The hex chunk-size prefix of a size line: everything before a `;` or `\r`.
fn hex_prefix(line: &[u8]) -> &[u8] {
    let end = line
        .iter()
        .position(|&b| b == b';' || b == b'\r')
        .unwrap_or(line.len());
    &line[..end]
}

fn parse_hex(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() {
        return None;
    }
    let mut n = 0u64;
    for &b in bytes {
        let d = match b {
            b'0'..=b'9' => (b - b'0') as u64,
            b'a'..=b'f' => (b - b'a' + 10) as u64,
            b'A'..=b'F' => (b - b'A' + 10) as u64,
            _ => return None,
        };
        n = n.checked_mul(16)?.checked_add(d)?;
    }
    Some(n)
}

// ---------------------------------------------------------------------------
// Drivers through the production framing entry point.
// ---------------------------------------------------------------------------

/// Feed `input` in slices whose sizes come from `next_window`. Returns the
/// forwarded bytes, the total consumed count, and whether the body completed.
fn drive_windows(input: &[u8], mut next_window: impl FnMut() -> usize) -> (Vec<u8>, usize, bool) {
    let mut framing = Framing::Chunked(ChunkDecoder::new());
    let mut forwarded = Vec::new();
    let mut total = 0usize;
    let mut i = 0usize;
    while i < input.len() {
        let w = next_window().max(1);
        let end = (i + w).min(input.len());
        let feed = framing.feed(&input[i..end]).expect("feed must not error");
        forwarded.extend_from_slice(&input[i..i + feed.consumed]);
        total += feed.consumed;
        if feed.done {
            return (forwarded, total, true);
        }
        i = end;
    }
    (forwarded, total, false)
}

/// Feed `input` as exactly two slices split at `split`.
fn drive_two(input: &[u8], split: usize) -> (Vec<u8>, usize, bool) {
    let mut framing = Framing::Chunked(ChunkDecoder::new());
    let mut forwarded = Vec::new();
    let mut total = 0usize;
    let mut done = false;
    for part in [&input[..split], &input[split..]] {
        if done || part.is_empty() {
            continue;
        }
        let feed = framing.feed(part).expect("feed must not error");
        forwarded.extend_from_slice(&part[..feed.consumed]);
        total += feed.consumed;
        if feed.done {
            done = true;
        }
    }
    (forwarded, total, done)
}

/// Trailing bytes appended after the terminator; must never be consumed.
const PIPELINED: &[u8] = b"POST /v1/messages HTTP/1.1\r\nHost: next\r\n\r\n";

fn check_case(wire: &[u8], expected_payload: &[u8], forwarded: &[u8], total: usize, done: bool) {
    let term = wire.len();
    assert!(done, "body did not complete: {:?}", ascii(wire));
    // (b) terminator offset exact; (c) trailing bytes not consumed.
    assert_eq!(total, term, "wrong terminator offset for {:?}", ascii(wire));
    // (a) forwarded bytes byte-identical to the chunked input.
    assert_eq!(
        forwarded,
        wire,
        "forwarded bytes differ for {:?}",
        ascii(wire)
    );
    // Independent decode of the forwarded bytes recovers the exact payload.
    let (decoded, consumed) = reference_decode(forwarded).expect("reference decode");
    assert_eq!(
        decoded, expected_payload,
        "payload mismatch vs reference decoder"
    );
    assert_eq!(consumed, term, "reference terminator offset mismatch");
}

fn ascii(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

#[test]
fn framing_fuzz_random_windows() {
    let cases: u64 = std::env::var("FUZZ_FRAMING_CASES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2000);

    let mut rng = Rng::new(0xF00D_BEEF_1234_5678);
    for _ in 0..cases {
        let case = gen_case(&mut rng);
        let mut input = case.wire.clone();
        input.extend_from_slice(PIPELINED);

        // Random per-slice window in 1..=7 bytes, driven by a derived seed so
        // each case gets a distinct-but-reproducible split pattern.
        let mut wr = Rng::new(rng.next_u64());
        let (forwarded, total, done) = drive_windows(&input, || 1 + (wr.next_u64() % 7) as usize);
        check_case(&case.wire, &case.payload, &forwarded, total, done);
    }
}

#[test]
fn framing_fuzz_every_offset_pathological() {
    // Fixed inputs exercised at *every* split offset, including chunk extensions,
    // a trailer, a multi-chunk body, and bare-LF terminators.
    let inputs: &[&[u8]] = &[
        b"0\r\n\r\n",
        b"1\r\na\r\n0\r\n\r\n",
        b"4\r\nWiki\r\n5\r\npedia\r\n0\r\n\r\n",
        b"5;ext=foo\r\nhello\r\n0\r\nX-T: 1\r\n\r\n",
        b"a\r\n0123456789\r\n0\r\n\r\n",
        b"3\nabc\n0\n\n",
    ];

    for &base in inputs {
        // Sanity: the reference decoder agrees the fixed input is well-formed and
        // ends exactly at its length.
        let (payload, term) = reference_decode(base).expect("reference decodes fixed input");
        assert_eq!(
            term,
            base.len(),
            "fixed input {:?} not self-terminating",
            ascii(base)
        );

        let mut input = base.to_vec();
        input.extend_from_slice(PIPELINED);
        for split in 0..=input.len() {
            let (forwarded, total, done) = drive_two(&input, split);
            assert!(
                done,
                "input {:?} split at {split} did not finish",
                ascii(base)
            );
            check_case(base, &payload, &forwarded, total, done);
        }
    }
}
