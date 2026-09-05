// ACCEPTED: the upstream body is byte-spliced to the client verbatim.
// The framer only reports how many bytes belong to the body; those exact bytes
// are written straight through. No "event: "/"data: " frame is ever built and
// the stream is never re-split on "\n\n", so SSE ordering and wire bytes are
// preserved exactly.

async fn relay_to_client(
    client: &mut TcpStream,
    up: &mut TcpStream,
    rbuf: &mut [u8],
    mut framing: Framing,
) -> Result<RelayOutcome> {
    let mut done = false;
    while !done {
        let n = up.read(rbuf).await?;
        if n == 0 {
            if framing.eof_is_clean() {
                break;
            }
            return Err(anyhow!("upstream closed mid-body"));
        }
        let feed = framing.feed(&rbuf[..n])?;
        if feed.consumed > 0 {
            // Forward the raw upstream bytes unchanged, no parsing, no rebuild.
            client.write_all(&rbuf[..feed.consumed]).await?;
            client.flush().await?;
        }
        if feed.done {
            done = true;
        }
    }
    Ok(RelayOutcome { inbound_reusable: done, upstream_poolable: done })
}
