// VIOLATION: bare .unwrap() on the relay path.
// A malformed or truncated upstream response now panics the Tokio worker
// instead of failing over / returning a gateway error. Should be `?` or an
// .unwrap_or_* recovery, as the shipped relay does.

async fn relay_to_client(
    client: &mut TcpStream,
    up: &mut TcpStream,
    rbuf: &mut [u8],
    head_len: usize,
    mut framing: Framing,
) -> Result<RelayOutcome> {
    // BUG: a bad read panics the worker instead of erroring out.
    let n = up.read(rbuf).await.unwrap();
    let feed = framing.feed(&rbuf[..n]).unwrap();
    client.write_all(&rbuf[..feed.consumed]).await?;
    client.flush().await?;
    Ok(RelayOutcome { inbound_reusable: feed.done, upstream_poolable: feed.done })
}
