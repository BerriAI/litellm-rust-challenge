// ACCEPTED: the head + first bytes go out immediately, then each read is
// relayed as it arrives. Only a single fixed-size relay buffer is ever held,
// so TTFT is minimal and per-stream memory is one small buffer regardless of
// body size. read_to_end is never used.

async fn relay_to_client(
    client: &mut TcpStream,
    up: &mut TcpStream,
    rbuf: &mut [u8],
    head_bytes: &[u8],
    mut framing: Framing,
) -> Result<RelayOutcome> {
    // First byte out as soon as the head is built.
    client.write_all(head_bytes).await?;
    client.flush().await?;

    let mut done = false;
    while !done {
        let n = up.read(rbuf).await?;
        if n == 0 {
            break;
        }
        let feed = framing.feed(&rbuf[..n])?;
        if feed.consumed > 0 {
            client.write_all(&rbuf[..feed.consumed]).await?;
            client.flush().await?;
        }
        done = feed.done;
    }
    Ok(RelayOutcome { inbound_reusable: done, upstream_poolable: done })
}
