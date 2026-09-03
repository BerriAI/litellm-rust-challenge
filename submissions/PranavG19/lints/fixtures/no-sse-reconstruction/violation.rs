// VIOLATION: the relay path parses the upstream body and rebuilds SSE frames.
// Instead of splicing the raw bytes through, it decodes each read into a JSON
// value and re-emits hand-built "event: "/"data: " framing. That reorders and
// mutates the exact wire bytes the client depends on. Byte-splice verbatim.

async fn relay_to_client(
    client: &mut TcpStream,
    up: &mut TcpStream,
    rbuf: &mut [u8],
) -> Result<RelayOutcome> {
    loop {
        let n = up.read(rbuf).await?;
        if n == 0 {
            break;
        }
        // BUG: parse then reconstruct the SSE frame instead of forwarding bytes.
        let event: serde_json::Value = serde_json::from_slice(&rbuf[..n]).unwrap_or_default();
        let frame = format!("event: message\ndata: {}\n\n", event);
        client.write_all(frame.as_bytes()).await?;
        client.flush().await?;
    }
    Ok(RelayOutcome { inbound_reusable: false, upstream_poolable: false })
}
