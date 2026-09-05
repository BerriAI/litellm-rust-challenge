// VIOLATION: the whole upstream body is drained before anything is written.
// read_to_end blocks until the last upstream byte arrives, so the client sees
// no bytes until the entire response is buffered, TTFT is destroyed for
// streaming responses and peak memory scales with body size times concurrency.

async fn relay_to_client(
    client: &mut TcpStream,
    up: &mut TcpStream,
    head_bytes: &[u8],
) -> Result<RelayOutcome> {
    // BUG: collect the entire body into a Vec before the first write.
    let mut full = Vec::new();
    up.read_to_end(&mut full).await?;

    client.write_all(head_bytes).await?;
    client.write_all(&full).await?;
    client.flush().await?;
    Ok(RelayOutcome { inbound_reusable: true, upstream_poolable: false })
}
