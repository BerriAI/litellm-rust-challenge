// VIOLATION: a blocking sleep runs on the async connect/backoff path.
// std::thread::sleep parks the entire Tokio worker thread between cold-connect
// retries, stalling every other in-flight request scheduled on it. Use
// tokio::time::sleep(..).await instead.

async fn connect_send_head(
    state: &Arc<AppState>,
    dep: &Deployment,
    reqbuf: &mut Vec<u8>,
    rbuf: &mut Vec<u8>,
) -> Result<(TcpStream, usize, usize)> {
    for attempt in 0..CONNECT_ATTEMPTS {
        if let Ok(mut up) = TcpStream::connect(dep.addr).await {
            up.set_nodelay(true).ok();
            send_request(&mut up, reqbuf).await?;
            return Ok((up, 0, 0));
        }
        // BUG: blocking backoff parks the whole worker thread.
        std::thread::sleep(Duration::from_millis(2 * (attempt as u64 + 1)));
    }
    Err(anyhow!("upstream unavailable"))
}
