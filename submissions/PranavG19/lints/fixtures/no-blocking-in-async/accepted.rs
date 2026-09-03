// ACCEPTED: no blocking work on the async task.
// Backoff uses tokio::time::sleep; the std Mutex guard is confined to an inner
// scope that closes (guard dropped) before any .await, so nothing blocks the
// worker across an await point.

async fn connect_send_head(
    state: &Arc<AppState>,
    index: usize,
    dep: &Deployment,
    reqbuf: &mut Vec<u8>,
) -> Result<(TcpStream, usize, usize)> {
    // Reserve happens in a sync critical section: the guard lives only inside
    // this block and is dropped before we await anything.
    {
        let mut health = state.health[index].lock().unwrap_or_else(PoisonError::into_inner);
        health.used += 1;
    }

    for attempt in 0..CONNECT_ATTEMPTS {
        if let Ok(mut up) = TcpStream::connect(dep.addr).await {
            up.set_nodelay(true).ok();
            send_request(&mut up, reqbuf).await?;
            return Ok((up, 0, 0));
        }
        // Async backoff yields the worker instead of parking it.
        tokio::time::sleep(Duration::from_millis(2 * (attempt as u64 + 1))).await;
    }
    Err(anyhow!("upstream unavailable"))
}
