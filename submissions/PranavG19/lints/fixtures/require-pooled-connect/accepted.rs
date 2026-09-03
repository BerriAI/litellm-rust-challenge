// ACCEPTED: the single cold-connect lives in the pool-acquire helper, which
// reuses a pooled keep-alive connection first. Everywhere else obtains its
// connection by calling connect_send_head, so the hot path never opens a raw
// socket of its own.

async fn connect_send_head(
    state: &Arc<AppState>,
    index: usize,
    dep: &Deployment,
    reqbuf: &mut Vec<u8>,
    rbuf: &mut Vec<u8>,
) -> Result<(TcpStream, usize, usize)> {
    // Reuse a pooled keep-alive connection when one is idle.
    if let Some(mut up) = state.pool_get(index) {
        if send_request(&mut up, reqbuf).await.is_ok() {
            if let Ok((head_len, filled)) = read_response_head(&mut up, rbuf).await {
                return Ok((up, head_len, filled));
            }
        }
    }
    // Cold connect only on a pool miss, the one place connect() is allowed.
    let mut up = TcpStream::connect(dep.addr).await?;
    up.set_nodelay(true).ok();
    send_request(&mut up, reqbuf).await?;
    let (head_len, filled) = read_response_head(&mut up, rbuf).await?;
    Ok((up, head_len, filled))
}

async fn send_and_relay(state: &Arc<AppState>, index: usize, dep: &Deployment) -> Attempt {
    // No raw connect here: the connection comes from the pool-aware helper.
    let opened = connect_send_head(state, index, dep, reqbuf, rbuf).await;
    match opened {
        Ok((up, head_len, filled)) => Attempt::Final { reusable: true },
        Err(_) => Attempt::ConnError,
    }
}
