// VIOLATION: the relay path cold-connects a fresh TcpStream per attempt.
// TcpStream::connect here bypasses the per-deployment keep-alive pool, so every
// request pays a full TCP (and, upstream, TLS) handshake, the dominant cost of
// added TTFT under load. Outbound connections must come from connect_send_head,
// which reuses a pooled connection (state.pool_get) before cold-connecting.

async fn send_and_relay(
    state: &Arc<AppState>,
    index: usize,
    dep: &Deployment,
    reqbuf: &[u8],
    rbuf: &mut Vec<u8>,
) -> Attempt {
    // BUG: raw cold connect on the hot path, straight past the pool.
    let mut up = match TcpStream::connect(dep.addr).await {
        Ok(s) => s,
        Err(_) => {
            state.record_failure(index);
            return Attempt::ConnError;
        }
    };
    up.set_nodelay(true).ok();
    if up.write_all(reqbuf).await.is_err() {
        state.record_failure(index);
        return Attempt::ConnError;
    }
    Attempt::Final { reusable: false }
}
