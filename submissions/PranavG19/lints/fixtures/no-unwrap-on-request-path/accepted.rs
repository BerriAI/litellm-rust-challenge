// ACCEPTED: the relay path stays panic-free.
// Reads and framing errors propagate with `?`; set_nodelay uses .ok(); the meta
// parse falls back with .unwrap_or_default(). Startup (build_state) may unwrap:
// a bad config should fail fast at boot.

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

async fn serve_one(state: &Arc<AppState>, client: &mut TcpStream, inbuf: &mut Vec<u8>) -> Result<bool> {
    client.set_nodelay(true).ok();
    let body = &inbuf[head_len..want];
    let meta: Meta = serde_json::from_slice(body).unwrap_or_default();
    let _ = state.config.route(meta.model.as_deref());
    Ok(true)
}

fn build_state(raw: Vec<RawDeployment>) -> anyhow::Result<Arc<AppState>> {
    // Startup code is allowed to unwrap: a bad config should fail fast at boot.
    let config = Config::from_raw(raw).unwrap();
    Ok(Arc::new(AppState { config }))
}
