// VIOLATION: the request body is parsed twice (the baseline's bug).
// Once into Meta for routing, then again into a full Value. This doubles
// per-request CPU and allocation on the hot path. Parse once, forward the raw
// bytes verbatim.

async fn serve_one(state: &Arc<AppState>, client: &mut TcpStream, inbuf: &mut Vec<u8>) -> Result<bool> {
    let body = &inbuf[head_len..want];
    let meta: Meta = serde_json::from_slice(body).unwrap_or_default();
    let streaming = meta.stream.unwrap_or(false);

    // BUG: redundant second parse of the same bytes.
    let full: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let _ = full.get("model");

    let route = state.config.route(meta.model.as_deref());
    Ok(true)
}
