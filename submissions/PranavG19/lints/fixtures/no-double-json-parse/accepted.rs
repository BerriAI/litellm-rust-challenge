// ACCEPTED: the body is deserialized exactly once, into Meta.
// The raw inbuf bytes are then spliced into the outbound request verbatim by
// build_request, never re-parsed.

async fn serve_one(state: &Arc<AppState>, client: &mut TcpStream, inbuf: &mut Vec<u8>) -> Result<bool> {
    let (route_opt, streaming) = {
        let body = &inbuf[head_len..want];
        let meta: Meta = serde_json::from_slice(body).unwrap_or_default();
        let streaming = meta.stream.unwrap_or(false);
        (state.config.route(meta.model.as_deref()), streaming)
    };

    // The body bytes (inbuf[head_len..want]) are forwarded as-is; no re-parse.
    let reusable = dispatch(state, route_opt, streaming, client, inbuf).await?;
    Ok(reusable)
}
