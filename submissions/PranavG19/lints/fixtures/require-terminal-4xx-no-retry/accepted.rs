// ACCEPTED: 4xx/3xx is terminal and forwarded as-is; only the (500..600) range
// bumps the failure counter and fails over. The client-error status simply
// falls through the range checks and is relayed to the client, returning
// Attempt::Final, no record_failure, no continue.

async fn send_and_relay(state: &Arc<AppState>, index: usize, status: u16) -> Attempt {
    if (500..600).contains(&status) {
        state.record_failure(index);
        return Attempt::ServerError(status);
    }
    if (200..300).contains(&status) {
        state.record_success(index);
    }
    // Terminal (4xx/3xx): forward as-is, no health change, no failover.
    match relay_to_client(client, up, rbuf, info, streaming, keep_alive).await {
        Ok(outcome) => Attempt::Final { reusable: outcome.inbound_reusable },
        Err(_) => Attempt::Final { reusable: false },
    }
}
