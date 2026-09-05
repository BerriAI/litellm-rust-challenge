// VIOLATION: the 4xx range branch penalizes the deployment and fails over.
// A client error (bad model, auth, malformed body) is the client's fault, not
// the deployment's. Counting it as a failure trips the cooldown and retries a
// request that will fail identically everywhere. 4xx must forward and return.

async fn send_and_relay(state: &Arc<AppState>, candidates: &[usize], status: u16) -> Attempt {
    for &index in candidates {
        if (200..300).contains(&status) {
            state.record_success(index);
        }
        if (500..600).contains(&status) {
            state.record_failure(index);
            return Attempt::ServerError(status);
        }
        if (400..500).contains(&status) {
            // BUG: treats a 4xx as a deployment failure and fails over.
            state.record_failure(index);
            continue;
        }
        return Attempt::Final { reusable: true };
    }
    Attempt::Exhausted
}
