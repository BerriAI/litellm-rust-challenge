// ACCEPTED: reservation is increment-first with no refund.
// `used += 1` reserves a slot; the only other write is the window reset
// `used = 0`. A reserved slot stays consumed even if dispatch later fails.

fn reserve(&self, index: usize) -> bool {
    let rpm = self.config.deployments[index].rpm;
    let mut health = self.guard(index);
    let now = Instant::now();
    if now.duration_since(health.window_start) >= RPM_WINDOW {
        health.window_start = now;
        health.used = 0;
    }
    if health.used >= rpm {
        return false;
    }
    health.used += 1;
    true
}

fn record_failure(&self, index: usize) {
    let mut health = self.guard(index);
    health.consecutive_failures += 1;
}
