// VIOLATION: the RPM slot is refunded when dispatch fails.
// Decrementing `used` reopens the window, so a flapping upstream can be
// retried past its configured RPM. Reservation must never be refunded.

fn record_failure(&self, index: usize) {
    let mut health = self.guard(index);
    health.consecutive_failures += 1;
    // BUG: give the slot back on failure.
    health.used -= 1;
    if health.consecutive_failures >= COOLDOWN_THRESHOLD {
        health.cooldown_until = Some(Instant::now() + COOLDOWN);
    }
}
