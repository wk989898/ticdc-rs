//! File aggregation is independent of the transport's bounded row batches.
use std::time::Duration;
use tokio::time::Instant;

pub(crate) struct Window {
    period: Duration,
    next: Instant,
    pub(crate) budget: usize,
}
impl Window {
    pub(crate) fn new(period: Duration, budget: usize) -> Self {
        Self {
            period,
            next: Instant::now() + period,
            budget,
        }
    }
    pub(crate) fn deadline(&self) -> Instant {
        self.next
    }
    pub(crate) fn due(&mut self, now: Instant) -> bool {
        if now < self.next {
            return false;
        }
        // Keep a periodic clock and skip missed ticks, as a native ticker does.
        let remaining =
            self.period.as_millis() - (now - self.next).as_millis() % self.period.as_millis();
        self.next = now + Duration::from_millis(remaining as u64);
        true
    }
}

#[cfg(test)]
#[path = "buffer/tests.rs"]
mod tests;
