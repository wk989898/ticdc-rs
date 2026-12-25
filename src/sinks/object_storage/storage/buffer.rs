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
mod tests {
    use super::*;
    #[tokio::test]
    async fn periodic_flush_skips_missed_ticks_without_resetting_on_early_barriers() {
        let mut window = Window::new(Duration::from_secs(5), 1024);
        let first = window.next;
        assert!(!window.due(first - Duration::from_millis(1)));
        assert!(window.due(first));
        assert!(!window.due(first + Duration::from_secs(1)));
        assert!(window.due(first + Duration::from_millis(17300)));
        assert_eq!(window.next, first + Duration::from_secs(20));
        assert!(!window.due(first + Duration::from_millis(19999)));
        assert!(window.due(first + Duration::from_secs(20)));
    }
}
