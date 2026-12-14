//! Default-group decisions share the maintainer's scheduler evaluation. A
//! paused failpoint closes this gate without blocking the data pump or APIs.
use crate::presence::Authority;
use std::time::Duration;
use tokio::{sync::watch, task::JoinHandle};

pub(crate) const PERIOD: Duration = Duration::from_secs(5);
pub(crate) const STOP: &str = "ticdc-rs/scheduler/StopBalanceScheduler";

#[derive(Clone)]
pub(crate) struct Gate(watch::Receiver<bool>);
impl Gate {
    pub(crate) fn channel() -> (watch::Sender<bool>, Self) {
        let (signal, receiver) = watch::channel(false);
        (signal, Self(receiver))
    }
    pub(crate) fn enabled(&self) -> bool {
        *self.0.borrow() && self.0.has_changed().is_ok()
    }
    pub(crate) fn take_tick(&mut self) -> bool {
        if !self.enabled() || !matches!(self.0.has_changed(), Ok(true)) {
            return false;
        }
        self.0.borrow_and_update();
        true
    }
}

pub(crate) async fn evaluate(signal: &watch::Sender<bool>, feed: &str) -> bool {
    evaluate_named(signal, feed, STOP).await
}
async fn evaluate_named(signal: &watch::Sender<bool>, feed: &str, name: &str) -> bool {
    signal.send_replace(false);
    // The native callback ignores the injected value. Both false and off skip
    // this cycle; only a disabled, exhausted or unmatched point permits it.
    let enabled = crate::failpoints::value(name).await.is_none();
    signal.send_replace(enabled);
    if !enabled {
        log::warn!(
            "inject StopBalanceScheduler skip feed={feed} pid={} failpoint={name}",
            std::process::id()
        );
    }
    enabled
}

pub(crate) struct Task {
    task: JoinHandle<()>,
    pub(crate) gate: Gate,
}
impl Drop for Task {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Task {
    pub(crate) fn start(authority: Authority, stop: watch::Receiver<bool>, feed: String) -> Self {
        let (signal, gate) = Gate::channel();
        let task = tokio::spawn(async move {
            let monitor = async {
                loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    authority.check().await?;
                }
                #[allow(unreachable_code)]
                Ok::<(), anyhow::Error>(())
            };
            tokio::select! {
                _ = monitor => {},
                _ = run(signal, stop, &feed, STOP, PERIOD) => {},
            }
        });
        Self { task, gate }
    }
}
async fn run(
    signal: watch::Sender<bool>,
    mut stop: watch::Receiver<bool>,
    feed: &str,
    name: &str,
    period: Duration,
) {
    let ticks = async {
        let mut timer = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            evaluate_named(&signal, feed, name).await;
        }
    };
    tokio::select! {
        _ = crate::presence::fenced(&mut stop) => {},
        _ = ticks => {},
    }
}

#[cfg(test)]
#[path = "default_balance/tests.rs"]
mod tests;
