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
mod tests {
    use super::*;

    #[test]
    fn stopped_or_finished_owner_cannot_leave_default_decisions_enabled() {
        let (signal, gate) = Gate::channel();
        assert!(!gate.enabled());
        signal.send_replace(true);
        assert!(gate.enabled());
        drop(signal);
        assert!(!gate.enabled());
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn counted_false_exhausts_once_and_off_keeps_the_native_callback_active() {
        let name = "ticdc-rs/test/default-balance/count";
        crate::failpoints::enable(name, "1*return(false)")
            .await
            .unwrap();
        let (signal, gate) = Gate::channel();
        assert!(!evaluate_named(&signal, "counted", name).await);
        assert!(!gate.enabled());
        assert!(evaluate_named(&signal, "counted", name).await);
        assert!(gate.enabled());
        crate::failpoints::enable(name, "off").await.unwrap();
        assert!(!evaluate_named(&signal, "off", name).await);
        assert!(!gate.enabled());
        crate::failpoints::disable(name).await.unwrap();
        assert!(evaluate_named(&signal, "disabled", name).await);
        assert!(gate.enabled());
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn paused_scheduler_is_cancellable_without_stalling_other_runtime_work() {
        let name = "ticdc-rs/test/default-balance/pause";
        crate::failpoints::enable(name, "pause").await.unwrap();
        let (signal, gate) = Gate::channel();
        signal.send_replace(true);
        let (stop, receiver) = watch::channel(false);
        let task = tokio::spawn(run(
            signal,
            receiver,
            "paused",
            name,
            Duration::from_millis(5),
        ));
        tokio::time::timeout(Duration::from_secs(1), async {
            while gate.enabled() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let (send, receive) = tokio::sync::oneshot::channel();
        tokio::spawn(async move { send.send(7).unwrap() });
        assert_eq!(receive.await.unwrap(), 7);
        stop.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert!(!gate.enabled());
        crate::failpoints::disable(name).await.unwrap();
    }
}
