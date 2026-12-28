//! Collector admission precedes durable block-event handling.
use super::*;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Admission {
    Accept,
    Reset(u64),
}

fn reset_point(point: u64, spec: Spec) -> u64 {
    // The writer has completed the source prefix at P before this control
    // event. The native TableProgress checkpoint is immediately before P.
    let mut clock = State::default();
    clock.configure(Some(spec));
    clock.begin(point.saturating_sub(1), false);
    clock.frontier(u64::MAX)
}

fn started(saved: Option<Pending>, point: u64) -> bool {
    saved.is_some_and(|p| p.ts == point && (p.finished || p.sink_started))
}

impl Delivery {
    pub(super) async fn receive(&self, checkpoint: u64) -> Result<Admission> {
        const DROP: &str = "ticdc-rs/collector/InjectDropEvent";
        if !crate::failpoints::active(DROP).await {
            return Ok(Admission::Accept);
        }
        // A restart can revisit a point whose sink write has already begun.
        // Complete that write; OnDrop only applies to queued control events.
        let saved = match &self.pending {
            pending::Store::Native(store) => {
                pending::read_native(&mut store.as_ref().clone()).await?
            }
            pending::Store::Sql => {
                let mut session = crate::sql_control::Session::open(
                    self.pool.clone(),
                    self.authority.as_ref(),
                    &self.feed,
                    format!("{}/syncpoint-admission", self.feed),
                )
                .await?;
                let saved = pending(&mut session, &self.feed).await?;
                session.finish().await?;
                saved
            }
            #[cfg(test)]
            pending::Store::Disabled => None,
        };
        if started(saved, self.ts) {
            return Ok(Admission::Accept);
        }
        Ok(retry(&self.feed, checkpoint, self.ts, self.spec, || async {
            crate::failpoints::active(DROP).await
        })
        .await)
    }
}

async fn retry<F, Fut>(
    feed: &str,
    checkpoint: u64,
    point: u64,
    spec: Spec,
    mut drop_next: F,
) -> Admission
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    loop {
        let next = reset_point(point, spec);
        log::info!(
            "Drop event; type=SyncPointEvent feed={} commitTs={} checkpoint={checkpoint} resetTs={} nextSyncpoint={next}",
            feed,
            point,
            point.saturating_sub(1),
        );
        // Recreate the local syncpoint producer after the same retry delay as
        // remote collector resets. The caller continues fencing/GC checks.
        tokio::time::sleep(Duration::from_secs(1)).await;
        if next > point {
            return Admission::Reset(next);
        }
        if !drop_next().await {
            return Admission::Accept;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(interval_ns: u64) -> Spec {
        Spec {
            interval_ns,
            retention_ns: 3_600_000_000_000,
        }
    }

    #[test]
    fn reset_realigns_a_fractional_running_clock_without_regressing_the_written_prefix() {
        let s = spec(30_500_000_000);
        let first = boundary((17_001 << 18) | 3, s.interval_ns, false);
        let running = following(first, s.interval_ns);
        assert_eq!(running, 60_500 << 18);
        assert_eq!(reset_point(running, s), 61_000 << 18);
        assert_eq!(reset_point(first, s), first);
        assert_eq!(
            reset_point(60_000 << 18, spec(30_000_000_000)),
            60_000 << 18
        );
    }

    #[test]
    fn reset_phases_match_the_reference() {
        let samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-reset-native.json"
        ))
        .unwrap();
        assert_eq!(samples.len(), 60);
        for sample in samples {
            let point = sample["point"].as_u64().unwrap();
            let interval = sample["interval_ns"].as_u64().unwrap();
            assert_eq!(
                boundary(point - 1, interval, false),
                sample["raw"].as_u64().unwrap(),
                "{sample}"
            );
            assert_eq!(
                reset_point(point, spec(interval)),
                sample["next"].as_u64().unwrap(),
                "{sample}"
            );
        }
    }

    #[test]
    fn only_the_same_started_or_finished_point_bypasses_new_admission() {
        assert!(!started(None, 30));
        for (ts, finished, sink_started) in [
            (30, false, false),
            (30, true, false),
            (30, false, true),
            (30, true, true),
            (29, true, true),
            (31, true, true),
        ] {
            assert_eq!(
                started(
                    Some(Pending {
                        ts,
                        finished,
                        sink_started
                    }),
                    30
                ),
                ts == 30 && (finished || sink_started),
            );
        }
    }

    #[tokio::test]
    async fn repeated_drops_wait_before_readmitting_the_same_aligned_point() {
        let mut calls = 0;
        let began = Instant::now();
        let accepted = retry("feed", 1, 60_000 << 18, spec(30_000_000_000), || {
            calls += 1;
            std::future::ready(calls == 1)
        })
        .await;
        assert_eq!(accepted, Admission::Accept);
        assert_eq!(calls, 2);
        assert!(began.elapsed() >= Duration::from_secs(2));
    }

    #[tokio::test]
    async fn a_fractional_reset_replaces_the_clock_before_another_drop_probe() {
        let mut calls = 0;
        let result = retry(
            "feed",
            30_500 << 18,
            60_500 << 18,
            spec(30_500_000_000),
            || {
                calls += 1;
                std::future::ready(true)
            },
        )
        .await;
        assert_eq!(result, Admission::Reset(61_000 << 18));
        assert_eq!(calls, 0);
    }

    #[tokio::test]
    async fn cancelled_admission_does_not_start_a_later_retry() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let count = calls.clone();
        let task = tokio::spawn(async move {
            retry("feed", 1, 60_000 << 18, spec(30_000_000_000), || {
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                std::future::ready(true)
            })
            .await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 0);
    }
}
