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
    fn reset_phases_match_the_fixed_go_oracle() {
        let samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/syncpoint-reset-native.json"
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
