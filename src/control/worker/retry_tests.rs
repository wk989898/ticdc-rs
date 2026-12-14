    use super::*;

    #[tokio::test]
    async fn topology_rebuild_preserves_real_backoff_checkpoint_and_remote_state() {
        let (_stop, mut control) = Control::new(String::new());
        control
            .stats
            .sink_checkpoint_ts
            .store(123, Ordering::Relaxed);
        control
            .stats
            .retry
            .lock()
            .unwrap()
            .next(std::time::Instant::now(), 0.5)
            .unwrap();
        let warning = serde_json::json!({"code":"retained-real-error"});
        *control.stats.warning.lock().unwrap() = warning.clone();
        control.retry_remote = Some(
            crate::retry::Remote::new(&Default::default(), "127.0.0.1:1", "feed".into(), 1)
                .unwrap(),
        );
        let before = control
            .stats
            .retry
            .lock()
            .unwrap()
            .remaining(std::time::Instant::now());
        let attempt = tokio::time::timeout(
            Duration::from_millis(250),
            control
                .retry_delay(source::remote::Reconfigure("event-service placement changed").into()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(attempt.checkpoint, 123);
        assert!(attempt.until <= tokio::time::Instant::now());
        {
            let retry = control.stats.retry.lock().unwrap();
            assert!(retry.retrying());
            let after = retry.remaining(std::time::Instant::now());
            assert!(after <= before && after > before.saturating_sub(Duration::from_millis(250)));
            assert!(retry.failure.is_none());
        }
        assert_eq!(*control.stats.warning.lock().unwrap(), warning);
        let stopped =
            anyhow::Error::new(Stopped).context(source::remote::Reconfigure("placement changed"));
        assert!(control
            .retry_delay(stopped)
            .await
            .err()
            .unwrap()
            .is::<Stopped>());
    }

    #[tokio::test]
    async fn untyped_source_errors_still_use_the_native_failure_backoff() {
        let (_stop, control) = Control::new(String::new());
        let before = tokio::time::Instant::now();
        let attempt = control
            .retry_delay(anyhow::anyhow!(
            "event-service placement changed; rebuild subscriptions from the acknowledged prefix"
        ))
            .await
            .unwrap();
        assert!(attempt.until >= before + Duration::from_secs(4));
        assert!(control.stats.retry.lock().unwrap().retrying());
    }
