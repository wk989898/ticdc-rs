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
