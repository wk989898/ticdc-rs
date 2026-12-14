    use super::*;

    #[tokio::test]
    async fn cancelled_stop_retains_the_observer_join_until_it_can_be_retried() {
        let (stop, receiver) = watch::channel(false);
        let finished = Arc::new(tokio::sync::Notify::new());
        let child = finished.clone();
        let mut task = Task {
            revision: 9,
            stop,
            handle: Some(tokio::spawn(async move {
                child.notified().await;
            })),
            status: Arc::new(StdMutex::new(Value::Null)),
        };
        assert!(tokio::time::timeout(Duration::from_millis(20), task.join())
            .await
            .is_err());
        assert!(*receiver.borrow() && task.handle.is_some());
        finished.notify_one();
        task.join().await;
        assert!(task.handle.is_none());
        task.join().await;
    }

    #[test]
    fn bootstrap_replies_are_bound_to_the_capture_round_and_feed() {
        let work = Work {
            active: true,
            feed: "7:managed:controller:test".into(),
            binding: Binding {
                kernel: crate::kernel::Kind::Classic,
                upstream: "u".into(),
                downstream: "d".into(),
                pd: "p".into(),
                status: "s".into(),
                cluster_id: 7,
                cdc_cluster_id: "default".into(),
            },
            controller: "controller".into(),
            coordinator: "owner".into(),
            epoch: 3,
            maintainer: "a".into(),
            checkpoint: 50,
            entry: serde_json::from_value(json!({"id":"test","table":"","snapshot":false,
                "batch_size":16,"state":"failed","error":"GC"}))
            .unwrap(),
        };
        let request = Request {
            feed: work.feed.clone(),
            revision: 9,
            round: 1,
            schema: false,
        };
        let reply = Reply {
            request: request.clone(),
            source: 7,
            epoch: 3,
            capture: "a".into(),
            snapshot: json!({"capture_id":"a","items":[],"spans":[]}),
            schema: None,
        };
        validate(&work, &request, "a", &reply).unwrap();
        let mut stale = reply.clone();
        stale.request.round += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.request.revision += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.epoch += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.source += 1;
        assert!(validate(&work, &request, "a", &stale).is_err());
        assert!(validate(&work, &request, "b", &reply).is_err());
        stale = reply.clone();
        stale.snapshot["capture_id"] = json!("b");
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply.clone();
        stale.snapshot["spans"] = json!([{"feed":"other","checkpoint":500}]);
        assert!(validate(&work, &request, "a", &stale).is_err());
        stale = reply;
        stale.schema = Some(json!({"ok":true}));
        assert!(validate(&work, &request, "a", &stale).is_err());
    }
