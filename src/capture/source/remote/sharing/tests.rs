    use super::*;

    fn extent(start: u8, end: u8) -> Extent {
        Extent {
            source: 7,
            keyspace: None,
            old_values: true,
            filter_loop: false,
            sorter: Default::default(),
            ranges: vec![Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            }],
        }
    }

    #[test]
    fn published_intervals_remain_pinned_across_detach_and_out_of_order_release() {
        let root = std::path::Path::new("/tmp/unused-sharing-unit");
        let registry = Registry::default();
        let (a, _) = registry.acquire(extent(1, 9), root, "a", 10, false).unwrap();
        let shared = a.shared.clone();
        shared.advance(40, true).unwrap();
        let (b, _) = registry.acquire(extent(1, 9), root, "b", 10, true).unwrap();
        let x = a.pin(10).unwrap();
        let y = b.pin(10).unwrap();
        a.published(20).unwrap();
        let z = a.pin(20).unwrap();
        a.published(40).unwrap();
        b.published(40).unwrap();
        drop((a, x, z));
        assert_eq!(shared.advance(40, true).unwrap(), None);
        assert_eq!(registry.snapshot()[0]["pinned_intervals"], 1);
        drop(y);
        assert_eq!(shared.advance(40, true).unwrap(), Some(40));
        assert!(b.pin(10).is_err());
    }

    #[test]
    fn retained_window_and_initialized_only_reuse_bind_to_actual_prefix() {
        let registry = Registry::default();
        let root = std::path::Path::new("/tmp/unused-sharing-unit");
        let (a, created) = registry
            .acquire(extent(1, 9), root, "a", 10, false)
            .unwrap();
        assert!(
            created
                && registry
                    .acquire(extent(2, 8), root, "probe", 10, true)
                    .is_none()
        );
        a.shared.advance(30, true).unwrap();
        let (b, created) = registry.acquire(extent(2, 8), root, "b", 20, true).unwrap();
        assert!(!created && b.shared.id == a.shared.id);
        a.published(25).unwrap();
        assert_eq!(a.shared.advance(30, true).unwrap(), Some(20));
        assert!(registry
            .acquire(extent(1, 9), root, "stale", 19, true)
            .is_none());
        assert!(registry
            .acquire(extent(1, 9), root, "future", 31, true)
            .is_none());
        drop(b);
        assert_eq!(a.shared.advance(30, true).unwrap(), Some(25));
    }

    #[test]
    fn idle_window_retains_prefix_then_expires_and_scope_never_crosses() {
        let registry = Registry::default();
        let root = std::path::Path::new("/tmp/unused-sharing-unit");
        let (lease, _) = registry
            .acquire(extent(1, 9), root, "a", 10, false)
            .unwrap();
        let shared = lease.shared.clone();
        shared.advance(30, true).unwrap();
        let mut other = extent(1, 9);
        other.old_values = false;
        assert!(registry.acquire(other, root, "other", 10, true).is_none());
        assert!(registry
            .acquire(extent(0, 9), root, "outside", 10, true)
            .is_none());
        drop(lease);
        assert!(shared.idle());
        assert_eq!(shared.advance(40, true).unwrap(), None);
        let (again, created) = registry
            .acquire(extent(2, 8), root, "again", 20, true)
            .unwrap();
        assert!(!created && again.shared.id == shared.id);
        drop(again);
        shared.window.lock().unwrap().idle_since = Some(tokio::time::Instant::now() - IDLE_TTL);
        assert!(registry
            .acquire(extent(2, 8), root, "expired", 20, true)
            .is_none());
    }

    #[tokio::test]
    async fn shared_sorter_prefix_serves_a_containing_range_with_independent_cursors() {
        let root = std::env::temp_dir().join(format!("shared-source-{}", uuid::Uuid::new_v4()));
        let registry = Registry::default();
        let mut whole = extent(0, 1);
        whole.ranges[0].start = crate::codec::comparable(b"a");
        whole.ranges[0].end = crate::codec::comparable(b"z");
        let mut narrow = whole.clone();
        narrow.ranges[0].start = crate::codec::comparable(b"b");
        narrow.ranges[0].end = crate::codec::comparable(b"c");
        let (a, _) = registry
            .acquire(whole.clone(), &root, "wide", 1, false)
            .unwrap();
        let mut pipeline = Pipeline::new(
            [7],
            1,
            "producer",
            &a.shared.root,
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: cdcpb::event::LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for (key, ts) in [
            (b"a".as_slice(), 10),
            (b"b".as_slice(), 10),
            (b"a".as_slice(), 20),
            (b"b".as_slice(), 20),
        ] {
            pipeline
                .store
                .committed(&cdcpb::event::Row {
                    key: key.to_vec(),
                    value: vec![1],
                    start_ts: ts - 1,
                    commit_ts: ts,
                    op_type: 1,
                    r#type: cdcpb::event::LogType::Committed as i32,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        pipeline.resolve(&[7], 30);
        pipeline.store.finish().await.unwrap();
        a.shared.install_reader(&pipeline, 1 << 20).await.unwrap();
        assert_eq!(a.shared.advance(30, true).unwrap(), None);
        let (b, created) = registry
            .acquire(narrow.clone(), &root, "narrow", 10, true)
            .unwrap();
        assert!(!created && a.shared.id == b.shared.id);
        let mut wide_reader = a.shared.open_reader(1 << 20, 1).await.unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let mut publisher = Publisher::legacy(sender);
        let mut count = 0;
        publish_shared_interval(
            &mut wide_reader,
            &whole,
            30,
            &mut publisher,
            64 << 10,
            |n| count += n,
        )
        .await
        .unwrap();
        assert_eq!(count, 4);
        drop(publisher);
        while receiver.recv().await.is_some() {}
        a.published(30).unwrap();
        let through = a.shared.advance(30, true).unwrap().unwrap();
        assert_eq!(through, 10);
        pipeline.acknowledge(through).await.unwrap();
        let mut narrow_reader = b.shared.open_reader(1 << 20, 10).await.unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let mut publisher = Publisher::legacy(sender);
        publish_shared_interval(
            &mut narrow_reader,
            &narrow,
            30,
            &mut publisher,
            64 << 10,
            |_| {},
        )
        .await
        .unwrap();
        drop(publisher);
        let mut keys = Vec::new();
        let mut resolved = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let frame = Envelope::decode(&bytes.unwrap()[4..]).unwrap();
            match frame.events.unwrap().events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    keys.extend(entries.entries.into_iter().map(|r| (r.commit_ts, r.key)))
                }
                Event::ResolvedTs(ts) => resolved.push(ts),
                _ => unreachable!(),
            }
        }
        assert_eq!(keys, vec![(20, b"b".to_vec())]);
        assert_eq!(resolved, vec![30]);
        b.published(30).unwrap();
        pipeline
            .acknowledge(a.shared.advance(30, true).unwrap().unwrap())
            .await
            .unwrap();
        assert_eq!(pipeline.store.first(30).await.unwrap(), None);
        drop(wide_reader);
        drop(narrow_reader);
        drop(pipeline);
        drop(a);
        drop(b);
        std::fs::remove_dir_all(root).unwrap();
    }
