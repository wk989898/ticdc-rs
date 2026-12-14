    use super::*;

    #[test]
    fn mq_ready_is_exact_to_layout_parent_and_new_source_progress() {
        let mut record = Ready {
            parent: 77,
            layout: 91,
            source_start: 100,
            checkpoint: 100,
        };
        assert!(!record.matches(91, 77));
        record.checkpoint = 101;
        assert!(record.matches(91, 77));
        assert!(!record.matches(92, 77));
        assert!(!record.matches(91, 78));
        record.checkpoint = 99;
        assert!(!record.matches(91, 77));
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_mq_manual_ddl_boundary_is_not_adaptive_progress() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("mq-ddl-boundary-{}", uuid::Uuid::new_v4());
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = "mq-ddl-boundary-feed";
        let parent = root
            .assign(feed, b"parent".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let plan = Plan::default();
        let r1 = plan.commit(&root, feed, 0).await.unwrap();
        let barrier = crate::dispatcher::barrier(feed);
        let route = parent.bind_assignment(&barrier, 0).await.unwrap();
        let writer = route
            .assign(&format!("{feed}/ddl"), b"writer".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r1, 100)
            .await
            .unwrap();
        assert!(mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        assert!(!mq_ready(&root, feed, r1, parent.epoch).await.unwrap());
        // Same-layout routing change invalidates the boundary and old writer.
        root.assign(&barrier, b"true".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        let b2 = root
            .assign(&barrier, b"false".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        assert!(
            acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r1, 100)
                .await
                .is_err()
        );
        let r2 = plan.commit(&root, feed, r1).await.unwrap();
        let route = parent.bind_assignment(&barrier, b2.epoch).await.unwrap();
        let writer = route
            .assign(
                &format!("{feed}/ddl"),
                b"writer2".to_vec(),
                &root.capture_id,
            )
            .await
            .unwrap();
        assert!(
            acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r1, 100)
                .await
                .is_err()
        );
        acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r2, 100)
            .await
            .unwrap();
        assert!(mq_manual_ready(&root, feed, r2, parent.epoch)
            .await
            .unwrap());
        assert!(!mq_ready(&root, feed, r2, parent.epoch).await.unwrap());
        assert!(!mq_manual_ready(&root, feed, r1, parent.epoch)
            .await
            .unwrap());
        let next = root
            .assign(feed, b"replacement".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_manual_ready(&root, feed, r2, next.epoch).await.unwrap());
        assert!(
            acknowledge_mq_ddl_boundary(&writer, feed, parent.epoch, r2, 100)
                .await
                .is_err()
        );
        presence.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_mq_layout_readiness_fences_old_layout_and_maintainer() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("mq-layout-ready-{}", uuid::Uuid::new_v4());
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = "mq-layout-ready-feed";
        let first = root
            .assign(feed, b"first".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let plan = Plan::default();
        let r1 = plan.commit(&root, feed, 0).await.unwrap();
        assert!(!mq_ready(&root, feed, r1, first.epoch).await.unwrap());
        assert!(!acknowledge_mq_layout(&first, feed, r1, 100, 100)
            .await
            .unwrap());
        assert!(acknowledge_mq_layout(&first, feed, r1, 100, 101)
            .await
            .unwrap());
        assert!(mq_ready(&root, feed, r1, first.epoch).await.unwrap());
        let r2 = plan.commit(&root, feed, r1).await.unwrap();
        assert!(!mq_ready(&root, feed, r2, first.epoch).await.unwrap());
        // Cached raw rows at or below the replacement read start cannot
        // certify new Source progress.
        assert!(!acknowledge_mq_layout(&first, feed, r2, 200, 150)
            .await
            .unwrap());
        let second = root
            .assign(feed, b"second".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(!mq_ready(&root, feed, r1, second.epoch).await.unwrap());
        assert!(acknowledge_mq_layout(&first, feed, r2, 200, 201)
            .await
            .is_err());
        assert!(!mq_ready(&root, feed, r2, second.epoch).await.unwrap());
        assert!(acknowledge_mq_layout(&second, feed, r2, 200, 201)
            .await
            .unwrap());
        assert!(mq_ready(&root, feed, r2, second.epoch).await.unwrap());
        presence.close().await;
    }
