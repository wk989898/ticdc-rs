    use super::*;

    #[test]
    fn source_and_registration_epochs_reject_foreign_or_malformed_state() {
        let encoded = |source, capture: &str, registration_epoch| {
            serde_json::to_vec(&State {
                source,
                clearing: None,
                completed: None,
                target: Some(Target {
                    capture: capture.into(),
                    registration_epoch,
                }),
            })
            .unwrap()
        };
        let snapshot = Snapshot::decode(7, Some((encoded(7, "worker", 11), 17))).unwrap();
        assert!(!snapshot.permits("worker"));
        assert!(snapshot.permits("peer"));
        assert_eq!(snapshot.target.unwrap().registration_epoch, 11);
        for (bytes, revision) in [
            (encoded(8, "worker", 11), 17),
            (encoded(7, "", 11), 17),
            (encoded(7, "worker", 0), 17),
            (encoded(7, "worker", 11), 0),
            (encoded(7, "worker", u64::MAX), 17),
        ] {
            assert!(Snapshot::decode(7, Some((bytes, revision))).is_err());
        }
        assert!(Snapshot::decode(0, None).is_err());
        assert!(Snapshot::decode(7, None).unwrap().permits("worker"));
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_drain_admission_is_source_scoped_and_does_not_fence_live_writers() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("drain-test-{}", uuid::Uuid::new_v4());
        let mut owner =
            Presence::register(&endpoint, &cluster, "127.0.0.1:1", watch::channel(false).0)
                .await
                .unwrap();
        let mut worker =
            Presence::register(&endpoint, &cluster, "127.0.0.1:2", watch::channel(false).0)
                .await
                .unwrap();
        assert!(owner.try_lead().await.unwrap());
        let root = owner.authority().unwrap();
        let capture = worker.capture_id.clone();
        let registrations = root.capture_registrations().await.unwrap();
        assert_eq!(registrations.len(), 2);
        assert!(registrations
            .iter()
            .any(|r| r.capture == capture && r.epoch == worker.registration().epoch));
        let before = root.drain_target(7).await.unwrap();
        let live = root
            .assign_schedulable(7, "live", b"work".to_vec(), &capture)
            .await
            .unwrap();
        let hint_key = crate::dispatcher::hint("drain-hinted-source", 114);
        let hint = root.assign(
            &hint_key,
            serde_json::to_vec(&crate::dispatcher::Target {
                capture: capture.clone(), address: "127.0.0.1:2".into(),
            }).unwrap(),
            &capture,
        ).await.unwrap();
        let active = root.begin_drain(7, &capture).await.unwrap();
        let eligible = root.schedulable_captures(7).await.unwrap();
        let fresh = crate::dispatcher::target_in(
            &root, "drain-hinted-source", 114, &eligible,
        ).await.unwrap();
        assert_eq!(fresh.0.capture, owner.capture_id);
        assert_eq!(fresh.1, hint.epoch);
        let existing = crate::dispatcher::target(&root, "drain-hinted-source", 114)
            .await.unwrap();
        assert_eq!(existing.0.capture, capture);
        assert_eq!(existing.1, hint.epoch);
        let hinted_writer = root.bind_assignment(&hint_key, fresh.1).await.unwrap();
        hinted_writer.check().await.unwrap();
        let stale = root
            .assign_with_admission("stale-view", vec![], &capture, &[before.compare(&root)])
            .await
            .err()
            .unwrap();
        assert!(stale.is::<AssignmentChanged>());
        assert_eq!(
            active.target.as_ref().unwrap().registration_epoch,
            worker.registration().epoch
        );
        assert_eq!(
            root.begin_drain(7, &capture).await.unwrap().revision,
            active.revision
        );
        assert!(root
            .assign_schedulable(7, "blocked", vec![], &capture)
            .await
            .is_err());
        live.check().await.unwrap();
        let other = root
            .assign_schedulable(8, "other-source", vec![], &capture)
            .await
            .unwrap();
        assert!(!root
            .schedulable_captures(7)
            .await
            .unwrap()
            .iter()
            .any(|(id, _)| id == &capture));
        assert!(root
            .schedulable_captures(8)
            .await
            .unwrap()
            .iter()
            .any(|(id, _)| id == &capture));
        root.assign(&hint_key, serde_json::to_vec(&crate::dispatcher::Target {
            capture: owner.capture_id.clone(), address: "127.0.0.1:1".into(),
        }).unwrap(), &owner.capture_id).await.unwrap();
        assert!(hinted_writer.check().await.is_err());
        root.check().await.unwrap();
        let cleared = root.clear_drain(&active).await.unwrap();
        assert!(cleared.revision > active.revision && cleared.target.is_none());
        assert!(root.begin_drain(7, &capture).await.is_err());
        assert_eq!(cleared.clearing, active.target);
        let cleared = root.finish_drain_clear(&cleared).await.unwrap();
        assert!(cleared.clearing.is_none() && cleared.completed == active.target);
        let replacement = root.begin_drain(7, &capture).await.unwrap();
        assert!(root
            .clear_drain(&active)
            .await
            .unwrap_err()
            .is::<AssignmentChanged>());
        assert_eq!(
            root.drain_target(7).await.unwrap().revision,
            replacement.revision
        );
        live.check().await.unwrap();
        other.check().await.unwrap();
        assert!(root.begin_drain(7, &owner.capture_id).await.is_err());
        // Recreate only this private test capture's membership key. A new
        // process with the same ID must get a new session/registration epoch.
        let key = format!("/tidb/cdc/{cluster}/__cdc_meta__/capture/{capture}").into_bytes();
        let saved = root
            .client
            .clone()
            .range(RangeRequest {
                key: key.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs
            .remove(0);
        root.client
            .clone()
            .txn(TxnRequest {
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: key.clone(),
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        root.client
            .clone()
            .txn(TxnRequest {
                success: vec![put(&key, &saved.value, saved.lease)],
                ..Default::default()
            })
            .await
            .unwrap();
        let restarted = root.begin_drain(7, &capture).await.unwrap();
        assert!(restarted.revision > replacement.revision);
        assert!(
            restarted.target.as_ref().unwrap().registration_epoch
                > replacement.target.as_ref().unwrap().registration_epoch
        );
        assert!(root
            .clear_drain(&replacement)
            .await
            .unwrap_err()
            .is::<AssignmentChanged>());
        assert!(live.check().await.is_err());
        root.check().await.unwrap();
        worker.close().await;
        owner.close().await;
    }
