    use super::*;

    #[test]
    fn keepalive_acknowledgements_preserve_distinct_fencing_causes() {
        let response = || LeaseKeepAliveResponse {
            header: Some(ResponseHeader {
                cluster_id: 7,
                ..Default::default()
            }),
            id: 9,
            ttl: 10,
        };
        check_keepalive(response(), 9, 7).unwrap();
        let mut expired = response();
        expired.ttl = 0;
        assert_eq!(
            check_keepalive(expired, 9, 7).unwrap_err().to_string(),
            "etcd lease expired"
        );
        let mut foreign = response();
        foreign.ttl = 0;
        assert!(check_keepalive(foreign, 9, 8)
            .unwrap_err()
            .to_string()
            .contains("etcd cluster changed"));
        assert!(check_keepalive(response(), 8, 7)
            .unwrap_err()
            .to_string()
            .contains("lease identity changed"));
        let mut missing = response();
        missing.header = None;
        assert!(check_keepalive(missing, 9, 7).is_err());
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn owner_candidate_loss_preserves_registration_and_never_revives_old_authority_on_real_etcd(
    ) {
        async fn erase(presence: &mut Presence, key: Vec<u8>) {
            presence
                .client
                .txn(TxnRequest {
                    success: vec![RequestOp {
                        request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                            key,
                            ..Default::default()
                        })),
                    }],
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("owner-loss-test-{}", uuid::Uuid::new_v4());
        let (failed_a, failure_a) = watch::channel(false);
        let (failed_b, failure_b) = watch::channel(false);
        let mut a = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed_a)
            .await
            .unwrap();
        let mut b = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed_b)
            .await
            .unwrap();
        assert!(a.try_lead().await.unwrap());
        assert!(!b.try_lead().await.unwrap());
        let registration = a.registration();
        let capture_epoch = registration.epoch;
        let old = a.authority().unwrap();
        let candidate = a.owner.clone();
        erase(&mut a, candidate.clone()).await;
        assert!(!a.candidate_current().await.unwrap());
        assert!(old.check().await.is_err());
        // Cross a real heartbeat interval after external candidate deletion.
        // Capture registration and its original revision must remain usable.
        tokio::time::sleep(Duration::from_secs(4)).await;
        registration.check().await.unwrap();
        assert!(!*failure_a.borrow());
        a.resign().await.unwrap();
        assert!(b.try_lead().await.unwrap());
        assert!(!a.try_lead().await.unwrap());
        assert_eq!(a.registration().epoch, capture_epoch);
        b.resign().await.unwrap();
        assert!(a.try_lead().await.unwrap());
        let current = a.authority().unwrap();
        assert!(current.coordinator_epoch > old.coordinator_epoch);
        current.check().await.unwrap();
        assert!(old.check().await.is_err());
        registration.check().await.unwrap();

        // Replacement must retire old authority without deleting or borrowing
        // the foreign record. A new candidate is admitted only after removal.
        a.client
            .txn(TxnRequest {
                success: vec![put(&candidate, b"foreign-candidate", 0)],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(!a.candidate_current().await.unwrap());
        a.resign().await.unwrap();
        assert!(!a.try_lead().await.unwrap());
        assert!(current.check().await.is_err());
        let foreign = a
            .client
            .range(RangeRequest {
                key: candidate.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(foreign.len(), 1);
        assert_eq!(foreign[0].value, b"foreign-candidate");
        assert_eq!(foreign[0].lease, 0);
        assert!(!*failure_a.borrow() && !*failure_b.borrow());
        registration.check().await.unwrap();
        erase(&mut a, candidate).await;
        assert!(a.try_lead().await.unwrap());
        let newest = a.authority().unwrap();
        newest.check().await.unwrap();
        assert!(old.check().await.is_err());
        assert!(current.check().await.is_err());

        // Losing the capture record still fences every generation and service.
        let capture = registration.checks[0].key.clone();
        erase(&mut a, capture).await;
        assert!(registration.check().await.is_err());
        assert!(*failure_a.borrow());
        assert!(newest.check().await.is_err());
        b.close().await;
        a.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn leases_survive_a_data_runtime_stall_and_still_fence_changed_keys_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("lease-io-test-{}", uuid::Uuid::new_v4());
        let (failed, failure) = watch::channel(false);
        let mut presence = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
            .await
            .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let registration = presence.registration();
        let root = presence.authority().unwrap();
        let mut admission = root.admission("data-stall", true).await.unwrap().unwrap();
        // This current-thread data runtime cannot poll transport or timers.
        // The real PD lease must stay alive beyond its unchanged ten-second TTL.
        std::thread::sleep(Duration::from_secs(TTL as u64 + 2));
        assert!(!*failure.borrow());
        registration.check().await.unwrap();
        root.check().await.unwrap();
        admission.authority.check().await.unwrap();
        let key = admission.authority.checks.last().unwrap().key.clone();
        presence
            .client
            .txn(TxnRequest {
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key,
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(admission.authority.check().await.is_err());
        root.check().await.unwrap();
        admission.close().await;
        let capture = registration.checks[0].key.clone();
        presence
            .client
            .txn(TxnRequest {
                success: vec![RequestOp {
                    request: Some(Request::RequestDeleteRange(DeleteRangeRequest {
                        key: capture,
                        ..Default::default()
                    })),
                }],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(registration.check().await.is_err());
        assert!(root.check().await.is_err());
        presence.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn resignation_preserves_capture_and_fences_old_coordinator_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("resign-test-{}", uuid::Uuid::new_v4());
        let (failed_a, failure_a) = watch::channel(false);
        let (failed_b, failure_b) = watch::channel(false);
        let mut a = Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed_a)
            .await
            .unwrap();
        let mut b = Presence::register(&endpoint, &cluster, "127.0.0.1:2", failed_b)
            .await
            .unwrap();
        assert!(a.try_lead().await.unwrap());
        assert!(!b.try_lead().await.unwrap());
        let registration = a.registration();
        let capture = registration.checks[0].key.clone();
        let before = a
            .client
            .range(RangeRequest {
                key: capture.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(before.len(), 1);
        let old = a.authority().unwrap();
        // Batched routing reads retain exactly the sequential point-read
        // preconditions, including absent hints. Post-read edits fence only
        // that child operation, leaving the live parent usable.
        let one = old
            .assign("batch-one", b"one".to_vec(), &a.capture_id)
            .await
            .unwrap();
        let two = old
            .assign("batch-two", b"two".to_vec(), &a.capture_id)
            .await
            .unwrap();
        let bindings = vec![
            ("batch-one".into(), one.epoch),
            ("batch-two".into(), two.epoch),
            ("batch-absent".into(), 0),
        ];
        let bound = old.bind_assignments(&bindings).await.unwrap();
        let revision_bound = old.bind_assignment_revisions(&bindings).await.unwrap();
        assert_eq!(
            revision_bound.checks.len(),
            old.checks.len() + bindings.len()
        );
        revision_bound.check().await.unwrap();
        assert_eq!(
            old.assignments(
                &bindings
                    .iter()
                    .map(|(name, _)| name.clone())
                    .collect::<Vec<_>>()
            )
            .await
            .unwrap(),
            vec![
                Some((b"one".to_vec(), one.epoch)),
                Some((b"two".to_vec(), two.epoch)),
                None
            ]
        );
        let mut sequential = old.clone();
        for (key, revision) in &bindings {
            sequential = sequential.bind_assignment(key, *revision).await.unwrap();
        }
        assert_eq!(bound.checks, sequential.checks);
        bound.check().await.unwrap();
        old.assign("batch-two", b"changed".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(bound.check().await.is_err());
        assert!(revision_bound.check().await.is_err());
        assert!(old
            .bind_assignment_revisions(&bindings)
            .await
            .err()
            .unwrap()
            .is::<AssignmentChanged>());
        assert!(sequential.check().await.is_err());
        assert!(old.bind_assignments(&bindings).await.is_err());
        old.check().await.unwrap();
        let absent = old
            .bind_assignments(&[("batch-absent".into(), 0)])
            .await
            .unwrap();
        let revision_absent = old
            .bind_assignment_revisions(&[("batch-absent".into(), 0)])
            .await
            .unwrap();
        old.assign("batch-absent", b"move".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(absent.check().await.is_err());
        assert!(revision_absent.check().await.is_err());
        old.check().await.unwrap();
        let catalog_keys = (1..=64)
            .map(|id| format!("catalog/placement/{id}"))
            .collect::<Vec<_>>();
        let published = a
            .client
            .txn(TxnRequest {
                success: catalog_keys
                    .iter()
                    .map(|key| put(&old.assignment_key(key), b"target", 0))
                    .collect(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let revision = published.header.unwrap().revision as u64;
        assert!(published.succeeded);
        let catalog_bindings = catalog_keys
            .iter()
            .map(|key| (key.clone(), revision))
            .collect::<Vec<_>>();
        let catalog_bound = old
            .bind_assignment_revisions(&catalog_bindings)
            .await
            .unwrap();
        catalog_bound.check().await.unwrap();
        old.assign(&catalog_keys[63], b"moved".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(catalog_bound.check().await.is_err());
        old.check().await.unwrap();
        // Cohorts share admission but preserve role and hint isolation. A
        // single etcd write gives both new roles the same revision.
        let layout = old
            .assign("cohort-layout", b"layout".to_vec(), &a.capture_id)
            .await
            .unwrap();
        let groups = vec![
            (
                old.clone(),
                vec![
                    ("cohort-layout".into(), layout.epoch),
                    ("cohort-hint-a".into(), 0),
                ],
            ),
            (
                old.clone(),
                vec![
                    ("cohort-layout".into(), layout.epoch),
                    ("cohort-hint-b".into(), 0),
                ],
            ),
        ];
        let bound = Authority::bind_assignment_groups(&groups).await.unwrap();
        let members = vec![
            (bound[0].clone(), "cohort-role-a".into(), b"a".to_vec()),
            (bound[1].clone(), "cohort-role-b".into(), b"b".to_vec()),
        ];
        let assigned = Authority::assign_many(&members, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(assigned[0].epoch, assigned[1].epoch);
        let receiver = b.registration();
        let roles = vec![
            (
                "cohort-role-a".into(),
                assigned[0].epoch,
                a.capture_id.clone(),
                old.coordinator_epoch,
            ),
            (
                "cohort-role-b".into(),
                assigned[1].epoch,
                a.capture_id.clone(),
                old.coordinator_epoch,
            ),
        ];
        let accepted = receiver.assigned_many(&roles).await.unwrap();
        let accepted = Authority::bind_assignment_groups(
            &accepted
                .into_iter()
                .zip(groups.iter().map(|(_, bindings)| bindings.clone()))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        for child in &accepted {
            child.check().await.unwrap();
        }
        let reused = Authority::assign_many(&members, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(
            reused.iter().map(|c| c.epoch).collect::<Vec<_>>(),
            assigned.iter().map(|c| c.epoch).collect::<Vec<_>>()
        );
        let mut changed = members.clone();
        changed[1].2 = b"b-new".to_vec();
        let current = Authority::assign_many(&changed, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(current[0].epoch, assigned[0].epoch);
        assert!(current[1].epoch > assigned[1].epoch);
        accepted[0].check().await.unwrap();
        assert!(accepted[1].check().await.is_err());
        assert!(receiver.assigned_many(&roles).await.is_err());
        receiver.check().await.unwrap();
        old.assign("cohort-hint-a", b"move".to_vec(), &a.capture_id)
            .await
            .unwrap();
        assert!(current[0].check().await.is_err());
        current[1].check().await.unwrap();
        assert!(accepted[0].check().await.is_err());
        old.check().await.unwrap();
        // Exercise the complete real-etcd admission path at the progress bound,
        // including existing hint values as well as role revisions and values.
        let mut wide_hints = Vec::new();
        for n in 0..MAX_AUTHORITY_COHORT {
            let name = format!("cohort-wide-hint-{n}");
            let saved = old
                .assign(&name, b"stable".to_vec(), &a.capture_id)
                .await
                .unwrap();
            wide_hints.push((name, saved.epoch));
        }
        let wide_groups = wide_hints
            .iter()
            .map(|hint| {
                (
                    old.clone(),
                    vec![("cohort-layout".into(), layout.epoch), hint.clone()],
                )
            })
            .collect::<Vec<_>>();
        let wide_bound = Authority::bind_assignment_groups(&wide_groups)
            .await
            .unwrap();
        let wide_members = wide_bound
            .into_iter()
            .enumerate()
            .map(|(n, parent)| {
                (
                    parent,
                    format!("cohort-wide-role-{n}"),
                    n.to_string().into_bytes(),
                )
            })
            .collect::<Vec<_>>();
        let wide_assigned = Authority::assign_many(&wide_members, &b.capture_id)
            .await
            .unwrap();
        let wide_roles = wide_assigned
            .iter()
            .enumerate()
            .map(|(n, child)| {
                (
                    format!("cohort-wide-role-{n}"),
                    child.epoch,
                    a.capture_id.clone(),
                    old.coordinator_epoch,
                )
            })
            .collect::<Vec<_>>();
        let wide_accepted = receiver.assigned_many(&wide_roles).await.unwrap();
        let wide_accepted = Authority::bind_assignment_groups(
            &wide_accepted
                .into_iter()
                .zip(wide_groups.iter().map(|(_, bindings)| bindings.clone()))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        let wide_joined = Authority::intersect(&wide_accepted).await.unwrap();
        assert!(wide_joined.checks.len() <= 120);
        wide_joined.check().await.unwrap();
        let reused_wide = Authority::assign_many(&wide_members, &b.capture_id)
            .await
            .unwrap();
        assert_eq!(
            reused_wide.iter().map(|c| c.epoch).collect::<Vec<_>>(),
            wide_assigned.iter().map(|c| c.epoch).collect::<Vec<_>>()
        );
        let mut overflow = wide_groups.clone();
        overflow.push(wide_groups[0].clone());
        assert!(Authority::bind_assignment_groups(&overflow).await.is_err());
        old.assign(
            &wide_hints.last().unwrap().0,
            b"moved".to_vec(),
            &a.capture_id,
        )
        .await
        .unwrap();
        assert!(wide_joined.check().await.is_err());
        assert!(wide_accepted.last().unwrap().check().await.is_err());
        for child in &wide_accepted[..wide_accepted.len() - 1] {
            child.check().await.unwrap();
        }
        old.check().await.unwrap();
        println!(
            "NATIVE_PROGRESS_COHORT_COMPLETE members={} compares={}",
            MAX_AUTHORITY_COHORT,
            wide_joined.checks.len()
        );
        let mut store = old.checkpoint_store("resignation-witness");
        assert!(store.load().await.unwrap().is_none());
        store.commit(b"before".to_vec()).await.unwrap();
        let info_key =
            format!("/tidb/cdc/{cluster}/default/changefeed/info/cas-witness").into_bytes();
        let absent = store.read_record(info_key.clone()).await.unwrap();
        assert!(absent.value.is_none());
        store
            .commit_records(b"before".to_vec(), vec![(absent, Some(b"target".to_vec()))])
            .await
            .unwrap();
        let record = store.read_record(info_key.clone()).await.unwrap();
        assert_eq!(record.value.as_deref(), Some(b"target".as_slice()));
        assert_eq!(record.revision, store.revision() as i64);
        // An external edit races a transaction whose manifest revision is
        // still current. Neither part of that stale transaction may commit.
        a.client
            .txn(TxnRequest {
                compare: vec![],
                success: vec![put(&info_key, b"external", 0)],
                failure: vec![],
            })
            .await
            .unwrap();
        assert!(store
            .commit_records(
                b"must-not-commit".to_vec(),
                vec![(record, Some(b"must-not-overwrite".to_vec()))]
            )
            .await
            .is_err());
        assert_eq!(store.load().await.unwrap().unwrap(), b"before");
        let external = store.read_record(info_key.clone()).await.unwrap();
        assert_eq!(external.value.as_deref(), Some(b"external".as_slice()));
        store
            .commit_records(
                b"before".to_vec(),
                vec![(external, Some(b"target".to_vec()))],
            )
            .await
            .unwrap();
        let info_prefix = format!("/tidb/cdc/{cluster}/default/changefeed/info/").into_bytes();
        let records = store.read_prefix(info_prefix, false).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].key, info_key);
        assert_eq!(records[0].value.as_deref(), Some(b"target".as_slice()));
        let captures_prefix = format!("/tidb/cdc/{cluster}/__cdc_meta__/capture/").into_bytes();
        assert_eq!(
            store
                .read_prefix(captures_prefix.clone(), true)
                .await
                .unwrap()
                .len(),
            2
        );
        assert!(store.read_prefix(captures_prefix, false).await.is_err());
        let status_key =
            format!("/tidb/cdc/{cluster}/default/changefeed/status/cas-witness").into_bytes();
        a.client
            .txn(TxnRequest {
                success: vec![put(&status_key, b"checkpoint-100", 0)],
                ..Default::default()
            })
            .await
            .unwrap();
        let saved_status = store.read_record(status_key.clone()).await.unwrap();
        // A checkpoint race must reject both the new manifest and native info,
        // even though ownership and the prior manifest revision still match.
        a.client
            .txn(TxnRequest {
                success: vec![put(&status_key, b"checkpoint-101", 0)],
                ..Default::default()
            })
            .await
            .unwrap();
        let saved_info = store.read_record(info_key.clone()).await.unwrap();
        assert!(store
            .commit_records(
                b"wrong-baseline".to_vec(),
                vec![
                    (saved_info, Some(b"must-not-overwrite".to_vec())),
                    (saved_status.clone(), saved_status.value.clone()),
                ]
            )
            .await
            .is_err());
        assert_eq!(store.load().await.unwrap().unwrap(), b"before");
        assert_eq!(
            store
                .read_record(info_key.clone())
                .await
                .unwrap()
                .value
                .as_deref(),
            Some(b"target".as_slice())
        );
        let fresh_status = store.read_record(status_key.clone()).await.unwrap();
        store
            .commit_records(
                b"before".to_vec(),
                vec![(fresh_status.clone(), fresh_status.value.clone())],
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .read_record(status_key)
                .await
                .unwrap()
                .value
                .as_deref(),
            Some(b"checkpoint-101".as_slice())
        );
        a.resign().await.unwrap();
        registration.check().await.unwrap();
        assert!(old.check().await.is_err());
        assert!(store.commit(b"stale".to_vec()).await.is_err());
        assert!(store.read_record(info_key.clone()).await.is_err());
        assert!(store
            .read_prefix(
                format!("/tidb/cdc/{cluster}/default/changefeed/info/").into_bytes(),
                false
            )
            .await
            .is_err());
        assert_eq!(store.load().await.unwrap().unwrap(), b"before");
        assert!(b.try_lead().await.unwrap());
        let b_epoch = b.authority().unwrap().coordinator_epoch;
        assert!(!a.try_lead().await.unwrap());
        assert!(a.owner_epoch.unwrap() > b_epoch);
        let after = a
            .client
            .range(RangeRequest {
                key: capture.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(before, after);
        b.resign().await.unwrap();
        assert!(a.try_lead().await.unwrap());
        let current = a.authority().unwrap();
        assert!(current.coordinator_epoch > old.coordinator_epoch);
        let mut successor = current.checkpoint_store("resignation-witness");
        assert_eq!(successor.load().await.unwrap().unwrap(), b"before");
        successor.commit(b"after".to_vec()).await.unwrap();
        assert!(store.commit(b"stale-again".to_vec()).await.is_err());
        assert_eq!(successor.load().await.unwrap().unwrap(), b"after");
        // Cross a heartbeat boundary with both captures and registration intact.
        tokio::time::sleep(Duration::from_secs(4)).await;
        registration.check().await.unwrap();
        assert!(!*failure_a.borrow() && !*failure_b.borrow());
        let final_capture = a
            .client
            .range(RangeRequest {
                key: capture,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .kvs;
        assert_eq!(before, final_capture);
        let final_info = successor.read_record(info_key.clone()).await.unwrap();
        assert_eq!(final_info.value.as_deref(), Some(b"target".as_slice()));
        successor
            .commit_records(b"after".to_vec(), vec![(final_info, None)])
            .await
            .unwrap();
        assert!(successor
            .read_record(info_key)
            .await
            .unwrap()
            .value
            .is_none());
        successor.clear().await.unwrap();
        a.close().await;
        b.close().await;
    }
