    use super::*;
    use crate::etcdserverpb::{
        kv_server::{Kv, KvServer},
        RangeResponse, TxnResponse,
    };
    use crate::mvccpb::KeyValue;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    };
    #[test]
    fn ownership_revision_changes_do_not_mask_missing_or_foreign_cluster_headers() {
        assert!(current_ownership(header(), false, 7)
            .unwrap_err()
            .is::<OwnershipChanged>());
        assert!(current_ownership(header(), true, 7).is_ok());
        assert!(!current_ownership(header(), false, 8)
            .unwrap_err()
            .is::<OwnershipChanged>());
        assert!(!current_ownership(None, false, 7)
            .unwrap_err()
            .is::<OwnershipChanged>());
    }
    #[test]
    fn routing_revision_changes_are_distinct_from_invalid_assignment_snapshots() {
        use crate::etcdserverpb::{response_op::Response, ResponseOp};
        let key = b"routing".to_vec();
        let response = |record| ResponseOp {
            response: Some(Response::ResponseRange(RangeResponse {
                header: header(),
                kvs: vec![record],
            })),
        };
        let record = KeyValue {
            key: key.clone(),
            mod_revision: 11,
            value: b"current".to_vec(),
            ..Default::default()
        };
        let changed =
            assignment_snapshot_checks(&[(key.clone(), 10)], vec![response(record.clone())])
                .unwrap_err();
        assert!(changed.is::<AssignmentChanged>());
        for bad in [
            KeyValue {
                key: b"foreign".to_vec(),
                ..record.clone()
            },
            KeyValue {
                lease: 9,
                ..record.clone()
            },
            KeyValue {
                mod_revision: 0,
                ..record
            },
        ] {
            let error =
                assignment_snapshot_checks(&[(key.clone(), 10)], vec![response(bad)]).unwrap_err();
            assert!(!error.is::<AssignmentChanged>());
        }
    }
    #[derive(Clone)]
    struct State {
        mode: u8,
        entered: Arc<tokio::sync::Notify>,
        invalid: Arc<AtomicBool>,
        commits: Arc<Mutex<Vec<TxnRequest>>>,
    }
    fn header() -> Option<ResponseHeader> {
        Some(ResponseHeader {
            cluster_id: 7,
            revision: 50,
            ..Default::default()
        })
    }
    #[tonic::async_trait]
    impl Kv for State {
        async fn range(
            &self,
            request: tonic::Request<RangeRequest>,
        ) -> std::result::Result<tonic::Response<RangeResponse>, tonic::Status> {
            let key = request.into_inner().key;
            if self.mode == 15 {
                return std::future::pending().await;
            }
            let kvs = if key.ends_with(b"/capture/worker") {
                vec![KeyValue {
                    key,
                    create_revision: 9,
                    mod_revision: 9,
                    lease: 4,
                    value: b"registered-worker".to_vec(),
                    ..Default::default()
                }]
            } else if self.mode == 14 && key.starts_with(b"/tidb/ticdc-rs/test/maintainers/") {
                vec![KeyValue {
                    key,
                    mod_revision: 50,
                    value: b"existing-work".to_vec(),
                    ..Default::default()
                }]
            } else if self.mode == 3
                && key
                    .windows(b"/admissions/".len())
                    .any(|w| w == b"/admissions/")
            {
                vec![KeyValue {
                    key,
                    lease: 9,
                    ..Default::default()
                }]
            } else {
                vec![]
            };
            Ok(tonic::Response::new(RangeResponse {
                header: header(),
                kvs,
            }))
        }
        async fn txn(
            &self,
            request: tonic::Request<TxnRequest>,
        ) -> std::result::Result<tonic::Response<TxnResponse>, tonic::Status> {
            let request = request.into_inner();
            if matches!(self.mode, 12..=14) {
                self.commits.lock().unwrap().push(request.clone());
                if request
                    .success
                    .iter()
                    .any(|op| matches!(op.request, Some(Request::RequestPut(_))))
                {
                    self.entered.notify_one();
                    if self.mode == 12 {
                        std::future::pending::<()>().await;
                    }
                    return Ok(tonic::Response::new(TxnResponse {
                        header: header(),
                        succeeded: false,
                        responses: vec![],
                    }));
                }
                let responses = request
                    .success
                    .iter()
                    .map(|op| {
                        let Some(Request::RequestRange(range)) = &op.request else {
                            panic!("unexpected cohort request")
                        };
                        let kvs = if range.key.ends_with(b"/capture/worker") {
                            vec![KeyValue {
                                key: range.key.clone(),
                                create_revision: 9,
                                mod_revision: 9,
                                lease: 4,
                                value: b"registered-worker".to_vec(),
                                ..Default::default()
                            }]
                        } else {
                            vec![]
                        };
                        crate::etcdserverpb::ResponseOp {
                            response: Some(
                                crate::etcdserverpb::response_op::Response::ResponseRange(
                                    RangeResponse {
                                        header: header(),
                                        kvs,
                                    },
                                ),
                            ),
                        }
                    })
                    .collect();
                return Ok(tonic::Response::new(TxnResponse {
                    header: header(),
                    succeeded: true,
                    responses,
                }));
            }
            if self.mode >= 4 && !request.success.is_empty() {
                self.commits.lock().unwrap().push(request.clone());
                let responses = request
                    .success
                    .iter()
                    .map(|op| {
                        let Some(Request::RequestRange(range)) = &op.request else {
                            panic!("assignment acceptance must be read only");
                        };
                        let owner = !range.range_end.is_empty();
                        let mut key = range.key.clone();
                        if owner {
                            assert_eq!(
                                (range.sort_order, range.sort_target, range.limit),
                                (1, 2, 1)
                            );
                            key.extend_from_slice(b"/elected");
                        }
                        crate::etcdserverpb::ResponseOp {
                            response: Some(
                                crate::etcdserverpb::response_op::Response::ResponseRange(
                                    RangeResponse {
                                        header: header(),
                                        kvs: vec![KeyValue {
                                            key,
                                            create_revision: if owner { 3 } else { 50 },
                                            mod_revision: if self.mode == 7 && !owner {
                                                49
                                            } else {
                                                50
                                            },
                                            lease: if owner || self.mode == 6 { 4 } else { 0 },
                                            value: if range.keys_only {
                                                Vec::new()
                                            } else if owner {
                                                if self.mode == 5 {
                                                    b"other".to_vec()
                                                } else {
                                                    b"coordinator".to_vec()
                                                }
                                            } else {
                                                b"work".to_vec()
                                            },
                                            ..Default::default()
                                        }],
                                    },
                                ),
                            ),
                        }
                    })
                    .collect();
                if self.mode == 8 {
                    self.invalid.store(true, Ordering::SeqCst);
                }
                let mut header = header();
                if self.mode == 9 {
                    header.as_mut().unwrap().cluster_id = 8;
                }
                return Ok(tonic::Response::new(TxnResponse {
                    header,
                    succeeded: self.mode != 10,
                    responses,
                }));
            }
            if !request.success.is_empty() {
                self.commits.lock().unwrap().push(request);
                self.entered.notify_one();
                if self.mode == 0 {
                    std::future::pending::<()>().await;
                }
                return Ok(tonic::Response::new(TxnResponse {
                    header: header(),
                    succeeded: self.mode == 2,
                    responses: vec![],
                }));
            }
            Ok(tonic::Response::new(TxnResponse {
                header: header(),
                succeeded: request.compare.is_empty()
                    || !self.invalid.load(Ordering::SeqCst)
                    || (self.mode == 11
                        && request.compare.iter().all(|check| {
                            !check.key.starts_with(b"/tidb/ticdc-rs/test/maintainers/")
                        })),
                responses: vec![],
            }))
        }
    }
    struct Fixture {
        authority: Authority,
        state: State,
        tasks: Vec<JoinHandle<()>>,
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            for task in &self.tasks {
                task.abort();
            }
        }
    }
    async fn fixture(mode: u8) -> Fixture {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = State {
            mode,
            entered: Arc::default(),
            invalid: Arc::default(),
            commits: Arc::default(),
        };
        let (send, receive) = mpsc::channel(8);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if send.send(Ok::<_, std::io::Error>(stream)).await.is_err() {
                    break;
                }
            }
        });
        let service = state.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(KvServer::new(service))
                .serve_with_incoming(ReceiverStream::new(receive))
                .await
                .unwrap();
        });
        let authority = Authority {
            tls: Default::default(),
            client: KvClient::connect(format!("http://{address}"))
                .await
                .unwrap(),
            lease_client: LeaseClient::connect(format!("http://{address}"))
                .await
                .unwrap(),
            checks: vec![],
            etcd_cluster: 7,
            epoch: 3,
            coordinator_epoch: 3,
            capture_id: "coordinator".into(),
            local_capture_id: "coordinator".into(),
            cdc_cluster: "test".into(),
            failed: watch::channel(false).0,
            ancestors: Vec::new(),
        };
        Fixture {
            authority,
            state,
            tasks: vec![accept, server],
        }
    }
    pub(crate) async fn test_coordinator_assignment() -> (Authority, Authority, impl FnOnce(), impl Drop) {
        let mut fixture = fixture(2).await;
        fixture.authority.capture_id = "worker".into();
        let coordinator = fixture.authority.clone();
        let mut assignment = coordinator.child();
        assignment.checks.push(compare(b"old-guard", 2, TargetUnion::ModRevision(10)));
        let invalid = fixture.state.invalid.clone();
        invalid.store(true, Ordering::SeqCst);
        (coordinator, assignment, move || invalid.store(false, Ordering::SeqCst), fixture)
    }
    #[tokio::test]
    async fn assignment_point_read_progresses_while_the_data_worker_is_busy() {
        // Match production by opening the channel on the lease runtime.
        let fixture = lease_io::handle()
            .unwrap()
            .spawn(fixture(14))
            .await
            .unwrap();
        let key = fixture.authority.assignment_key("feed");
        let read = fixture.authority.read_assignment(key.clone()).unwrap();
        let until = Instant::now() + RPC;
        // Deliberately never yield this current-thread runtime to the RPC.
        while !read.is_finished() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(read.is_finished());
        let response = read.await.unwrap().unwrap();
        assert_eq!(response.kvs.len(), 1);
        assert_eq!(response.kvs[0].key, key);
        assert_eq!(response.kvs[0].mod_revision, 50);
        assert_eq!(response.kvs[0].value, b"existing-work");
    }

    #[tokio::test]
    async fn a_stalled_assignment_read_still_observes_the_rpc_deadline() {
        let fixture = fixture(15).await;
        let error = tokio::time::timeout(RPC * 2, fixture.authority.assignment("feed"))
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.is::<tokio::time::error::Elapsed>());
        assert!(fixture.state.commits.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn coordinator_placement_snapshot_uses_one_fenced_read() {
        let mut fixture = fixture(4).await;
        let authority = &mut fixture.authority;
        authority
            .checks
            .push(compare(b"local-owner", 1, TargetUnion::CreateRevision(3)));
        let feeds = ["layout".into(), "topology".into()];
        let revisions = authority
            .coordinator_assignments("coordinator", 3, &feeds, true)
            .await
            .unwrap();
        assert_eq!(revisions, vec![Some((vec![], 50)); 2]);
        {
            let transactions = fixture.state.commits.lock().unwrap();
            let [txn] = transactions.as_slice() else {
                panic!("expected one guarded snapshot");
            };
            assert_eq!(txn.compare, authority.checks);
            assert!(txn.failure.is_empty());
            assert_eq!(txn.success.len(), 3);
            for (index, op) in txn.success.iter().enumerate() {
                let Some(Request::RequestRange(range)) = &op.request else {
                    panic!("expected only range reads");
                };
                assert_eq!(range.keys_only, index != 0);
            }
        }
        let records = authority
            .coordinator_assignments("coordinator", 3, &feeds, false)
            .await
            .unwrap();
        assert_eq!(records, vec![Some((b"work".to_vec(), 50)); 2]);
    }

    #[tokio::test]
    async fn coordinator_placement_snapshot_fences_only_a_failed_local_compare() {
        for (mode, fenced) in [(5, false), (6, false), (10, true)] {
            let fixture = fixture(mode).await;
            assert!(fixture
                .authority
                .coordinator_assignments("coordinator", 3, &["layout".into()], true)
                .await
                .is_err());
            assert_eq!(*fixture.authority.failed.borrow(), fenced);
        }
    }

    #[tokio::test]
    async fn cohort_bindings_coread_common_keys_and_keep_sibling_failure_independent() {
        let fixture = fixture(11).await;
        let groups = vec![
            (
                fixture.authority.clone(),
                vec![("layout".into(), 50), ("hint-a".into(), 50)],
            ),
            (
                fixture.authority.clone(),
                vec![("layout".into(), 50), ("hint-b".into(), 50)],
            ),
        ];
        let children = Authority::bind_assignment_groups(&groups).await.unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].success.len(), 3);
        }
        assert!(children[0]
            .checks
            .iter()
            .any(|c| c.key == fixture.authority.assignment_key("hint-a")));
        assert!(!children[0]
            .checks
            .iter()
            .any(|c| c.key == fixture.authority.assignment_key("hint-b")));
        assert!(children[1]
            .checks
            .iter()
            .any(|c| c.key == fixture.authority.assignment_key("hint-b")));
        children[0].fail();
        assert!(children[0].check().await.is_err());
        children[1].check().await.unwrap();
        fixture.authority.check().await.unwrap();
        let mut conflicting = groups.clone();
        conflicting[1].1[0].1 += 1;
        assert!(Authority::bind_assignment_groups(&conflicting)
            .await
            .is_err());
        let mut stale = groups.clone();
        for (_, bindings) in &mut stale {
            bindings[0].1 = 49;
        }
        let error = Authority::bind_assignment_groups(&stale)
            .await
            .err()
            .unwrap();
        assert!(error.is::<AssignmentChanged>());
        fixture.authority.check().await.unwrap();
        assert!(Authority::bind_assignment_groups(&[]).await.is_err());
    }

    #[tokio::test]
    async fn cohort_acceptance_checks_shared_owner_and_retains_only_each_own_role() {
        let fixture = fixture(4).await;
        let roles = vec![
            ("role-a".into(), 50, "coordinator".into(), 3),
            ("role-b".into(), 50, "coordinator".into(), 3),
        ];
        let children = fixture.authority.assigned_many(&roles).await.unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].success.len(), 3);
        }
        for (i, child) in children.iter().enumerate() {
            assert!(child
                .checks
                .iter()
                .any(|c| c.key == fixture.authority.assignment_key(&roles[i].0)));
            assert!(!child
                .checks
                .iter()
                .any(|c| c.key == fixture.authority.assignment_key(&roles[1 - i].0)));
        }
        children[0].fail();
        children[1].check().await.unwrap();
        fixture.authority.check().await.unwrap();
        assert!(fixture
            .authority
            .assigned_many(&[roles[0].clone(), roles[0].clone()])
            .await
            .is_err());
        for mode in [5, 6, 7, 8, 9, 10] {
            let fixture = self::fixture(mode).await;
            assert!(
                fixture.authority.assigned_many(&roles).await.is_err(),
                "mode {mode}"
            );
        }
    }

    #[tokio::test]
    async fn uncertain_cohort_commit_fences_all_submitters_but_known_rejection_does_not() {
        let fixture = fixture(12).await;
        let members = vec![
            (fixture.authority.child(), "a".into(), b"one".to_vec()),
            (fixture.authority.child(), "b".into(), b"two".to_vec()),
        ];
        let submitted = members.clone();
        let task = tokio::spawn(async move { Authority::assign_many(&submitted, "worker").await });
        tokio::time::timeout(RPC, fixture.state.entered.notified())
            .await
            .unwrap();
        task.abort();
        assert!(task.await.err().unwrap().is_cancelled());
        assert!(members.iter().all(|(a, _, _)| *a.failed.borrow()));
        fixture.authority.check().await.unwrap();
        let fixture = self::fixture(13).await;
        let members = vec![
            (fixture.authority.child(), "a".into(), b"one".to_vec()),
            (fixture.authority.child(), "b".into(), b"two".to_vec()),
        ];
        let error = Authority::assign_many(&members, "worker")
            .await
            .err()
            .unwrap();
        assert!(error.is::<OwnershipChanged>());
        assert!(members.iter().all(|(a, _, _)| !*a.failed.borrow()));
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn routing_snapshot_uses_one_read_and_preserves_each_revision_value_and_absence() {
        use crate::etcdserverpb::{response_op::Response, ResponseOp};
        let mut fixture = fixture(11).await;
        let registration = compare(b"registration", 4, TargetUnion::Lease(12));
        fixture.authority.checks.push(registration.clone());
        let bindings = vec![("layout".into(), 50), ("catalog".into(), 50)];
        let bound = fixture.authority.bind_assignments(&bindings).await.unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].success.len(), bindings.len());
            assert!(requests[0]
                .success
                .iter()
                .all(|op| matches!(op.request, Some(Request::RequestRange(_)))));
        }
        assert_eq!(
            fixture
                .authority
                .assignments(
                    &bindings
                        .iter()
                        .map(|(name, _)| name.clone())
                        .collect::<Vec<_>>()
                )
                .await
                .unwrap(),
            vec![Some((b"work".to_vec(), 50)), Some((b"work".to_vec(), 50))]
        );
        assert!(fixture.authority.assignments(&[]).await.is_err());
        assert!(fixture
            .authority
            .assignments(&(0..129).map(|n| n.to_string()).collect::<Vec<_>>())
            .await
            .is_err());
        assert!(bound.checks.contains(&registration));
        for (feed, revision) in &bindings {
            let key = fixture.authority.assignment_key(feed);
            assert!(bound.checks.contains(&compare(
                &key,
                2,
                TargetUnion::ModRevision(*revision as i64)
            )));
            assert!(bound
                .checks
                .contains(&compare(&key, 3, TargetUnion::Value(b"work".to_vec()))));
        }
        bound.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(bound.check().await.is_err());
        fixture.authority.check().await.unwrap();

        let key = b"present".to_vec();
        let missing = b"missing".to_vec();
        let record = KeyValue {
            key: key.clone(),
            value: b"value".to_vec(),
            mod_revision: 10,
            ..Default::default()
        };
        let response = |records| ResponseOp {
            response: Some(Response::ResponseRange(RangeResponse {
                header: header(),
                kvs: records,
            })),
        };
        let keys = [(key.clone(), 10), (missing.clone(), 0)];
        let checks = assignment_snapshot_checks(
            &keys,
            vec![response(vec![record.clone()]), response(vec![])],
        )
        .unwrap();
        assert_eq!(
            checks,
            vec![
                compare(&key, 2, TargetUnion::ModRevision(10)),
                compare(&key, 3, TargetUnion::Value(b"value".to_vec())),
                compare(&missing, 2, TargetUnion::ModRevision(0))
            ]
        );
        assert!(assignment_snapshot_checks(&keys, vec![response(vec![record.clone()])]).is_err());
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 10)],
            vec![ResponseOp { response: None }]
        )
        .is_err());
        for bad in [
            KeyValue {
                key: missing.clone(),
                ..record.clone()
            },
            KeyValue {
                lease: 9,
                ..record.clone()
            },
            KeyValue {
                mod_revision: 0,
                ..record.clone()
            },
            KeyValue {
                mod_revision: 11,
                ..record.clone()
            },
        ] {
            assert!(
                assignment_snapshot_checks(&[(key.clone(), 10)], vec![response(vec![bad])])
                    .is_err()
            );
        }
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 0)],
            vec![response(vec![record.clone()])]
        )
        .is_err());
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 10)],
            vec![response(vec![record.clone(), record.clone()])]
        )
        .is_err());
        assert!(assignment_snapshot_checks(
            &[(key.clone(), 10), (key.clone(), 10)],
            vec![response(vec![record.clone()]), response(vec![record])]
        )
        .is_err());
        assert!(
            assignment_snapshot_checks(&[(missing, u64::MAX)], vec![response(vec![])]).is_err()
        );
    }
    #[tokio::test]
    async fn catalog_revision_cohort_fences_mixed_hints_without_exhausting_etcd_compares() {
        let mut fixture = fixture(11).await;
        let barrier = compare(b"routing-barrier", 2, TargetUnion::ModRevision(9));
        fixture.authority.checks.push(barrier.clone());
        let bindings = (1..=64)
            .map(|table| {
                (
                    format!("feed/placement/{table}"),
                    if table % 2 == 0 { table } else { 0 },
                )
            })
            .collect::<Vec<_>>();
        let child = fixture
            .authority
            .bind_assignment_revisions(&bindings)
            .await
            .unwrap();
        assert_eq!(child.checks.len(), 65);
        assert!(child.checks.contains(&barrier));
        for (key, revision) in &bindings {
            assert!(child.checks.contains(&compare(
                &fixture.authority.assignment_key(key),
                2,
                TargetUnion::ModRevision(*revision as i64)
            )));
        }
        child.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(child.check().await.is_err());
        assert!(fixture
            .authority
            .bind_assignment_revisions(&bindings)
            .await
            .err()
            .unwrap()
            .is::<AssignmentChanged>());
        fixture.authority.check().await.unwrap();
        assert!(!*fixture.authority.failed.borrow());
        assert!(fixture
            .authority
            .bind_assignment_revisions(&[])
            .await
            .is_err());
        assert!(fixture
            .authority
            .bind_assignment_revisions(&[("hint".into(), u64::MAX)])
            .await
            .is_err());
        fixture.authority.checks.extend((0..56).map(|n| {
            compare(
                format!("ancestor{n}").as_bytes(),
                2,
                TargetUnion::ModRevision(1),
            )
        }));
        assert!(fixture
            .authority
            .bind_assignment_revisions(&bindings)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn an_explicit_hint_fences_the_absence_cohort_but_keeps_its_parent_and_barrier_live() {
        let mut fixture = fixture(11).await;
        let barrier = compare(b"routing-barrier", 2, TargetUnion::ModRevision(9));
        fixture.authority.checks.push(barrier.clone());
        let feeds = vec![
            "7:managed:c:f/placement/1".into(),
            "7:managed:c:f/placement/2".into(),
        ];
        let child = fixture
            .authority
            .bind_absent_assignments(&feeds)
            .await
            .unwrap();
        assert!(child.checks.contains(&barrier));
        for feed in &feeds {
            assert!(child.checks.contains(&compare(
                &fixture.authority.assignment_key(feed),
                2,
                TargetUnion::ModRevision(0)
            )));
        }
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(child.check().await.is_err());
        assert!(fixture
            .authority
            .bind_absent_assignments(&feeds)
            .await
            .is_err());
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
        let too_many = (0..65).map(|n| format!("hint{n}")).collect::<Vec<_>>();
        assert!(fixture
            .authority
            .bind_absent_assignments(&too_many)
            .await
            .is_err());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn assignment_acceptance_coreads_owner_and_work_under_registration_and_rechecks_child() {
        let mut fixture = fixture(4).await;
        fixture.authority.local_capture_id = "worker".into();
        let registration = compare(b"registration", 4, TargetUnion::Lease(12));
        fixture.authority.checks.push(registration.clone());
        let assigned = fixture
            .authority
            .assigned("7:managed:c:f", 50, "coordinator", 3)
            .await
            .unwrap();
        {
            let requests = fixture.state.commits.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].compare, vec![registration.clone()]);
            assert_eq!(requests[0].success.len(), 2);
            assert_eq!((assigned.epoch, assigned.coordinator_epoch), (50, 3));
            assert_eq!(assigned.local_capture_id, "worker");
            assert_eq!(assigned.capture_id, "coordinator");
            assert!(assigned.checks.contains(&registration));
            for value in [
                TargetUnion::ModRevision(50),
                TargetUnion::Value(b"work".to_vec()),
                TargetUnion::CreateRevision(3),
                TargetUnion::Lease(4),
                TargetUnion::Value(b"coordinator".to_vec()),
            ] {
                assert!(assigned
                    .checks
                    .iter()
                    .any(|c| c.target_union == Some(value.clone())));
            }
        }
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(assigned.check().await.is_err());
        assert!(!*fixture.authority.failed.borrow());
    }
    #[tokio::test]
    async fn assignment_acceptance_rejects_stale_owner_work_lease_postread_change_and_foreign_cluster(
    ) {
        // Mode8 changes the records after their atomic read, before the final
        // child compare. Only an invalid registration/cluster fences the parent.
        for mode in [5, 6, 7, 8, 9, 10] {
            let fixture = fixture(mode).await;
            assert!(
                fixture
                    .authority
                    .assigned("7:managed:c:f", 50, "coordinator", 3)
                    .await
                    .is_err(),
                "mode={mode}"
            );
            assert_eq!(
                *fixture.authority.failed.borrow(),
                matches!(mode, 9 | 10),
                "mode={mode}"
            );
        }
    }
    #[tokio::test]
    async fn cohort_intersection_retains_every_durable_and_local_failure_fence() {
        let fixture = fixture(2).await;
        let a = fixture
            .authority
            .bind_assignment("7:managed:c:f/a", 0)
            .await
            .unwrap();
        let b = fixture
            .authority
            .bind_assignment("7:managed:c:f/b", 0)
            .await
            .unwrap();
        let joined = Authority::intersect(&[a.clone(), b.clone(), a.clone()])
            .await
            .unwrap();
        assert_eq!(joined.checks.len(), a.checks.len() + b.checks.len());
        for check in a.checks.iter().chain(&b.checks) {
            assert!(joined.checks.contains(check));
        }
        b.fail();
        assert!(joined.check().await.is_err());
        a.check().await.unwrap();
        fixture.authority.check().await.unwrap();
        let b = fixture
            .authority
            .bind_assignment("7:managed:c:f/b", 0)
            .await
            .unwrap();
        let joined = Authority::intersect(&[a, b]).await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(joined.check().await.is_err());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn full_progress_cohort_retains_every_member_and_rejects_overflow() {
        let fixture = fixture(2).await;
        let mut members = Vec::new();
        for n in 0..MAX_AUTHORITY_COHORT {
            members.push(
                fixture
                    .authority
                    .bind_assignment(&format!("7:managed:c:f/range-{n}"), 0)
                    .await
                    .unwrap(),
            );
        }
        let joined = Authority::intersect(&members).await.unwrap();
        for member in &members {
            for check in &member.checks {
                assert!(joined.checks.contains(check));
            }
        }
        let mut overflow = members.clone();
        overflow.push(members[0].clone());
        assert!(Authority::intersect(&overflow).await.is_err());
        members.last().unwrap().fail();
        assert!(joined.check().await.is_err());
        members[0].check().await.unwrap();
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn progress_cohort_acceptance_bindings_and_intersection_share_the_full_bound() {
        let fixture = fixture(4).await;
        let roles = (0..MAX_AUTHORITY_COHORT)
            .map(|n| (format!("wide-role-{n}"), 50, "coordinator".into(), 3))
            .collect::<Vec<_>>();
        let accepted = fixture.authority.assigned_many(&roles).await.unwrap();
        let groups = accepted
            .into_iter()
            .enumerate()
            .map(|(n, child)| {
                (
                    child,
                    vec![("wide-catalog".into(), 50), (format!("wide-hint-{n}"), 50)],
                )
            })
            .collect::<Vec<_>>();
        let bound = Authority::bind_assignment_groups(&groups).await.unwrap();
        let joined = Authority::intersect(&bound).await.unwrap();
        assert_eq!(bound.len(), MAX_AUTHORITY_COHORT);
        for (n, child) in bound.iter().enumerate() {
            let own = fixture.authority.assignment_key(&format!("wide-hint-{n}"));
            assert!(child.checks.iter().any(|c| c.key == own));
            for check in &child.checks {
                assert!(joined.checks.contains(check));
            }
        }
        let mut overflow = roles.clone();
        overflow.push(roles[0].clone());
        assert!(fixture.authority.assigned_many(&overflow).await.is_err());
        bound.last().unwrap().fail();
        assert!(joined.check().await.is_err());
        for child in &bound[..bound.len() - 1] {
            child.check().await.unwrap();
        }
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn cohort_intersection_rejects_conflicts_context_and_unbounded_compares() {
        let fixture = fixture(2).await;
        let a = fixture
            .authority
            .bind_assignment("7:managed:c:f/a", 0)
            .await
            .unwrap();
        let mut conflict = a.child();
        conflict.checks[0].target_union = Some(TargetUnion::Version(1));
        assert!(Authority::intersect(&[a.clone(), conflict]).await.is_err());
        let mut other = a.child();
        other.coordinator_epoch += 1;
        assert!(Authority::intersect(&[a.clone(), other]).await.is_err());
        let mut large = a.child();
        for n in 0..121 {
            large.checks.push(compare(
                format!("key{n}").as_bytes(),
                0,
                TargetUnion::Version(0),
            ));
        }
        assert!(Authority::intersect(&[large]).await.is_err());
        assert!(Authority::intersect(&[]).await.is_err());
        a.check().await.unwrap();
    }
    #[tokio::test]
    async fn a_busy_native_layout_gate_skips_background_admission_without_fencing_parent() {
        let fixture = fixture(3).await;
        let attempt = tokio::time::timeout(
            Duration::from_secs(2),
            fixture.authority.try_admit("source-spans"),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(attempt.is_none());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn a_changed_routing_hint_fences_only_its_child_operation() {
        let fixture = fixture(2).await;
        let child = fixture
            .authority
            .bind_assignment("7:managed:c:f/hint", 0)
            .await
            .unwrap();
        child.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(child.check().await.is_err());
        assert!(*child.failed.borrow());
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
    }
    #[tokio::test]
    async fn a_fenced_parent_invalidates_every_derived_operation_even_if_etcd_still_matches() {
        let fixture = fixture(2).await;
        let child = fixture
            .authority
            .bind_assignment("7:managed:c:f/hint", 0)
            .await
            .unwrap();
        let grandchild = child
            .bind_assignment("7:managed:c:f/slot", 0)
            .await
            .unwrap();
        grandchild.check().await.unwrap();
        fixture.authority.fail();
        assert!(grandchild.check().await.is_err());
    }
    #[tokio::test]
    async fn cancelling_an_assignment_commit_fences_the_coordinator_with_an_uncertain_outcome() {
        let fixture = fixture(0).await;
        let authority = fixture.authority.clone();
        let request = tokio::spawn(async move {
            authority
                .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
                .await
        });
        tokio::time::timeout(Duration::from_secs(1), fixture.state.entered.notified())
            .await
            .unwrap();
        assert!(!*fixture.authority.failed.borrow());
        request.abort();
        let _ = request.await;
        assert!(*fixture.authority.failed.borrow());
        assert_eq!(fixture.state.commits.lock().unwrap().len(), 1);
    }
    #[tokio::test]
    async fn a_declined_assignment_compare_has_a_known_outcome_and_keeps_the_coordinator_alive() {
        let fixture = fixture(1).await;
        let error = fixture
            .authority
            .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
            .await
            .err()
            .unwrap();
        assert!(error.is::<OwnershipChanged>());
        assert!(!*fixture.authority.failed.borrow());
        let commits = fixture.state.commits.lock().unwrap();
        let checks = &commits[0].compare;
        assert!(checks
            .iter()
            .any(|c| c.target_union == Some(TargetUnion::CreateRevision(9))));
        assert!(checks
            .iter()
            .any(|c| c.target_union == Some(TargetUnion::Lease(4))));
        assert!(checks
            .iter()
            .any(|c| c.target_union == Some(TargetUnion::ModRevision(0))));
    }
    #[tokio::test]
    async fn a_declined_assignment_at_the_current_revision_does_not_fence_the_coordinator() {
        let fixture = fixture(14).await;
        let error = fixture
            .authority
            .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
            .await
            .err()
            .unwrap();
        assert!(error.is::<OwnershipChanged>(), "{error:#}");
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
        let commits = fixture.state.commits.lock().unwrap();
        assert!(commits
            .iter()
            .flat_map(|request| &request.compare)
            .any(|check| check.target_union == Some(TargetUnion::ModRevision(50))));
    }
    #[tokio::test]
    async fn feed_fencing_uses_the_assignment_revision_without_changing_coordinator_or_gc_identity()
    {
        let fixture = fixture(2).await;
        let assigned = fixture
            .authority
            .assign("7:managed:controller:feed", b"work".to_vec(), "worker")
            .await
            .unwrap();
        assert_eq!(assigned.epoch, 50);
        assert_eq!(assigned.coordinator_epoch, 3);
        assert_eq!(
            crate::gc_scope::Scope::new(&assigned, Some(50))
                .unwrap()
                .fence
                .owner,
            3
        );
        assigned.check().await.unwrap();
        fixture.state.invalid.store(true, Ordering::SeqCst);
        assert!(assigned.check().await.is_err());
        assert!(*assigned.failed.borrow());
        assert!(!*fixture.authority.failed.borrow());
        fixture.authority.check().await.unwrap();
    }
