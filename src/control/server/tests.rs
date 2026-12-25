    #[test]
    fn native_duplicate_changefeed_error_keeps_the_rfc_message() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unsafe-native.json")).unwrap();
        let cases = fixture["duplicates"].as_array().unwrap();
        assert_eq!(cases.len(), 3);
        for case in cases {
            assert_eq!(
                PreflightError::already_exists(case["id"].as_str().unwrap())
                    .0
                    .unwrap(),
                case["value"]
            );
        }
    }

    #[tokio::test]
    async fn blocked_native_update_keeps_coordinator_available_and_reserves_the_feed() {
        let (mut manager, _) = manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let downstream = format!("mysql://root@{}", listener.local_addr().unwrap());
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"feed", "table":"test.t", "snapshot":false, "start_ts":10,
            "batch_size":8, "state":"stopped"
        })).unwrap();
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: manager.base.downstream.clone(),
            downstream: None,
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        let original = entry.native.as_ref().unwrap().sink_uri.clone();
        manager.manifest.feeds.insert("feed".into(), entry);
        let state = Arc::new(Mutex::new(manager));
        let request = tokio::spawn(update(
            State(state.clone()),
            Path("feed".into()),
            Query(ApiQuery::default()),
            Bytes::from(serde_json::to_vec(&json!({"sink_uri":downstream})).unwrap()),
        ));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await.unwrap().unwrap();
        let snapshot = tokio::time::timeout(Duration::from_secs(2), status(State(state.clone())))
            .await.expect("update held the coordinator lock during the SQL handshake");
        assert_eq!(snapshot.0["is_owner"], true);
        let error = pause(State(state.clone()), Path("feed".into()), Query(ApiQuery::default()))
            .await.unwrap_err();
        assert_eq!(error.0, StatusCode::CONFLICT);
        assert!(!request.is_finished());
        drop(socket);
        assert!(tokio::time::timeout(Duration::from_secs(2), request)
            .await.unwrap().unwrap().is_err());
        let mut manager = state.lock().await;
        assert_eq!(manager.manifest.feeds["feed"].native.as_ref().unwrap().sink_uri, original);
        assert!(manager.reserve_lifecycle("feed").is_ok());
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn blocked_native_resume_keeps_coordinator_available_and_reserves_the_feed() {
        let (mut manager, _) = manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let downstream = format!("mysql://root@{}", listener.local_addr().unwrap());
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"feed", "table":"test.t", "snapshot":false, "start_ts":10,
            "batch_size":8, "state":"stopped"
        })).unwrap();
        entry.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: downstream.clone(),
            downstream: Some(downstream),
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        manager.manifest.feeds.insert("feed".into(), entry);
        let state = Arc::new(Mutex::new(manager));
        let request = tokio::spawn(resume_native(
            State(state.clone()), Path("feed".into()), Query(ApiQuery::default()), Bytes::new(),
        ));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await.unwrap().unwrap();
        let snapshot = tokio::time::timeout(Duration::from_secs(2), status(State(state.clone())))
            .await.expect("resume held the coordinator lock during the SQL handshake");
        assert!(snapshot.0["is_owner"].as_bool().unwrap());
        let error = pause(State(state.clone()), Path("feed".into()), Query(ApiQuery::default()))
            .await.unwrap_err();
        assert_eq!(error.0, StatusCode::CONFLICT);
        assert!(!request.is_finished());
        drop(socket);
        assert!(tokio::time::timeout(Duration::from_secs(2), request)
            .await.unwrap().unwrap().is_err());
        let manager = state.lock().await;
        assert!(!manager.lifecycle_reserved("feed"));
        assert_eq!(manager.manifest.feeds["feed"].state, "stopped");
        fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn cli_persistent_flags_before_changefeed_action_keep_their_values() {
        for input in [
            vec!["--changefeed-id", "feed", "--keyspace", "default"],
            vec!["-c", "feed", "-k", "default"],
            vec!["-cfeed", "-kdefault"],
            vec!["-c=feed", "-k=default"],
        ] {
            let mut args = vec!["cli", "--user", "alice", "changefeed"];
            args.extend(input.clone());
            args.extend(["pause", "--server", "http://127.0.0.1:8300"]);
            let args = args.into_iter().map(str::to_owned).collect::<Vec<_>>();
            let result = management_cli_args(&args).unwrap();
            let expected = ["cli", "changefeed", "pause", "--user", "alice"]
                .into_iter()
                .chain(input)
                .chain(["--server", "http://127.0.0.1:8300"])
                .map(str::to_owned)
                .collect::<Vec<_>>();
            assert_eq!(result, expected);
        }
        let invalid = ["cli", "capture", "--changefeed-id", "feed", "list"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        assert!(management_cli_args(&invalid).is_err());
    }

    #[test]
    fn startup_sql_io_failures_retry_without_hiding_configuration_or_protocol_errors() {
        for kind in [
            std::io::ErrorKind::TimedOut,
            std::io::ErrorKind::ConnectionReset,
            std::io::ErrorKind::ConnectionRefused,
            std::io::ErrorKind::UnexpectedEof,
            std::io::ErrorKind::BrokenPipe,
        ] {
            assert!(super::startup_retryable(
                &sqlx::Error::Io(kind.into()).into()
            ));
        }
        assert!(!super::startup_retryable(
            &sqlx::Error::Protocol("invalid packet".into()).into()
        ));
        assert!(!super::startup_retryable(&sqlx::Error::RowNotFound.into()));
        assert!(!super::startup_retryable(
            &sqlx::Error::Configuration("invalid DSN".into()).into()
        ));
        assert!(!super::startup_retryable(
            &sqlx::Error::Io(std::io::Error::other(sqlx::mysql::ExecutionTimeout)).into()
        ));
        assert!(!super::startup_retryable(&anyhow::anyhow!(
            "source cluster changed"
        )));
    }

    #[tokio::test]
    async fn startup_source_http_and_grpc_transport_errors_retry_but_http_status_and_invalid_rpc_do_not(
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4];
            socket.read_exact(&mut request).await.unwrap();
            socket
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let status = client
            .get(&url)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap_err();
        server.await.unwrap();
        assert!(!super::startup_retryable(&status.into()));
        let connection = client.get(&url).send().await.unwrap_err();
        assert!(connection.is_connect());
        assert!(super::startup_retryable(
            &anyhow::Error::from(connection).context("source catalog request")
        ));
        for code in [tonic::Code::Unavailable, tonic::Code::DeadlineExceeded] {
            assert!(super::startup_retryable(
                &tonic::Status::new(code, "source temporarily unavailable").into()
            ));
        }
        assert!(!super::startup_retryable(
            &tonic::Status::invalid_argument("invalid source request").into()
        ));
    }
    use super::*;

    #[tokio::test]
    async fn oversized_manifest_does_not_fence_existing_workers() {
        let (mut manager, failed) = manager();
        manager.persist(manager.manifest.clone()).await.unwrap();
        let original = fs::read(manager.directory.join("changefeeds.json")).unwrap();
        let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
        manager.shared = Some(crate::presence::ManifestStore::pending_test_store(channel));
        let (stop, stopped) = watch::channel(false);
        manager.workers.insert("existing".into(), Running {
            stop,
            task: tokio::spawn(std::future::pending()),
            ready: watch::channel(true).1,
            operation: None,
        });
        let mut next = manager.manifest.clone();
        next.binding.downstream = "x".repeat(1 << 20);
        let error = manager.persist(next).await.unwrap_err();
        assert_eq!(ApiError::from(error).0, StatusCode::PAYLOAD_TOO_LARGE);
        assert!(!manager.closing && !*failed.borrow() && !*stopped.borrow());
        assert!(manager.workers["existing"].acknowledged());
        assert_eq!(fs::read(manager.directory.join("changefeeds.json")).unwrap(), original);
        manager.workers.remove("existing").unwrap().task.abort();
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[tokio::test]
    async fn feed_lists_keep_the_coordinator_available_during_downstream_failure() {
        let (mut manager, _) = manager();
        let directory = manager.directory.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        manager.base.downstream = format!("mysql://root@{}", listener.local_addr().unwrap());
        let legacy: Entry = serde_json::from_value(json!({
            "id":"legacy", "table":"test.t", "snapshot":false, "start_ts":10, "batch_size":8, "state":"normal"
        })).unwrap();
        let mut native = legacy.clone();
        native.id = "native".into();
        native.native = Some(crate::native_create::Feed {
            ordered_transactions: false,
            sink_uri: manager.base.downstream.clone(),
            downstream: Some(manager.base.downstream.clone()),
            replica: crate::config_binding::replica_defaults(),
            created_at: String::new(),
            gid: crate::native_create::Gid::new(),
            epoch: None,
            creator_version: None,
        });
        manager.manifest.feeds.insert(legacy.id.clone(), legacy);
        manager.manifest.feeds.insert(native.id.clone(), native);
        let state = Arc::new(Mutex::new(manager));

        // A native list uses coordinator checkpoints even though the SQL
        // endpoint would stall before sending its first packet.
        let summary = tokio::time::timeout(
            Duration::from_secs(1),
            list_native(State(state.clone()), Query(ApiQuery::default()), None),
        ).await.unwrap().unwrap().0;
        assert_eq!(summary["total"], 2);
        assert_eq!(summary["items"][1]["checkpoint_tso"], 10);

        let request = tokio::spawn(list(State(state.clone()), Query(ApiQuery::default())));
        let (socket, _) = tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await.unwrap().unwrap();
        let guard = tokio::time::timeout(Duration::from_secs(1), state.lock()).await.unwrap();
        assert!(!request.is_finished());
        drop(guard);
        drop(socket);
        let detail = request.await.unwrap().unwrap().0;
        assert_eq!(detail["total"], 2);
        assert_eq!(detail["items"][0]["id"], "legacy");
        assert!(detail["items"][0]["query_error"].is_string());
        assert_eq!(detail["items"][1]["checkpoint_tso"], 10);
        drop(state);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn native_missing_delete_is_idempotent_and_retains_other_admission_checks() {
        let (manager, _failure) = manager();
        let directory = manager.directory.clone();
        let state = Arc::new(Mutex::new(manager));
        let response = remove(
            State(state.clone()),
            Path("missing-feed".into()),
            Query(ApiQuery::default()),
            "/api/v2/changefeeds/missing-feed".parse().unwrap(),
        )
        .await;
        assert_eq!(response.ok().unwrap().0, json!({}));
        let error = remove(
            State(state.clone()),
            Path("missing-feed".into()),
            Query(ApiQuery::default()),
            "/api/rust/changefeeds/missing-feed".parse().unwrap(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.0, StatusCode::NOT_FOUND);
        let invalid = remove(
            State(state.clone()),
            Path("bad/id".into()),
            Query(ApiQuery::default()),
            "/api/v2/changefeeds/bad/id".parse().unwrap(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(invalid.0, StatusCode::BAD_REQUEST);
        state.lock().await.closing = true;
        let stopped = remove(
            State(state.clone()),
            Path("missing-feed".into()),
            Query(ApiQuery::default()),
            "/api/v2/changefeeds/missing-feed".parse().unwrap(),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(stopped.0, StatusCode::SERVICE_UNAVAILABLE);
        drop(state);
        fs::remove_dir_all(directory).unwrap();
    }

    pub(super) fn manager() -> (Manager, watch::Receiver<bool>) {
        let directory = std::env::temp_dir().join(format!(
            "ticdc-rs-control-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&directory).unwrap();
        let lock = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join("controller.lock"))
            .unwrap();
        lock.try_lock().unwrap();
        let (fatal, rx) = watch::channel(false);
        let base = Config {
            kafka_capture_addr: String::new(),
            kafka_identity: None,
            authority: None,
            gc_revision: None,
            gc_ttl: crate::source::gc_compat::TTL,
            pd_binding: Default::default(),
            keyspace: None,
            tls: Default::default(),
            upstream: "mysql://root@source:4000".into(),
            downstream: "mysql://root@sink:4001".into(),
            pd: "http://pd:2379".into(),
            status: "http://source:10080".into(),
            table: "test.items".into(),
            snapshot: true,
            checkpoint_override: false,
            start_ts: None,
            target_ts: 0,
            error_stuck_duration: crate::retry::DEFAULT_LIMIT,
            force_replicate: false,
            txn_order_tables: None,
            event_filter: Default::default(),
            table_route: Default::default(),
            syncpoint: None,
            ordered_transactions: false,
            sql_progress: None,
            span_sinks: false,
            balance_move_batch_size: 1024,
            coordinator_check_balance_interval: Duration::from_secs(15),
            coordinator_max_task_concurrency: 10,
            region_split: None,
            redo_table_scheduling: false,
            redo_flush_interval: None,
            redo_collector_batch_count: None,
            allow_missing_targets: false,
            output_raw_change_event: false,
            bdr_mode: false,
            collector_batch: None,
            integrity: crate::integrity::Spec::default(),
            mq: None,
            sorter: crate::sorter::Spec::default(),
            batch_size: 8,
            sorter_dir: None,
            encryption: None,
            payload_cache: None,
            node_store: None,
            local_readers: Default::default(),
        };
        let binding = Binding {
            kernel: crate::kernel::Kind::Classic,
            upstream: base.upstream.clone(),
            downstream: base.downstream.clone(),
            pd: base.pd.clone(),
            status: base.status.clone(),
            cluster_id: 1,
            cdc_cluster_id: "default".into(),
        };
        (
            Manager {
                coordinator_operations: coordinator_schedule::Operations::new(base.coordinator_max_task_concurrency).unwrap(),
                next_basic_schedule: std::time::Instant::now(),
                next_drain_schedule: std::time::Instant::now(),
                capture_drain: None,
                drain_session: None,
                operation_cursor: None,
                coordinator_balance: coordinator_schedule::Schedule::new(
                    base.coordinator_check_balance_interval,
                ),
                base,
                address: "127.0.0.1:8300".into(),
                manifest: Manifest {
                    sorter_txn: false,
                    gc_keyspaces: BTreeSet::new(),
                    scoped_identity_version: None,
                    version: 1,
                    controller_id: "controller-test".into(),
                    binding,
                    feeds: BTreeMap::new(),
                },
                shared: None,
                native_records: BTreeMap::new(),
                gc_updates: watch::channel(None).0,
                directory,
                _lock: lock,
                workers: BTreeMap::new(),
                lifecycle: BTreeMap::new(),
                lifecycle_reservations: BTreeMap::new(),
                recovery: recovery::Recovery::default(),
                placements: BTreeMap::new(),
                stats: BTreeMap::new(),
                delivery: BTreeMap::new(),
                published: BTreeMap::new(),
                progress_retry: BTreeMap::new(),
                finishing: BTreeSet::new(),
                bootstraps: BTreeMap::new(),
                closing: false,
                fatal,
            },
            rx,
        )
    }
    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn shared_sink_admission_releases_manager_and_rechecks_create_name() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("sink-admission-{}", uuid::Uuid::new_v4());
        let (mut manager, _failed) = manager();
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &cluster,
            &manager.address,
            manager.fatal.clone(),
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        manager.base.authority = Some(presence.authority().unwrap());
        let directory = manager.directory.clone();
        let uri = format!("file://{}", directory.join("sink").display());
        let replica = json!({"filter":{"rules":["test.*"]}});
        let peer: Entry = serde_json::from_value(json!({
            "id":"peer", "table":"", "filter":crate::native_create::filter(&replica).unwrap(),
            "snapshot":false, "start_ts":10, "target_ts":0, "batch_size":8,
            "state":"normal", "storage":crate::storage::Spec::native(&uri, &replica).unwrap()
        }))
        .unwrap();
        manager.manifest.feeds.insert("peer".into(), peer.clone());
        let state = Mutex::new(manager);
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let request = json!({"sink_uri":uri,"start_ts":10});
        let gid = crate::native_create::Gid::new();
        let (waiting, ()) = tokio::join!(
            reserve_sink_admission(
                &state,
                state.lock().await,
                &mut pd,
                CreateAdmission {
                    id: "contender",
                    name: "contender",
                    namespace: "default",
                    gid: &gid,
                    request: &request,
                    replica: &replica,
                },
                10,
            ),
            async {
                let mut manager = tokio::time::timeout(Duration::from_secs(2), state.lock())
                    .await
                    .expect("a pending sink group must leave the manager available");
                let mut winner = peer;
                winner.id = "contender".into();
                manager.manifest.feeds.insert("contender".into(), winner);
            },
        );
        let error = waiting.err().expect("duplicate changefeed admitted");
        assert_eq!(
            error.0.unwrap()["error_code"],
            "CDC:ErrChangeFeedAlreadyExists"
        );
        presence.close().await;
        drop(state);
        fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test]
    async fn disconnected_pause_keeps_the_exact_inflight_worker_joinable() {
        let (mut manager, _) = manager();
        let (stop, _rx) = watch::channel(false);
        let done = Arc::new(tokio::sync::Notify::new());
        let operation = done.clone();
        manager.workers.insert(
            "test".into(),
            Running {
                stop,
                ready: watch::channel(true).1,
                operation: None,
                task: tokio::spawn(async move {
                    operation.notified().await;
                    Ok(())
                }),
            },
        );
        // Simulate the HTTP handler being dropped while DDL is still running.
        assert!(manager.workers["test"].acknowledged());
        assert!(
            tokio::time::timeout(Duration::from_millis(20), manager.stop("test"))
                .await
                .is_err()
        );
        assert!(manager.workers.contains_key("test"));
        assert!(*manager.workers["test"].stop.borrow());
        assert!(!manager.workers["test"].acknowledged());
        done.notify_one();
        manager.stop("test").await.unwrap();
        assert!(manager.workers.is_empty());
        fs::remove_dir_all(&manager.directory).unwrap();
    }
    #[tokio::test]
    async fn disconnected_mutations_keep_their_durable_state_when_workers_finish() {
        let (mut manager, _) = manager();
        for state in ["stopped", "removing"] {
            let (stop, _) = watch::channel(true);
            let task = tokio::spawn(async { Ok(()) });
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
            manager.manifest.feeds.insert(
                state.into(),
                Entry {
                    mq_rebind: None,
                    storage_scope_update: None,
                    broker_scope_update: None,
                    keyspace: None,
                    native: None,
                    checkpoint_override: None,
                    resume: None,
                    id: state.into(),
                    table: format!("test.{state}"),
                    filter: None,
                    redo: None,
                    generation: None,
                    draining: false,
                    snapshot: true,
                    start_ts: None,
                    target_ts: 0,
                    kafka: None,
                    pulsar: None,
                    storage: None,
                    sink_plugin: None,
                    force_replicate: false,
                    integrity: crate::integrity::Spec::default(),
                    sorter: crate::sorter::Spec::default(),
                    batch_size: 8,
                    state: state.into(),
                    error: None,
                    last_error: None,
                },
            );
            manager.workers.insert(state.into(), Running { stop, task, ready: watch::channel(true).1, operation: None });
        }
        manager.persist(manager.manifest.clone()).await.unwrap();
        manager.reap().await.unwrap();
        assert!(manager.workers.is_empty());
        for state in ["stopped", "removing"] {
            assert_eq!(manager.manifest.feeds[state].state, state);
        }
        let saved: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        assert_eq!(saved.feeds["removing"].state, "removing");
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn finished_worker_persists_success_and_maintenance_does_not_relaunch_it() {
        let (mut manager, _) = manager();
        manager.manifest.feeds.insert(
            "bounded".into(),
            serde_json::from_value(json!({
                "id":"bounded", "table":"test.t", "snapshot":false, "start_ts":10,
                "target_ts":20, "batch_size":8, "state":"normal", "error":"old error"
            }))
            .unwrap(),
        );
        let (stop, _rx) = watch::channel(false);
        let task = tokio::spawn(async { Err(crate::worker::Finished.into()) });
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        manager
            .workers
            .insert("bounded".into(), Running { stop, task, ready: watch::channel(true).1, operation: None });
        manager.maintain().await.unwrap();
        let state = Arc::new(Mutex::new(manager));
        progress::round(&state).await.unwrap();
        let mut manager = state.lock().await;
        assert!(manager.workers.is_empty());
        let saved: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        assert_eq!(saved.feeds["bounded"].state, "finished");
        assert_eq!(saved.feeds["bounded"].target_ts, 20);
        assert!(saved.feeds["bounded"].error.is_none());
        assert!(saved.feeds["bounded"].last_error.is_none());
        manager.maintain().await.unwrap();
        assert!(manager.workers.is_empty());
        fs::remove_dir_all(&manager.directory).unwrap();
    }
    #[tokio::test]
    async fn cancelling_an_inflight_manifest_rpc_fences_the_controller() {
        let (mut manager, failed) = manager();
        manager.persist(manager.manifest.clone()).await.unwrap();
        let original = fs::read(manager.directory.join("changefeeds.json")).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (accepted, incoming) = tokio::sync::oneshot::channel();
        // Accept the real transport but never acknowledge its HTTP/2 request.
        let peer = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            accepted.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .unwrap()
            .connect_lazy();
        manager.shared = Some(crate::presence::ManifestStore::pending_test_store(channel));
        let mut next = manager.manifest.clone();
        next.version = 2;
        {
            let operation = manager.persist(next);
            tokio::pin!(operation);
            tokio::select! {
                result = &mut operation => panic!("RPC unexpectedly returned: {result:?}"),
                result = incoming => result.unwrap(),
            }
            // Dropping the handler future must fence even before RPC timeout.
        }
        assert!(*failed.borrow());
        assert_eq!(manager.manifest.version, 1);
        assert_eq!(
            fs::read(manager.directory.join("changefeeds.json")).unwrap(),
            original
        );
        assert!(manager.persist(manager.manifest.clone()).await.is_err());
        peer.abort();
        let _ = peer.await;
        fs::remove_dir_all(manager.directory).unwrap();
    }
    #[tokio::test]
    async fn failed_manifest_write_stops_workers_and_never_publishes_new_state() {
        let (mut manager, failed) = manager();
        let (stop, rx) = watch::channel(false);
        manager.workers.insert(
            "test".into(),
            Running {
                stop,
                ready: watch::channel(true).1,
                operation: None,
                task: tokio::spawn(async { std::future::pending().await }),
            },
        );
        manager.persist(manager.manifest.clone()).await.unwrap();
        let original = fs::read(manager.directory.join("changefeeds.json")).unwrap();
        // A directory at the temporary file path forces a real write error.
        fs::create_dir(manager.directory.join("changefeeds.tmp")).unwrap();
        let mut next = manager.manifest.clone();
        next.version = 2;
        assert!(manager.persist(next).await.is_err());
        assert!(*failed.borrow() && *rx.borrow() && manager.closing);
        assert_eq!(manager.manifest.version, 1);
        assert_eq!(
            manager
                .gc_updates
                .borrow()
                .as_ref()
                .unwrap()
                .manifest
                .version,
            1
        );
        assert_eq!(
            fs::read(manager.directory.join("changefeeds.json")).unwrap(),
            original
        );
        for (_, worker) in manager.workers {
            worker.task.abort();
        }
        fs::remove_dir_all(manager.directory).unwrap();
    }
    #[tokio::test]
    async fn only_the_build_feature_selects_transaction_dispatch_and_guards_restarts() {
        let (mut manager, _) = manager();
        for (uri, sink) in [
            (
                "mysql://root@sink:4001/",
                json!({"transaction_atomicity":"ordered"}),
            ),
            (
                "tidb://root@sink:4001/?transaction-atomicity=ordered&worker-count=8",
                json!({}),
            ),
            (
                "kafka://broker/topic",
                json!({"transaction_atomicity":"ordered"}),
            ),
        ] {
            let request = json!({"sink_uri":uri, "replica_config":{"sink":sink}});
            assert!(
                crate::replica_validation::prepare(&request, |_| async { Ok(()) })
                    .await
                    .is_err()
            );
        }
        let entry: Entry = serde_json::from_value(json!({
            "id":"sql", "table":"", "snapshot":false, "batch_size":8,
            "state":"stopped", "error":null,
            "native":{"sink_uri":"mysql://root@sink:4001/", "downstream":null,
                "replica":{}, "created_at":"test", "gid":{"high":1,"low":1}}
        }))
        .unwrap();
        for txn in [false, true] {
            let config = maintainer::project_with_mode(manager.base.clone(), &entry, txn);
            assert_eq!(config.ordered_transactions, txn);
            assert_eq!(config.span_sinks, !txn);
            assert!(!crate::sql_parallel::enabled(&config));
        }
        let manifest = &mut manager.manifest;
        manifest.feeds.clear();
        manifest.validate_sorter_mode(true).unwrap();
        manifest.feeds.insert("sql".into(), entry);
        for txn in [false, true] {
            manifest.sorter_txn = txn;
            manifest.validate_sorter_mode(txn).unwrap();
            assert!(manifest.validate_sorter_mode(!txn).is_err());
        }
        manifest.sorter_txn = false;
        let legacy = manifest
            .feeds
            .get_mut("sql")
            .unwrap()
            .native
            .as_mut()
            .unwrap();
        legacy.ordered_transactions = true;
        legacy.replica["sink"] = json!({"transaction_atomicity":"ordered"});
        manifest.validate_sorter_mode(true).unwrap();
        assert!(manifest.validate_sorter_mode(false).is_err());
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[tokio::test]
    async fn validated_native_scheduler_reaches_storage_pulsar_and_existing_sink_execution() {
        let (manager, _) = manager();
        for uri in [
            "mysql://root@sink:4001/",
            "kafka://broker:9092/scheduler?protocol=open-protocol",
            "pulsar://broker:6650/scheduler?protocol=canal-json",
            "file:///tmp/native-storage-scheduler?protocol=canal-json&enable-tidb-extension=true",
        ] {
            for across in [false, true] {
                let prepared = crate::replica_validation::prepare(
                    &json!({"sink_uri":uri,"replica_config":{"scheduler":{
                        "enable_table_across_nodes":across,"region_threshold":2
                    }}}),
                    |_| async { Ok(()) },
                )
                .await
                .unwrap();
                let ordered = crate::sql_sink::is_sql(uri) && cfg!(feature = "sorter-txn");
                crate::native_create::assert_layout_admission(&prepared.replica, uri).await;
                if ordered && across {
                    continue;
                }
                let mut entry: Entry = serde_json::from_value(json!({
                    "id":"scheduler", "table":"", "snapshot":false, "batch_size":8,
                    "state":"stopped", "error":null,
                    "native":{"sink_uri":uri,"downstream":null,
                        "replica":prepared.replica,"created_at":"test",
                        "gid":{"high":1,"low":1}}
                }))
                .unwrap();
                let sql = crate::sql_sink::is_sql(uri);
                if !sql {
                    match crate::mq::Spec::native(uri, &entry.native.as_ref().unwrap().replica)
                        .unwrap()
                    {
                        crate::mq::Spec::Kafka(spec) => entry.kafka = Some(spec),
                        crate::mq::Spec::Pulsar(spec) => entry.pulsar = Some(spec),
                        crate::mq::Spec::Storage(spec) => entry.storage = Some(spec),
                        crate::mq::Spec::Plugin(spec) => entry.sink_plugin = Some(spec),
                        crate::mq::Spec::Blackhole(_) => unreachable!(),
                    }
                }
                let config = maintainer::project(manager.base.clone(), &entry);
                assert_eq!(config.region_split.is_some(), across, "{uri}");
                if let Some(split) = config.region_split {
                    assert_eq!(split.threshold, 2, "{uri}");
                    assert_eq!(split.per_span, 2, "{uri}");
                }
                assert_eq!(config.ordered_transactions, ordered, "{uri}");
                assert_eq!(config.span_sinks, sql && !ordered, "{uri}");
                assert_eq!(config.allow_missing_targets, sql && !across, "{uri}");
                assert_eq!(config.mq.is_some(), !sql, "{uri}");
                assert!(!config.redo_table_scheduling, "{uri}");
            }
        }
        fs::remove_dir_all(manager.directory).unwrap();
    }

    #[test]
    fn native_consistency_schedules_whole_tables_without_enabling_region_splitting() {
        let (manager, _) = manager();
        let defaults: Value =
            serde_json::from_str(include_str!("../../config/preflight_config_defaults.json")).unwrap();
        let defaults = defaults["replica_config"].clone();
        let mut entry: Entry = serde_json::from_value(json!({
            "id":"test", "table":"", "snapshot":false, "batch_size":8,
            "state":"normal", "error":null,
            "redo":{"level":"eventual","storage":"file:///tmp/native-whole-redo-test"},
            "native":{"sink_uri":"mysql://root@sink:4001", "downstream":null,
                "replica":defaults,"created_at":"test","gid":{"high":1,"low":1}}
        }))
        .unwrap();
        for (key, value) in [
            ("region_threshold", 20),
            ("region_count_per_span", 100),
            ("write_key_threshold", 10 * 1024 * 1024),
        ] {
            entry.native.as_mut().unwrap().replica["scheduler"][key] = json!(value);
        }
        for (across, interval) in [(false, None), (true, Some(750))] {
            entry.native.as_mut().unwrap().replica["scheduler"]["enable_table_across_nodes"] =
                json!(across);
            entry.native.as_mut().unwrap().replica["scheduler"]["region_count_per_span"] =
                json!(if across { 20 } else { 100 });
            entry.native.as_mut().unwrap().replica["consistent"]["flush_interval"] =
                json!(interval);
            let config = maintainer::project_with_mode(manager.base.clone(), &entry, false);
            assert!(config.redo_table_scheduling);
            assert_eq!(
                config.redo_flush_interval,
                Some(Duration::from_millis(interval.unwrap_or(2000)))
            );
            assert!(!config.span_sinks);
            assert_eq!(config.region_split.is_some(), across);
            if let Some(split) = &config.region_split {
                assert_eq!(split.threshold, 20);
                assert_eq!(split.write_threshold, 10 * 1024 * 1024);
            }
        }
        entry.redo = None;
        for across in [false, true] {
            entry.native.as_mut().unwrap().replica["scheduler"]["enable_table_across_nodes"] =
                json!(across);
            entry.native.as_mut().unwrap().replica["scheduler"]["region_count_per_span"] =
                json!(if across { 20 } else { 100 });
            let ordinary = maintainer::project_with_mode(manager.base.clone(), &entry, false);
            assert!(!ordinary.redo_table_scheduling);
            assert_eq!(ordinary.redo_flush_interval, None);
            assert!(ordinary.span_sinks);
            assert_eq!(ordinary.region_split.is_some(), across);
            if let Some(split) = &ordinary.region_split {
                assert_eq!(split.threshold, 20);
                assert_eq!(split.write_threshold, 10 * 1024 * 1024);
            }
            assert_eq!(ordinary.allow_missing_targets, !across);
        }
        entry.native = None;
        entry.redo = Some(crate::redo::managed::Consistent {
            level: "eventual".into(),
            storage: "file:///tmp/legacy-whole-redo-test".into(),
            disk_quota_bytes: 1 << 30,
            compression: Default::default(),
            flush_concurrency: 1,
            retention_seconds: None,
        });
        let legacy = maintainer::project_with_mode(manager.base.clone(), &entry, false);
        assert!(!legacy.redo_table_scheduling && legacy.region_split.is_none());
        assert_eq!(legacy.redo_flush_interval, None);
        fs::remove_dir_all(manager.directory).unwrap();
    }
    #[test]
    fn mutation_requests_accept_start_ts_and_reject_unknown_fields_and_checkpoint_overrides() {
        assert!(serde_json::from_value::<Create>(
            json!({"changefeed_id":"a","table":"test.a","start_ts":1})
        )
        .is_ok());
        assert!(serde_json::from_value::<Resume>(json!({"overwrite_checkpoint_ts":1})).is_err());
        assert!(serde_json::from_value::<Create>(
            json!({"changefeed_id":"a","table":"test.a","snapshot":2})
        )
        .is_err());
        for id in ["", "../../path", "a/b", "a:b", "中文"] {
            assert!(validate_id(id).is_err());
        }
        assert!(validate_id("feed_A-1").is_ok());
        assert_eq!(
            endpoint("mysql://user:secret@127.0.0.1:4001/db").unwrap(),
            "mysql://user@127.0.0.1:4001/db"
        );
    }
    #[test]
    fn default_client_id_native_projection_keeps_the_logical_feed_and_current_capture_separate() {
        let (mut manager, _) = manager();
        let defaults: Value =
            serde_json::from_str(include_str!("../../config/preflight_config_defaults.json")).unwrap();
        let spec = crate::kafka::Spec::parse("kafka://localhost/events", vec![]).unwrap();
        let mut entry:Entry=serde_json::from_value(json!({
            "id":"orders-1","table":"","snapshot":false,"start_ts":10,"batch_size":8,"state":"normal","error":null,
            "kafka":spec,"native":{"sink_uri":"kafka://localhost/events","downstream":null,"replica":defaults["replica_config"],"created_at":"test","gid":{"high":1,"low":1}}
        })).unwrap();
        let saved = serde_json::to_value(&entry).unwrap();
        for address in ["capture-a:8300", "capture-b:8301"] {
            manager.base.kafka_capture_addr = address.into();
            let config = maintainer::project(manager.base.clone(), &entry);
            let identity = config
                .kafka_identity
                .as_ref()
                .expect("native Kafka feed identity projected");
            assert_eq!(identity.name, "orders-1");
            assert_eq!(identity.keyspace, "default");
            let runtime = config
                .mq
                .as_ref()
                .unwrap()
                .for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())
                .unwrap();
            let crate::mq::Spec::Kafka(runtime) = runtime else {
                panic!("Kafka")
            };
            assert_eq!(
                runtime.client_id(),
                format!(
                    "TiCDC_producer_{}_default_orders-1",
                    address.replace(':', "_")
                ),
                "native generated identity"
            );
            assert_eq!(
                serde_json::to_value(config.mq.as_ref().unwrap()).unwrap(),
                saved["kafka"]
            );
        }
        assert_eq!(serde_json::to_value(&entry).unwrap(), saved);
        entry.native = None;
        let legacy = maintainer::project(manager.base.clone(), &entry);
        assert!(legacy.kafka_identity.is_none());
        fs::remove_dir_all(manager.directory).unwrap();
    }
