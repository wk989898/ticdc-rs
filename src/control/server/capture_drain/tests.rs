    use super::*;
    use tower::ServiceExt;

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_capture_drain_RPC_waits_for_admitted_work_and_fences_stale_commands() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("capture-drain-rpc-{}", uuid::Uuid::new_v4());
        let (fatal_a, _failed_a) = watch::channel(false);
        let (fatal_b, failed_b) = watch::channel(false);
        let mut owner = Presence::register(&endpoint, &cluster, "127.0.0.1:1", fatal_a)
            .await
            .unwrap();
        let mut worker = Presence::register(&endpoint, &cluster, "127.0.0.1:2", fatal_b)
            .await
            .unwrap();
        assert!(owner.try_lead().await.unwrap());
        let root = owner.authority().unwrap();
        let local = Local::new(&worker.registration());
        local.observe(&root.drain_target(7).await.unwrap()).unwrap();
        let creation = local.enter(7).unwrap();
        let (manager, _) = super::super::tests::manager();
        let directory = manager.directory.clone();
        let (stop, stopping) = watch::channel(false);
        let maintainers = maintainer::Service::new(
            manager.base.clone(),
            manager.manifest.binding.clone(),
            directory.clone(),
            worker.registration(),
            stopping.clone(),
            failed_b.clone(),
        )
        .with_drain(local.clone());
        let dispatchers = crate::dispatcher::Service::new(
            manager.base.clone(),
            worker.registration(),
            7,
            directory.clone(),
            stopping,
            failed_b,
        )
        .with_drain(local.clone());
        let service = Service::new(
            7,
            worker.registration(),
            local.clone(),
            maintainers,
            dispatchers,
        );
        let active = root.begin_drain(7, &worker.capture_id).await.unwrap();
        assert!(!campaign_allowed(&worker, 7, &local).await.unwrap());
        worker.withdraw_candidate().await.unwrap();
        worker.registration().check().await.unwrap();
        root.check().await.unwrap();
        async fn call(
            service: &Service,
            root: &Authority,
            revision: u64,
            stopping: bool,
            source: u64,
        ) -> (StatusCode, Value) {
            let body = json!({"source":source,"revision":revision,"coordinator":root.capture_id,
                "coordinator_epoch":root.coordinator_epoch,"stopping":stopping});
            let response = service
                .clone()
                .router()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/api/rust/captures/drain")
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(serde_json::to_vec(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap();
            (status, serde_json::from_slice(&bytes).unwrap())
        }
        let (status, observed) = call(&service, &root, active.revision, false, 7).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(observed["remaining"], 1);
        assert_eq!(observed["observation"]["liveness"], "draining");
        assert_eq!(
            call(&service, &root, active.revision, true, 7).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            call(&service, &root, active.revision, false, 8).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(creation);
        let (status, observed) = call(&service, &root, active.revision, true, 7).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(observed["remaining"], 0);
        assert_eq!(observed["observation"]["liveness"], "stopping");
        assert!(local.enter_existing(7).is_err());
        let clear = root.clear_drain(&active).await.unwrap();
        assert_eq!(
            call(&service, &root, active.revision, true, 7).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            call(&service, &root, clear.revision, false, 7).await.0,
            StatusCode::OK
        );
        assert!(local.enter(7).is_ok());
        assert!(campaign_allowed(&worker, 7, &local).await.unwrap());
        assert!(!worker.try_lead().await.unwrap());
        stop.send_replace(true);
        drop(service);
        drop(manager);
        worker.close().await;
        owner.close().await;
        fs::remove_dir_all(directory).unwrap();
    }
