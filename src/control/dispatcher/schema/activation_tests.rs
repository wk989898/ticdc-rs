    use super::*;

    #[tokio::test]
    async fn schema_discovery_client_reuses_connections_and_preserves_redirects_per_observer() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = axum::Router::new()
            .route(
                "/redirect",
                axum::routing::get(|| async { axum::response::Redirect::temporary("/ready") }),
            )
            .route(
                "/ready",
                axum::routing::get(
                    |axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<
                        std::net::SocketAddr,
                    >| async move { peer.to_string() },
                ),
            );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let tls = crate::tls::Transport::default();
        let observer = tokio::sync::OnceCell::new();
        let first = discovery_client(&observer, &tls)
            .await
            .unwrap()
            .get(format!("http://{address}/redirect"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        let second = discovery_client(&observer, &tls)
            .await
            .unwrap()
            .get(format!("http://{address}/ready"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(first, second, "discovery opened a new TCP connection");
        let successor = tokio::sync::OnceCell::new();
        let third = discovery_client(&successor, &tls)
            .await
            .unwrap()
            .get(format!("http://{address}/ready"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_ne!(first, third, "different observers shared a transport cache");
        drop(observer);
        drop(successor);
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), server)
            .await
            .unwrap()
            .unwrap();
    }

    fn request(authority: &Authority, table: i64, replica: &str) -> Request {
        let route = crate::span_sink::Route {
            table,
            replica: replica.into(),
            capture: authority.capture_id.clone(),
            span: crate::source::Span {
                table_id: table,
                start: vec![0],
                end: vec![1],
            },
            layout_revision: 1,
            catalog_revision: 1,
            hint_revision: None,
        };
        Request {
            action: Action::Create,
            feed: "7:managed:activation:test".into(),
            role: format!("activation/{replica}"),
            source: 7,
            capture: authority.capture_id.clone(),
            parent: authority.epoch,
            revision: authority.epoch + 1,
            target_revision: None,
            route,
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                ..Default::default()
            },
            staged: None,
        }
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn activation_snapshot_preserves_partitions_revisions_and_child_fences_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("activation-test-{}", uuid::Uuid::new_v4());
        let (failed, _) = watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let requests = (0..crate::presence::MAX_AUTHORITY_COHORT)
            .map(|n| request(&root, (n / 2 + 1) as i64, &format!("range-{n}")))
            .collect::<Vec<_>>();
        for req in requests.iter().step_by(2) {
            let descriptor = Descriptor {
                feed: req.feed.clone(),
                source: 7,
                table_id: req.route.table,
                table: json!({}),
                present: true,
                observed_ts: 100,
                discovered_ts: Some(100),
            };
            root.assign(
                &descriptor_key(&req.feed, req.route.table),
                serde_json::to_vec(&descriptor).unwrap(),
                &root.capture_id,
            )
            .await
            .unwrap();
        }
        let children = Authority::assign_many(
            &requests
                .iter()
                .map(|req| (root.clone(), req.role.clone(), b"work".to_vec()))
                .collect::<Vec<_>>(),
            &root.capture_id,
        )
        .await
        .unwrap();
        let members = children
            .iter()
            .zip(&requests)
            .map(|(a, r)| (a, r, 100))
            .collect::<Vec<_>>();
        // Future discoveries do not activate before their requested frontier.
        activate_cohort(
            &members
                .iter()
                .map(|(a, r, _)| (*a, *r, 99))
                .collect::<Vec<_>>(),
        )
        .await
        .unwrap();
        assert!(root
            .assignment(&activated_key(&requests[0].feed, 1))
            .await
            .unwrap()
            .is_none());
        activate_cohort(&members).await.unwrap();
        let keys = requests
            .iter()
            .step_by(2)
            .map(|r| activated_key(&r.feed, r.route.table))
            .collect::<Vec<_>>();
        let before = root.assignments(&keys).await.unwrap();
        assert!(before.iter().all(|r| r.as_ref().unwrap().0 == b"100"));
        activate_cohort(&members).await.unwrap();
        assert_eq!(root.assignments(&keys).await.unwrap(), before);
        assert!(activate_cohort(&[]).await.is_err());
        let mut oversized = members.clone();
        oversized.push(members[0]);
        assert!(activate_cohort(&oversized).await.is_err());

        let req = request(&root, 50, "stale-descriptor");
        let key = descriptor_key(&req.feed, 50);
        let marker = activated_key(&req.feed, 50);
        let descriptor = Descriptor {
            feed: req.feed.clone(),
            source: 7,
            table_id: 50,
            table: json!({}),
            present: true,
            observed_ts: 100,
            discovered_ts: Some(100),
        };
        let bytes = serde_json::to_vec(&descriptor).unwrap();
        let original = root
            .assign(&key, bytes.clone(), &root.capture_id)
            .await
            .unwrap();
        let snapshot = BTreeMap::from([
            (key.clone(), Some((bytes, original.epoch))),
            (marker.clone(), None),
        ]);
        let mut changed = descriptor;
        changed.observed_ts = 101;
        root.assign(
            &key,
            serde_json::to_vec(&changed).unwrap(),
            &root.capture_id,
        )
        .await
        .unwrap();
        assert!(activate_snapshot(&[(&root, &req, 100)], snapshot)
            .await
            .is_err());
        assert!(root.assignment(&marker).await.unwrap().is_none());
        let child = root
            .assign("activation/fenced-child", b"old".to_vec(), &root.capture_id)
            .await
            .unwrap();
        root.assign("activation/fenced-child", b"new".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(activate_cohort(&[(&child, &req, 100)]).await.is_err());
        assert!(root.assignment(&marker).await.unwrap().is_none());
        // An absent descriptor remains a no-op, including an unrelated marker.
        let absent = request(&root, 999, "absent");
        activate_cohort(&[(&root, &absent, 100)]).await.unwrap();
        assert!(root
            .assignment(&activated_key(&absent.feed, 999))
            .await
            .unwrap()
            .is_none());
        root.check().await.unwrap();
        println!("NATIVE_SCHEMA_ACTIVATION_SNAPSHOT_COMPLETE members={} partition_tables={} stale_descriptor_rejected=true stale_child_rejected=true",
            members.len(), keys.len());
        presence.close().await;
    }
