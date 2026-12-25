#[cfg(test)]
#[tokio::test]
async fn coordinator_exposes_only_confirmed_progress_for_the_current_incarnation() {
    let (mut manager, _) = super::tests::manager();
    let entry: Entry = serde_json::from_value(json!({
        "id":"test","table":"test.items","snapshot":false,"batch_size":8,
        "state":"stopped","error":null,"start_ts":100
    }))
    .unwrap();
    let saved = Record {
        identity: identity(&entry),
        checkpoint: 200,
        last_synced: 175,
    };
    manager.manifest.feeds.insert("test".into(), entry);
    manager.published.insert(
        "test".into(),
        Published {
            current: Record {
                checkpoint: 300,
                ..saved.clone()
            },
            persisted: Some(saved),
            store: None,
            flush_at: Instant::now() - Duration::from_secs(1),
            reload: false,
        },
    );

    let state = Arc::new(Mutex::new(manager));
    assert_eq!(state.lock().await.coordinator_checkpoint("test"), 200);
    assert_eq!(state.lock().await.coordinator_last_synced("test"), 175);
    round(&state).await.unwrap();
    assert_eq!(state.lock().await.coordinator_checkpoint("test"), 300);

    for token in ["rewind-1", "rewind-2"] {
        {
            let mut manager = state.lock().await;
            let mut next = manager.manifest.clone();
            let entry = next.feeds.get_mut("test").unwrap();
            entry.checkpoint_override = Some(150);
            entry.generation = Some(token.into());
            manager.persist(next).await.unwrap();
            assert_eq!(manager.coordinator_checkpoint("test"), 150);
            assert_eq!(manager.coordinator_last_synced("test"), 0);
            assert!(!manager.stats.contains_key("test"));
        }
        round(&state).await.unwrap();
        assert_eq!(state.lock().await.coordinator_checkpoint("test"), 150);

        let mut manager = state.lock().await;
        manager
            .stats
            .entry("test".into())
            .or_default()
            .sink_checkpoint_ts
            .store(250, Ordering::Relaxed);
        manager.published.get_mut("test").unwrap().flush_at -= Duration::from_secs(1);
        drop(manager);
        round(&state).await.unwrap();
        assert_eq!(state.lock().await.coordinator_checkpoint("test"), 250);
    }
    fs::remove_dir_all(&state.lock().await.directory).unwrap();
}

#[tokio::test]
async fn coordinator_progress_isolates_a_stalled_and_failed_feed() {
    let (mut manager, _) = super::tests::manager();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let channel = tonic::transport::Endpoint::from_shared(format!(
        "http://{}",
        listener.local_addr().unwrap()
    ))
    .unwrap()
    .connect_lazy();
    for id in ["a", "b"] {
        let entry: Entry = serde_json::from_value(json!({
            "id":id, "table":"test.items", "snapshot":false, "start_ts":100,
            "batch_size":8, "state":"normal", "error":null, "target_ts":200,
        }))
        .unwrap();
        manager.manifest.feeds.insert(id.into(), entry);
        manager
            .stats
            .entry(id.into())
            .or_default()
            .sink_checkpoint_ts
            .store(200, Ordering::Relaxed);
    }
    manager.published.insert(
        "a".into(),
        Published {
            current: Record {
                identity: identity(&manager.manifest.feeds["a"]),
                checkpoint: 100,
                last_synced: 0,
            },
            persisted: None,
            store: Some(crate::presence::ManifestStore::pending_test_store(channel)),
            flush_at: Instant::now(),
            reload: true,
        },
    );
    manager.finishing.insert("b".into());
    let state = Arc::new(Mutex::new(manager));
    let publication = tokio::spawn({
        let state = state.clone();
        async move { round(&state).await }
    });
    let (socket, _) = listener.accept().await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if state.lock().await.coordinator_checkpoint("b") == 200 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a stalled feed held the manager or blocked an unrelated checkpoint");
    drop(listener);
    drop(socket);
    publication.await.unwrap().unwrap();
    let manager = state.lock().await;
    assert!(manager.progress_retry.contains_key("a"));
    assert_eq!(manager.manifest.feeds["b"].state, "finished");
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[test]
fn coordinator_reads_legacy_progress_without_creating_event_evidence() {
    let bytes = br#"{"identity":"previous","checkpoint":123}"#;
    let saved: Record = serde_json::from_slice(bytes).unwrap();
    assert_eq!(saved.checkpoint, 123);
    assert_eq!(saved.last_synced, 0);
    assert_eq!(serde_json::to_vec(&saved).unwrap(), bytes);
}
