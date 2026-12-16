#[cfg(test)]
#[test]
fn native_split_ddl_error_code_survives_context_and_remote_reporting() {
    let error = anyhow::Error::new(crate::span_sink::NotSplittable("`db`.`table`".into()))
        .context(crate::ddl::Fatal("catalog DDL at 42".into()))
        .context("maintainer execution");
    assert!(crate::retry::terminal(&error));
    assert_eq!(
        super::running_error_code(&error),
        "CDC:ErrChangefeedUnretryable"
    );
    let remote = anyhow::Error::new(Failed {
        code: super::running_error_code(&error).into(),
        message: format!("{error:#}"),
    })
    .context("coordinator polling remote maintainer");
    assert_eq!(
        super::running_error_code(&remote),
        "CDC:ErrChangefeedUnretryable"
    );
    assert!(format!("{remote:#}").contains("`db`.`table`"));
    assert!(format!("{remote:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
    // Message text alone is not authority to assign a typed native error.
    let ordinary = anyhow::anyhow!("[CDC:ErrTableAfterDDLNotSplitable]other error");
    assert_eq!(
        super::running_error_code(&ordinary),
        "CDC:ErrRustWorkerFailed"
    );
    assert!(!crate::retry::terminal(&ordinary));
}

#[tokio::test]
async fn pause_retains_drain_intent_until_the_placement_fence_succeeds() {
    let (mut manager, _) = super::tests::manager();
    let (coordinator, assignment, recover_etcd, _fixture) =
        crate::presence::test_coordinator_assignment().await;
    manager.base.authority = Some(coordinator.clone());
    let entry: Entry = serde_json::from_value(json!({
        "id":"feed", "table":"test.t", "snapshot":false, "start_ts":10, "batch_size":8, "state":"normal"
    }))
    .unwrap();
    let mut entry = entry;
    entry.native = Some(crate::native_create::Feed {
        ordered_transactions: false,
        sink_uri: "blackhole://".into(),
        downstream: None,
        replica: crate::config_binding::replica_defaults(),
        created_at: String::new(),
        gid: crate::native_create::Gid::new(),
        epoch: None,
        creator_version: None,
    });
    manager.manifest.feeds.insert("feed".into(), entry.clone());
    manager.placements.insert("feed".into(), Placement {
        work: Work {
            run: false,
            target: "capture".into(),
            address: String::new(),
            coordinator: coordinator.capture_id.clone(),
            coordinator_address: String::new(),
            coordinator_epoch: coordinator.coordinator_epoch,
            binding: manager.manifest.binding.clone(),
            controller: manager.manifest.controller_id.clone(),
            entry,
        },
        authority: assignment,
        report: Arc::default(),
        fence_acknowledged: false,
    });
    let (stop, mut stopping) = watch::channel(false);
    let (stopping_seen, observed) = tokio::sync::oneshot::channel();
    let (release, drain) = tokio::sync::oneshot::channel();
    manager.workers.insert("feed".into(), Running {
        stop,
        ready: watch::channel(true).1,
        operation: None,
        task: tokio::spawn(async move {
            crate::presence::fenced(&mut stopping).await;
            stopping_seen.send(()).unwrap();
            drain.await.unwrap();
            Ok(())
        }),
    });
    let state = Arc::new(Mutex::new(manager));
    let pause_request = tokio::spawn(pause(
        State(state.clone()),
        Path("feed".into()),
        Query(ApiQuery::default()),
    ));
    observed.await.unwrap();
    let read = tokio::time::timeout(
        Duration::from_secs(1),
        super::status(State(state.clone())),
    )
    .await
    .expect("pause held the coordinator lock while the worker drained");
    assert!(read.0["is_owner"].as_bool().unwrap());
    assert!(!pause_request.is_finished());
    release.send(()).unwrap();
    assert!(pause_request.await.unwrap().is_err());
    let mut manager = state.lock().await;
    let saved: Manifest = serde_json::from_slice(
        &fs::read(manager.directory.join("changefeeds.json")).unwrap(),
    ).unwrap();
    assert!(saved.feeds["feed"].draining);
    assert_eq!(saved.feeds["feed"].state, "stopped");
    manager.finish_drain("feed").await.unwrap();

    assert!(manager.placements["feed"].authority.is_fenced());
    recover_etcd();
    let result = manager.start_lifecycle(state.clone(), "feed");
    drop(manager);
    super::lifecycle::wait(result).await.unwrap();
    let manager = state.lock().await;
    assert!(!manager.manifest.feeds["feed"].draining);
    assert!(!manager.placements["feed"].authority.is_fenced());
    fs::remove_dir_all(&manager.directory).unwrap();
}
