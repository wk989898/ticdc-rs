use super::*;
use crate::server::coordinator_schedule::Kind;

fn entry(id: &str, state: &str) -> Entry {
    serde_json::from_value(json!({
        "id": id, "table": "test.items", "snapshot": false, "batch_size": 8,
        "state": state, "error": null
    }))
    .unwrap()
}

#[tokio::test]
async fn startup_fence_does_not_block_the_coordinator_or_another_feed() {
    let (mut manager, _) = super::super::tests::manager();
    for id in ["healthy", "slow"] {
        manager
            .manifest
            .feeds
            .insert(id.into(), entry(id, "normal"));
    }
    manager.enqueue_startup_recovery();
    let proceed = Arc::new(tokio::sync::Notify::new());
    let wait = proceed.clone();
    manager
        .recovery
        .startup
        .get_mut("slow")
        .unwrap()
        .start(async move {
            wait.notified().await;
            Ok(())
        });
    manager
        .recovery
        .startup
        .get_mut("healthy")
        .unwrap()
        .start(async { Ok(()) });
    let state = Arc::new(Mutex::new(manager));
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let mut manager = state.lock().await;
            manager.recover_startup().await;
            if !manager.recovery.pending_startup("healthy") {
                assert!(manager.recovery.fencing("slow"));
                let ticket = manager.coordinator_operations.stop("healthy").unwrap();
                manager
                    .drive_reserved_operation(&ticket, &Kind::Stop)
                    .await
                    .unwrap();
                assert!(manager.coordinator_operations.ticket("healthy").is_none());
                assert_eq!(manager.manifest.feeds.len(), 2);
                break;
            }
            drop(manager);
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    proceed.notify_one();
    let manager = state.lock().await;
    fs::remove_dir_all(&manager.directory).unwrap();
}

#[tokio::test]
async fn failed_worker_keeps_its_error_and_reservation_until_fencing_succeeds() {
    let (mut manager, _) = super::super::tests::manager();
    manager
        .manifest
        .feeds
        .insert("broken".into(), entry("broken", "normal"));
    manager
        .manifest
        .feeds
        .insert("healthy".into(), entry("healthy", "normal"));
    let ticket = manager
        .coordinator_operations
        .basic(&["broken".into()])
        .unwrap()
        .remove(0);
    let task = tokio::spawn(async { Err(anyhow::anyhow!("original worker failure")) });
    let started = manager
        .recovery
        .placement
        .entry("broken".into())
        .or_default();
    started.start(async { bail!("downstream fence failed") });
    while !task.is_finished() || manager.recovery.placement["broken"].running() {
        tokio::task::yield_now().await;
    }
    manager.workers.insert(
        "broken".into(),
        Running {
            stop: watch::channel(false).0,
            task,
            ready: watch::channel(false).1,
            operation: Some(ticket.clone()),
        },
    );
    manager.reap().await.unwrap();
    assert_eq!(manager.manifest.feeds["broken"].state, "normal");
    assert_eq!(
        manager.coordinator_operations.ticket("broken"),
        Some(ticket)
    );
    assert_eq!(
        manager.recovery.failures["broken"].error.to_string(),
        "original worker failure"
    );
    let healthy = manager.coordinator_operations.stop("healthy").unwrap();
    manager
        .drive_reserved_operation(&healthy, &Kind::Stop)
        .await
        .unwrap();
    assert!(manager.coordinator_operations.ticket("healthy").is_none());

    manager.recovery.placement.remove("broken");
    manager.reap().await.unwrap();
    assert_eq!(manager.manifest.feeds["broken"].state, "failed");
    assert_eq!(
        manager.manifest.feeds["broken"].error.as_deref(),
        Some("original worker failure")
    );
    assert!(manager.recovery.failures.is_empty());
    assert!(manager.coordinator_operations.ticket("broken").is_none());
    fs::remove_dir_all(&manager.directory).unwrap();
}
