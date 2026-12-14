    use super::*;

    fn entry(id: &str, state: &str) -> Entry {
        serde_json::from_value(json!({"id":id,"table":"test.items","snapshot":false,
            "batch_size":8,"state":state,"error":null}))
        .unwrap()
    }

    fn worker(ticket: &Ticket, ready: bool) -> (watch::Sender<bool>, Running) {
        let (started, ready) = watch::channel(ready);
        let (stop, stopping) = watch::channel(false);
        (
            started,
            Running {
                stop,
                ready,
                operation: Some(ticket.clone()),
                task: tokio::spawn(async move {
                    let _stop_lifetime = stopping;
                    std::future::pending::<Result<()>>().await
                }),
            },
        )
    }

    fn cleanup(manager: &mut Manager) {
        for (_, worker) in std::mem::take(&mut manager.workers) {
            worker.task.abort();
        }
        fs::remove_dir_all(&manager.directory).unwrap();
    }

    #[tokio::test]
    async fn actual_manager_waits_for_a_whole_batch_to_acknowledge_before_refilling() {
        let (mut manager, _) = super::super::tests::manager();
        for n in 0..12 {
            let id = format!("feed-{n:02}");
            manager
                .manifest
                .feeds
                .insert(id.clone(), entry(&id, "normal"));
        }
        let candidates = manager.basic_candidates(manager.coordinator_operations.basic_budget());
        assert_eq!(candidates.len(), 10);
        let tickets = manager.coordinator_operations.basic(&candidates).unwrap();
        let mut started = Vec::new();
        for ticket in &tickets {
            let (sender, running) = worker(ticket, false);
            started.push(sender);
            manager.workers.insert(ticket.feed.clone(), running);
        }
        manager.acknowledge_started_operations();
        assert_eq!(manager.coordinator_operations.len(), 10);
        assert!(manager
            .basic_candidates(manager.coordinator_operations.basic_budget())
            .is_empty());
        for sender in &started[..4] {
            sender.send_replace(true);
        }
        manager.acknowledge_started_operations();
        assert_eq!(manager.coordinator_operations.len(), 6);
        assert_eq!(manager.coordinator_operations.basic_budget(), 0);
        started[4].send_replace(true);
        manager.acknowledge_started_operations();
        assert_eq!(manager.coordinator_operations.basic_budget(), 5);
        let next = manager.basic_candidates(5);
        assert_eq!(next, ["feed-10", "feed-11"]);
        assert!(manager
            .manifest
            .feeds
            .values()
            .all(|feed| feed.state == "normal"));
        cleanup(&mut manager);
    }

    #[tokio::test]
    async fn old_worker_readiness_does_not_acknowledge_a_replacement_generation() {
        let (mut manager, _) = super::super::tests::manager();
        let old = manager
            .coordinator_operations
            .basic(&["feed".into()])
            .unwrap()
            .remove(0);
        let (old_sender, running) = worker(&old, true);
        manager.workers.insert("feed".into(), running);
        let stopped = manager.coordinator_operations.stop("feed").unwrap();
        manager.acknowledge_started_operations();
        assert_eq!(
            manager.coordinator_operations.ticket("feed"),
            Some(stopped.clone())
        );
        manager.coordinator_operations.complete(&stopped);
        let replacement = manager
            .coordinator_operations
            .basic(&["feed".into()])
            .unwrap()
            .remove(0);
        manager.acknowledge_started_operations();
        assert_eq!(
            manager.coordinator_operations.ticket("feed"),
            Some(replacement.clone())
        );
        let (new_sender, running) = worker(&replacement, false);
        manager
            .workers
            .insert("feed".into(), running)
            .unwrap()
            .task
            .abort();
        old_sender.send_replace(true);
        manager.acknowledge_started_operations();
        assert_eq!(
            manager.coordinator_operations.ticket("feed"),
            Some(replacement)
        );
        new_sender.send_replace(true);
        manager.acknowledge_started_operations();
        assert!(manager.coordinator_operations.is_empty());
        cleanup(&mut manager);
    }

    #[tokio::test]
    async fn canceled_real_stop_retains_its_reservation_until_the_join_finishes() {
        let (mut manager, _) = super::super::tests::manager();
        manager
            .manifest
            .feeds
            .insert("feed".into(), entry("feed", "stopped"));
        let old = manager
            .coordinator_operations
            .basic(&["feed".into()])
            .unwrap()
            .remove(0);
        let done = Arc::new(tokio::sync::Notify::new());
        let wait = done.clone();
        let (stop, stopping) = watch::channel(false);
        manager.workers.insert(
            "feed".into(),
            Running {
                stop,
                ready: watch::channel(true).1,
                operation: Some(old),
                task: tokio::spawn(async move {
                    let _stop_lifetime = stopping;
                    wait.notified().await;
                    Ok(())
                }),
            },
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), manager.stop("feed"))
                .await
                .is_err()
        );
        let stopped = manager.coordinator_operations.ticket("feed").unwrap();
        assert!(*manager.workers["feed"].stop.borrow());
        assert!(!manager.workers["feed"].acknowledged());
        assert_eq!(
            manager.coordinator_operations.kind("feed"),
            Some(&Kind::Stop)
        );
        manager.acknowledge_started_operations();
        assert_eq!(manager.coordinator_operations.ticket("feed"), Some(stopped));
        done.notify_one();
        manager.stop("feed").await.unwrap();
        assert!(manager.workers.is_empty() && manager.coordinator_operations.is_empty());
        cleanup(&mut manager);
    }

#[tokio::test]
async fn pausing_a_finishing_feed_allows_scheduling_with_a_later_target() {
    let (mut manager, _) = super::super::tests::manager();
    let id = "bounded";
    let mut feed: Entry = serde_json::from_value(json!({
        "id":id, "table":"test.t", "snapshot":false, "start_ts":10,
        "target_ts":20, "batch_size":8, "state":"normal", "error":null,
    }))
    .unwrap();
    manager.manifest.feeds.insert(id.into(), feed.clone());
    manager.finishing.insert(id.into());
    assert!(manager.basic_candidates(1).is_empty());

    let mut next = manager.manifest.clone();
    feed.state = "stopped".into();
    next.feeds.insert(id.into(), feed.clone());
    manager.persist(next).await.unwrap();

    let mut next = manager.manifest.clone();
    feed.state = "normal".into();
    feed.target_ts = 30;
    next.feeds.insert(id.into(), feed);
    manager.persist(next).await.unwrap();
    assert_eq!(manager.basic_candidates(1), [id]);
    fs::remove_dir_all(&manager.directory).unwrap();
}
