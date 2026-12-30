//! Drive native coordinator reservations from actual worker acknowledgements.
use super::*;
use coordinator_schedule::{Kind, Ticket};

impl Manager {
    async fn schedule_capture_drain(&mut self) -> Result<()> {
        let Some(authority) = self.base.authority.clone() else {
            return Ok(());
        };
        let now = std::time::Instant::now();
        if now < self.next_drain_schedule {
            return Ok(());
        }
        let snapshot = authority
            .drain_target(self.manifest.binding.cluster_id)
            .await?;
        let Some(target) = snapshot.target.as_ref() else {
            self.capture_drain = None;
            self.next_drain_schedule = now + Duration::from_secs(1);
            return Ok(());
        };
        let origin = target.capture.clone();
        self.capture_drain = Some(snapshot);
        self.coordinator_balance.defer(now);
        self.next_drain_schedule = now + Duration::from_millis(200);
        let origins = BTreeSet::from([origin.clone()]);
        let budget = self.coordinator_operations.drain_budget(&origins);
        if budget == 0 {
            return Ok(());
        }
        let captures = authority.captures().await?;
        let mut assignments = Vec::new();
        let mut busy = BTreeSet::new();
        for (id, entry) in &self.manifest.feeds {
            if entry.state != "normal" {
                continue;
            }
            let mut owner = self.placements.get(id).map_or_else(
                || authority.capture_id.clone(),
                |placement| placement.work.target.clone(),
            );
            if let Some(kind) = self.coordinator_operations.kind(id) {
                busy.insert(id.clone());
                if let Kind::Move { target, .. } = kind {
                    owner = target.clone();
                }
            }
            let movable = entry.resume.is_none()
                && !entry.draining
                && !self.finishing.contains(id)
                && !self.bootstraps.contains_key(id)
                && self.redo(id)?.as_ref().is_none_or(|redo| redo.location.s3);
            assignments.push((id.clone(), owner, movable));
        }
        let moves =
            coordinator_schedule::drain_plan(&assignments, &captures, &origin, &busy, budget)?;
        if moves.is_empty() {
            self.next_drain_schedule = now + Duration::from_secs(1);
        }
        self.coordinator_operations.drain(&moves, &origins)?;
        Ok(())
    }
    fn acknowledge_started_operations(&mut self) {
        for ticket in self.coordinator_operations.starts() {
            if self.workers.get(&ticket.feed).is_some_and(|worker| {
                worker.operation.as_ref() == Some(&ticket) && worker.acknowledged()
            }) {
                self.coordinator_operations.complete(&ticket);
            }
        }
    }

    fn basic_candidates(&self, limit: usize) -> Vec<String> {
        self.manifest
            .feeds
            .iter()
            .filter(|(id, entry)| {
                entry.state == "normal"
                    && entry.resume.is_none()
                    && !entry.draining
                    && !self.workers.contains_key(*id)
                    && !self.lifecycle.contains_key(*id)
                    && !self.lifecycle_reserved(id)
                    && !self.recovery.pending_startup(id)
                    && !self.recovery.failures.contains_key(*id)
                    && !self.finishing.contains(*id)
                    && !self.bootstraps.contains_key(*id)
                    && self.coordinator_operations.ticket(id).is_none()
            })
            .take(limit)
            .map(|(id, _)| id.clone())
            .collect()
    }

    // A disconnected request may leave a reservation before a new worker has
    // been installed. Resume that exact generation rather than admitting it a
    // second time or releasing it for the previous worker's ready notification.
    pub(super) async fn drive_reserved_operation(
        &mut self,
        ticket: &Ticket,
        kind: &Kind,
    ) -> Result<()> {
        if self.coordinator_operations.ticket(&ticket.feed).as_ref() != Some(ticket) {
            return Ok(());
        }
        let Some(entry) = self.manifest.feeds.get(&ticket.feed) else {
            // Removal retires its durable state only after its cleanup path.
            self.coordinator_operations.complete(ticket);
            return Ok(());
        };
        if self.lifecycle.contains_key(&ticket.feed)
            || self.lifecycle_reserved(&ticket.feed)
            || self.recovery.pending_startup(&ticket.feed)
            || self.recovery.failures.contains_key(&ticket.feed)
            || self.recovery.moving_table(&ticket.feed)
            || entry.resume.is_some()
            || entry.state == "removing"
            || (entry.state != "normal" && entry.draining)
        {
            return Ok(());
        }
        let stopping = *kind == Kind::Stop || entry.state != "normal";
        if let Some(worker) = self.workers.get(&ticket.feed) {
            if stopping || worker.operation.as_ref() != Some(ticket) {
                worker.stop.send_replace(true);
            }
            // Reaping retains the reason for an unexpected exit. A requested
            // stop or move also waits for the same worker to finish.
            return Ok(());
        }
        if !self.placement_fenced(&ticket.feed).await? {
            return Ok(());
        }
        if stopping {
            self.coordinator_operations.complete(ticket);
            return Ok(());
        }
        self.launch_reserved(&ticket.feed, None).await
    }

    pub(super) async fn coordinator_tick(&mut self, check_placement: bool) -> Result<()> {
        if self.base.authority.is_none() {
            return self.rebalance().await;
        }
        self.acknowledge_started_operations();
        self.schedule_capture_drain().await?;
        let pending = self
            .coordinator_operations
            .execution_batch(self.operation_cursor.as_deref());
        // A sleeping add must not repeatedly consume the first execution
        // positions and starve a later stop or a move from another origin.
        for (ticket, kind) in pending
            .into_iter()
            .take(self.coordinator_operations.limit())
        {
            self.operation_cursor = Some(ticket.feed.clone());
            if let Err(error) = self.drive_reserved_operation(&ticket, &kind).await {
                log::warn!("coordinator operation feed={}: {error:#}", ticket.feed);
            }
        }
        let now = std::time::Instant::now();
        if now >= self.next_basic_schedule {
            let has_absent = !self.basic_candidates(1).is_empty();
            let next_delay = self.coordinator_operations.basic_delay(has_absent);
            let budget = self.coordinator_operations.basic_budget();
            let absent = self.basic_candidates(budget);
            // Calculate the native half-capacity backoff once for the whole
            // batch. Rechecking it per add would admit only half a full batch.
            let admitted = self.coordinator_operations.basic(&absent)?;
            for ticket in admitted {
                if let Err(error) = self.drive_reserved_operation(&ticket, &Kind::Add).await {
                    log::warn!("coordinator add feed={}: {error:#}", ticket.feed);
                }
            }
            self.next_basic_schedule = std::time::Instant::now() + next_delay;
        }
        if self.capture_drain.is_some() {
            Ok(())
        } else if check_placement || self.coordinator_balance.due(std::time::Instant::now()) {
            self.rebalance().await
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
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
}
