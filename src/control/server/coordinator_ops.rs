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
    pub(super) async fn drive_reserved_operation(&mut self, ticket: &Ticket, kind: &Kind) -> Result<()> {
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
#[path = "coordinator_ops/tests.rs"]
mod tests;
