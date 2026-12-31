//! Run downstream fencing outside the coordinator lock. The manager owns
//! each attempt and only advances the feed once the relevant fence completes.
use super::*;
use std::time::Instant;

const STARTUP_CONCURRENCY: usize = 8;
const FENCE_TIMEOUT: Duration = Duration::from_secs(60);
const RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(super) struct Recovery {
    startup: BTreeMap<String, Attempt>,
    placement: BTreeMap<String, Attempt>,
    table_moves: BTreeMap<String, Attempt>,
    table_scan: VecDeque<String>,
    pub(super) failures: BTreeMap<String, Failure>,
}

#[derive(Default)]
struct Attempt {
    task: Option<JoinHandle<Result<()>>>,
    retry_at: Option<Instant>,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

impl Attempt {
    fn running(&self) -> bool {
        self.task.as_ref().is_some_and(|task| !task.is_finished())
    }

    fn ready(&self) -> bool {
        self.task.is_none() && self.retry_at.is_none_or(|at| at <= Instant::now())
    }

    fn start(&mut self, work: impl std::future::Future<Output = Result<()>> + Send + 'static) {
        self.task = Some(tokio::spawn(async move {
            tokio::time::timeout(FENCE_TIMEOUT, work)
                .await
                .context("downstream fence timed out")?
        }));
    }

    async fn result(&mut self) -> Option<Result<()>> {
        if !self.task.as_ref()?.is_finished() {
            return None;
        }
        let result = self
            .task
            .take()
            .unwrap()
            .await
            .map_err(anyhow::Error::from)
            .and_then(|result| result);
        if result.is_err() {
            self.retry_at = Some(Instant::now() + RETRY_DELAY);
        }
        Some(result)
    }
}

pub(super) struct Failure {
    pub(super) error: Arc<anyhow::Error>,
    pub(super) address: String,
    pub(super) bootstrap_capture: Option<String>,
    pub(super) gc: bool,
}

impl Recovery {
    pub(super) fn pending_startup(&self, id: &str) -> bool {
        self.startup.contains_key(id)
    }

    pub(super) fn fencing(&self, id: &str) -> bool {
        self.startup.get(id).is_some_and(Attempt::running)
            || self.placement.get(id).is_some_and(Attempt::running)
            || self.moving_table(id)
    }

    pub(super) fn moving_table(&self, id: &str) -> bool {
        self.table_moves.get(id).is_some_and(Attempt::running)
    }

    pub(super) fn forget_placement(&mut self, id: &str) {
        self.placement.remove(id);
    }

    pub(super) fn forget_feed(&mut self, id: &str) {
        self.startup.remove(id);
        self.placement.remove(id);
        self.table_moves.remove(id);
        self.failures.remove(id);
    }
}

impl Manager {
    pub(super) fn launch_admission(&self, id: &str) -> Result<LaunchAdmission> {
        let entry = &self.manifest.feeds[id];
        let storage = entry
            .storage
            .clone()
            .filter(|_| self.base.authority.is_some());
        let broker = match entry.mq() {
            Some(spec)
                if self.base.authority.is_some()
                    && entry.admission_scope().is_some()
                    && crate::mq::topic_group::shared_topic_format(&spec)?.is_some() =>
            {
                Some(spec)
            }
            _ => None,
        };
        let committed = if storage.is_some() || broker.is_some() {
            self.committed_admissions()
        } else {
            BTreeMap::new()
        };
        Ok(LaunchAdmission {
            storage,
            broker,
            downstream: entry.downstream(&self.base.downstream).to_owned(),
            key: self.key(id),
            authority: self.base.authority.clone(),
            committed,
        })
    }

    pub(super) fn enqueue_startup_recovery(&mut self) {
        for (id, entry) in &self.manifest.feeds {
            if entry.state != "removing" {
                self.recovery.startup.entry(id.clone()).or_default();
            }
        }
    }

    pub(super) async fn recover_startup(&mut self) {
        let ids = self.recovery.startup.keys().cloned().collect::<Vec<_>>();
        let mut active = self
            .recovery
            .startup
            .values()
            .filter(|attempt| attempt.running())
            .count();
        for id in ids {
            if let Some(result) = self.recovery.startup.get_mut(&id).unwrap().result().await {
                match result {
                    Ok(()) => {
                        self.recovery.startup.remove(&id);
                        continue;
                    }
                    Err(error) => {
                        log::warn!(
                            "changefeed {id} startup recovery: {}",
                            self.describe(format!("{error:#}"))
                        );
                    }
                }
            }
            if self.manifest.feeds[&id].state == "removing" && !self.recovery.startup[&id].running()
            {
                self.recovery.startup.remove(&id);
                continue;
            }
            if active == STARTUP_CONCURRENCY
                || self.lifecycle.contains_key(&id)
                || self.lifecycle_reserved(&id)
                || !self.recovery.startup[&id].ready()
            {
                continue;
            }
            let target = match self.fence_target(&id) {
                Ok(target) => target,
                Err(error) => {
                    log::warn!("changefeed {id} startup configuration: {error:#}");
                    continue;
                }
            };
            self.recovery
                .startup
                .get_mut(&id)
                .unwrap()
                .start(target.startup());
            active += 1;
        }
    }

    pub(super) async fn placement_fenced(&mut self, id: &str) -> Result<bool> {
        if self.recovery.pending_startup(id) || self.recovery.moving_table(id) {
            return Ok(false);
        }
        if let Some(attempt) = self.recovery.placement.get_mut(id) {
            if let Some(result) = attempt.result().await {
                result?;
                self.recovery.placement.remove(id);
                self.acknowledge_placement_fence(id);
                return Ok(true);
            }
            if !attempt.ready() {
                return Ok(false);
            }
        }
        if !self.prepare_placement_fence(id).await? {
            self.recovery.placement.remove(id);
            return Ok(true);
        }
        let target = self.fence_target(id)?;
        self.recovery
            .placement
            .entry(id.into())
            .or_default()
            .start(target.placement());
        Ok(false)
    }

    pub(super) async fn schedule_table_move_recovery(&mut self, refresh: bool) {
        let Some(authority) = self.base.authority.clone() else {
            return;
        };
        let jobs = self
            .recovery
            .table_moves
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        for id in jobs {
            if let Some(result) = self
                .recovery
                .table_moves
                .get_mut(&id)
                .unwrap()
                .result()
                .await
            {
                self.recovery.table_moves.remove(&id);
                if let Err(error) = result {
                    log::warn!("changefeed {id} table move recovery: {error:#}");
                }
            }
        }
        if refresh && self.recovery.table_scan.is_empty() {
            self.recovery.table_scan = self.manifest.feeds.keys().cloned().collect();
        }
        while self.recovery.table_moves.len() < STARTUP_CONCURRENCY {
            let Some(id) = self.recovery.table_scan.pop_front() else {
                break;
            };
            if !self
                .manifest
                .feeds
                .get(&id)
                .is_some_and(|entry| entry.state == "normal" && entry.resume.is_none())
                || self.lifecycle.contains_key(&id)
                || self.recovery.pending_startup(&id)
                || self.recovery.failures.contains_key(&id)
                || self.recovery.fencing(&id)
                || self.recovery.placement.contains_key(&id)
                || self.coordinator_operations.ticket(&id).is_some()
            {
                continue;
            }
            let mut config = self.config(&id);
            config.authority = Some(authority.clone());
            let key = self.key(&id);
            let cluster = self.manifest.binding.cluster_id;
            self.recovery
                .table_moves
                .entry(id)
                .or_default()
                .start(async move { crate::dispatcher::finish_move(&config, &key, cluster).await });
        }
    }

    pub(super) fn fence_target(&self, id: &str) -> Result<Target> {
        Ok(Target {
            config: self.config(id),
            redo: self.redo(id)?,
            key: self.key(id),
            cluster: self.manifest.binding.cluster_id,
        })
    }
}

pub(super) struct LaunchAdmission {
    storage: Option<crate::storage::Spec>,
    broker: Option<crate::mq::Spec>,
    downstream: String,
    key: String,
    authority: Option<crate::presence::Authority>,
    committed: crate::mq::topic_group::CommittedAdmissions,
}

impl LaunchAdmission {
    pub(super) async fn run(self) -> Result<()> {
        let Some(authority) = &self.authority else {
            return Ok(());
        };
        // A different feed can reserve its admission while this I/O is in
        // flight. Preserve those reservations from the current owner epoch.
        let keep = |feed: &str, nonce: &str, scope: &crate::storage::ShareScope| {
            self.committed
                .get(feed)
                .is_some_and(|(id, saved)| id == nonce && saved == scope)
        };
        tokio::time::timeout(FENCE_TIMEOUT, async {
            if let Some(spec) = &self.storage {
                crate::storage::Storage::reconcile_admissions(
                    spec, &self.key, authority, true, keep,
                )
                .await?;
            }
            if let Some(spec) = &self.broker {
                let mut down = connect_feed(&self.downstream).await?;
                crate::worker::metadata(&mut down).await?;
                crate::mq::topic_group::reconcile_feed(
                    &mut down, spec, &self.key, authority, true, keep,
                )
                .await?;
            }
            Ok(())
        })
        .await
        .context("sink admission recovery timed out")?
    }
}

pub(super) struct Target {
    config: Config,
    redo: Option<RedoLaunch>,
    key: String,
    cluster: u64,
}

impl Target {
    async fn placement(self) -> Result<()> {
        maintainer::fence_placement(&self.config, self.redo.as_ref(), &self.key, self.cluster).await
    }

    async fn startup(self) -> Result<()> {
        if crate::blackhole::enabled(&self.config) {
            return Ok(());
        }
        if self.config.native_sql() {
            return self.placement().await;
        }
        if self.redo.is_some() {
            // Archive ownership is independent of SQL availability. Replay
            // claims its SQL roles again before delivering any records.
            return self.placement().await;
        }
        let mut down = connect_feed(&self.config.downstream).await?;
        let source = self.config.sql_source(self.cluster);
        let authority = self.config.authority.as_ref();
        let mut roles = vec![
            crate::sql_session::Role::Control.key(&self.key),
            crate::dispatcher::slot(&self.key),
            self.key.clone(),
        ];
        if self.config.mq.is_some() {
            roles.extend([
                crate::sql_session::Role::Registry.key(&self.key),
                crate::dispatcher::registry(&self.key),
            ]);
        }
        for role in roles {
            crate::sql_session::claim(&mut down, authority, &role, source).await?;
        }
        crate::worker::cancel_stale_ddl(&mut down, &self.key, authority).await
    }

    pub(super) async fn start_assigned(self, authority: &crate::presence::Authority) -> Result<()> {
        tokio::time::timeout(FENCE_TIMEOUT, async {
            maintainer::fence_placement(&self.config, self.redo.as_ref(), &self.key, self.cluster)
                .await?;
            let barrier = crate::dispatcher::barrier(&self.key);
            if authority
                .assignment(&barrier)
                .await?
                .is_some_and(|(value, _)| value == b"true")
            {
                authority
                    .assign(&barrier, b"false".to_vec(), &authority.capture_id)
                    .await?;
            }
            Ok(())
        })
        .await
        .context("assigned maintainer fence timed out")?
    }
}

pub(super) struct ResumeReset {
    pub(super) redo: bool,
    pub(super) plan: crate::resume::Plan,
    pub(super) shared: crate::presence::ManifestStore,
    pub(super) config: Config,
    pub(super) source: Config,
    pub(super) storage: Option<crate::storage::Spec>,
    pub(super) key: String,
    pub(super) cluster: u64,
}

impl ResumeReset {
    pub(super) async fn apply(&self) -> Result<Pd> {
        let mut pd = self.source.bound_pd().await?;
        ensure!(pd.cluster_id == self.cluster, "source cluster changed");
        if self.redo || crate::blackhole::enabled(&self.config) {
            pd.protect(&self.key, self.plan.ts).await?;
            let authority = self
                .config
                .authority
                .as_ref()
                .context("missing reset authority")?;
            authority.check().await?;
            if !self.redo {
                let baseline = self.config.start_ts.context("missing cursor baseline")?;
                if let Some(spec) = self.storage.as_ref() {
                    let sink = crate::storage::Storage::open_pd(
                        spec.clone(),
                        &self.key,
                        self.config
                            .storage_dataset
                            .as_deref()
                            .context("missing storage dataset")?,
                        baseline,
                        self.config.checkpoint_override,
                    )
                    .await?;
                    sink.reset_checkpoint(self.plan.ts, &self.plan.token)
                        .await?;
                }
                crate::blackhole::reset(authority, &self.key, self.cluster, self.plan.ts).await?;
            }
            // complete_resume publishes the new generation and starting TSO
            // together. Existing redo archives stay available for recovery.
            return Ok(pd);
        }
        let mut down = lifecycle::connect_mutating(&self.config, &self.key, self.cluster).await?;
        if let Some(source) = self.config.sql_source(pd.cluster_id) {
            crate::resume::check_target(&mut down, source).await?;
        }
        if self.config.native_sql() {
            pd.protect(&self.key, self.plan.ts).await?;
            crate::catalog::native::reset(
                &self.config,
                &self.key,
                &self.plan,
                &self.shared,
                &mut down,
            )
            .await?;
            return Ok(pd);
        }
        crate::worker::metadata(&mut down).await?;
        let applied = self.plan.applied(&mut down, &self.key).await?;
        let point = if applied {
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&self.key)
                .fetch_one(&mut down)
                .await?
        } else {
            self.plan.ts
        };
        pd.protect(&self.key, point).await?;
        if !applied {
            let schema = self.plan.load_schema(&self.shared).await?;
            crate::worker::cancel_stale_ddl(&mut down, &self.key, self.config.authority.as_ref())
                .await?;
            crate::catalog::cleanup_witness(&mut down, &self.key, true).await?;
            crate::ddl_job::drain(&mut down, &self.key).await?;
            let config = &self.config;
            if config.mq.is_none() {
                if let Some(identity) = crate::ddl_ts::Identity::managed_scoped(
                    config.authority.as_ref(),
                    &self.key,
                    &config.downstream,
                    config.keyspace.as_ref(),
                )? {
                    crate::ddl_ts::remove(&mut down, &identity).await?;
                }
            }
            crate::worker::cancel_stale_ddl(&mut down, &self.key, self.config.authority.as_ref())
                .await?;
            if let Some(spec) = &self.storage {
                let registry = crate::sql_session::registry_pool(
                    &self.config.downstream,
                    &self.key,
                    self.config.authority.as_ref(),
                )
                .await?;
                let storage =
                    crate::storage::Storage::connect(spec.clone(), &self.key, registry, false)
                        .await?;
                storage
                    .reset_checkpoint(self.plan.ts, &self.plan.token)
                    .await?;
            }
            self.plan
                .apply(&mut down, &self.key, self.config.mq.is_none(), schema)
                .await?;
        }
        Ok(pd)
    }

    pub(super) async fn release(&self, mut pd: Pd) {
        if let Err(error) = pd
            .release(&format!("{}:resuming:{}", self.key, self.plan.token))
            .await
        {
            log::warn!("resume temporary GC cleanup: {error:#}");
        }
    }
}

#[cfg(test)]
mod tests {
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
}
