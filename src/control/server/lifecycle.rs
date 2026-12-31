//! Finishing a durable pause or removal can wait on one feed's sink.
use super::*;

const RETIREMENT_CONCURRENCY: usize = 8;
static RETIREMENTS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(RETIREMENT_CONCURRENCY);

pub(super) struct Task {
    result: watch::Receiver<Option<std::result::Result<(), ApiError>>>,
    handle: JoinHandle<()>,
}

impl Drop for Task {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub(super) async fn wait(
    mut result: watch::Receiver<Option<std::result::Result<(), ApiError>>>,
) -> std::result::Result<(), ApiError> {
    loop {
        if let Some(result) = result.borrow_and_update().clone() {
            return result;
        }
        result
            .changed()
            .await
            .context("changefeed lifecycle task stopped")?;
    }
}

impl Manager {
    pub(super) fn lifecycle_reserved(&self, id: &str) -> bool {
        self.lifecycle_reservations
            .get(id)
            .is_some_and(|permit| permit.strong_count() > 0)
    }

    pub(super) fn check_lifecycle_reservation(&self, id: &str) -> Result<(), ApiError> {
        if self.lifecycle_reserved(id) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "changefeed lifecycle operation is in progress".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn reserve_lifecycle(&mut self, id: &str) -> Result<Arc<()>, ApiError> {
        self.require_idle_lifecycle(id)?;
        let permit = Arc::new(());
        self.lifecycle_reservations
            .insert(id.to_owned(), Arc::downgrade(&permit));
        Ok(permit)
    }

    pub(super) fn require_no_lifecycle(&self, id: &str) -> std::result::Result<(), ApiError> {
        self.check_lifecycle_reservation(id)?;
        if self
            .lifecycle
            .get(id)
            .is_some_and(|task| !task.handle.is_finished())
        {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "changefeed lifecycle operation is still draining".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn require_idle_lifecycle(&self, id: &str) -> std::result::Result<(), ApiError> {
        self.require_no_lifecycle(id)?;
        if self.recovery.fencing(id) || self.recovery.failures.contains_key(id) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "changefeed lifecycle operation is still draining".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn start_lifecycle(
        &mut self,
        state: Shared,
        id: &str,
    ) -> watch::Receiver<Option<std::result::Result<(), ApiError>>> {
        if let Some(task) = self
            .lifecycle
            .get(id)
            .filter(|task| !task.handle.is_finished())
        {
            return task.result.clone();
        }
        let (send, result) = watch::channel(None);
        let id = id.to_owned();
        let mut fatal = self.fatal.subscribe();
        let task_id = id.clone();
        let handle = tokio::spawn(async move {
            let outcome = tokio::select! {
                biased;
                _ = crate::presence::fenced(&mut fatal) => Err(anyhow::anyhow!("coordinator ownership lost")),
                outcome = finish(&state, &task_id) => outcome,
            };
            if let Err(error) = &outcome {
                log::warn!("changefeed {task_id} lifecycle: {error:#}");
            }
            let mut manager = state.lock().await;
            send.send_replace(Some(outcome.map_err(ApiError::from)));
            // Drop aborts the handle. The task has no further await points.
            manager.lifecycle.remove(&task_id);
        });
        self.lifecycle.insert(
            id,
            Task {
                result: result.clone(),
                handle,
            },
        );
        result
    }

    pub(super) fn retry_lifecycles(&mut self, state: &Shared) {
        self.lifecycle.retain(|_, task| !task.handle.is_finished());
        self.lifecycle_reservations
            .retain(|_, permit| permit.strong_count() > 0);
        let ids = self
            .manifest
            .feeds
            .iter()
            .filter(|(id, entry)| {
                self.lifecycle
                    .get(*id)
                    .is_none_or(|task| task.handle.is_finished())
                    && !self.lifecycle_reserved(id)
                    && !self.recovery.pending_startup(id)
                    && (!self.recovery.failures.contains_key(*id)
                        || entry.state == "removing"
                        || entry.draining)
                    && !self.recovery.fencing(id)
                    && (entry.state == "removing"
                        || entry.resume.is_some()
                        || (entry.draining && matches!(entry.state.as_str(), "stopped" | "failed")))
            })
            .take(RETIREMENT_CONCURRENCY.saturating_sub(self.lifecycle.len()))
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        for id in ids {
            self.start_lifecycle(state.clone(), &id);
        }
    }

    pub(super) fn lifecycle_target(&self, id: &str) -> Result<Target> {
        let entry = &self.manifest.feeds[id];
        Ok(Target {
            key: self.key(id),
            cluster: self.manifest.binding.cluster_id,
            config: self.config(id),
            redo: self.redo(id)?,
            store: self.progress_store(id),
            coordinator: self.base.authority.clone(),
            revision: self.shared.as_ref().map(|shared| shared.revision()),
            storage: entry.storage.clone(),
            shared_topic: entry.admission_scope().is_some(),
        })
    }
}

async fn finish(state: &Shared, id: &str) -> Result<()> {
    let _permit = RETIREMENTS.acquire().await?;
    let (manager, target) = stop(state, id).await?;
    let entry = &manager.manifest.feeds[id];
    let removing = entry.state == "removing";
    let final_progress = (entry.native.is_some()
        && entry.state == "stopped"
        && (entry.redo.is_some() || entry.pd_cursor() || manager.config(id).native_sql()))
    .then(|| {
        manager
            .info_target(id)
            .map(|target| (target, manager.base_info(id)))
    })
    .transpose()?;
    let resume = if !removing && manager.manifest.feeds[id].resume.is_some() {
        let entry = &manager.manifest.feeds[id];
        ensure!(
            entry.mq_rebind.is_none()
                && entry.storage_scope_update.is_none()
                && entry.broker_scope_update.is_none(),
            "reconcile the sink update before recovering a checkpoint reset"
        );
        Some(manager.resume_target(id)?)
    } else {
        None
    };
    drop(manager);

    if let Some(resume) = resume {
        let pd = resume.apply().await?;
        {
            let mut manager = state.lock().await;
            ensure!(!manager.closing, "coordinator is closing");
            manager.complete_resume(id, &resume.plan, true).await?;
        }
        resume.release(pd).await;
        return Ok(());
    }
    if removing {
        target.remove(state, id).await?;
    } else {
        target.drain().await?;
    }

    // Once the old assignment has released its locks the delivered boundary
    // is stable. Read it outside the manager lock, including for remote owners.
    let checkpoint = match final_progress {
        Some((target, info)) => target.read(info).await?["checkpoint_tso"].as_u64(),
        None => None,
    };
    let mut manager = state.lock().await;
    ensure!(!manager.closing, "coordinator is closing");
    let mut next = manager.manifest.clone();
    if removing {
        next.feeds.remove(id);
    } else {
        if let Some(ts) = checkpoint {
            manager.publish_drained(id, ts).await?;
        }
        next.feeds.get_mut(id).unwrap().draining = false;
    }
    manager.persist(next).await?;
    manager.recovery.failures.remove(id);
    if removing {
        manager.recovery.forget_feed(id);
        manager.placements.remove(id);
        manager.stats.remove(id);
        manager.delivery.remove(id);
        manager.published.remove(id);
        manager.progress_retry.remove(id);
    }
    Ok(())
}

pub(super) async fn stop<'a>(
    state: &'a Shared,
    id: &str,
) -> Result<(tokio::sync::MutexGuard<'a, Manager>, Target)> {
    // The manager keeps ownership of the worker handle during shutdown.
    // The desired state already excludes this feed from normal scheduling.
    let mut manager = loop {
        let manager = state.lock().await;
        if manager.closing {
            bail!("coordinator is closing");
        }
        if manager.recovery.fencing(id) {
            drop(manager);
            tokio::time::sleep(Duration::from_millis(25)).await;
            continue;
        }
        if let Some(worker) = manager
            .workers
            .get(id)
            .filter(|worker| !worker.task.is_finished())
        {
            if !*worker.stop.borrow() {
                worker.stop.send_replace(true);
            }
            drop(manager);
            tokio::time::sleep(Duration::from_millis(25)).await;
        } else {
            break manager;
        }
    };
    manager.recovery.forget_placement(id);
    let ticket = manager.coordinator_operations.stop(id)?;
    manager.cancel_bootstrap(id).await?;
    if let Some(worker) = manager.workers.remove(id) {
        match worker.task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => log::warn!(
                "changefeed {id} worker stopped: {}",
                manager.describe(error)
            ),
            Err(error) => log::warn!("changefeed {id} worker stopped: {error}"),
        }
    }
    let needs_fence = manager.prepare_placement_fence(id).await?;
    let target = manager.lifecycle_target(id)?;
    if needs_fence {
        drop(manager);
        maintainer::fence_placement(
            &target.config,
            target.redo.as_ref(),
            &target.key,
            target.cluster,
        )
        .await?;
        manager = state.lock().await;
        ensure!(!manager.closing, "coordinator is closing");
        manager.acknowledge_placement_fence(id);
    }
    manager.coordinator_operations.complete(&ticket);
    Ok((manager, target))
}

pub(super) struct Target {
    key: String,
    cluster: u64,
    config: Config,
    redo: Option<RedoLaunch>,
    store: Option<crate::presence::ManifestStore>,
    coordinator: Option<crate::presence::Authority>,
    revision: Option<u64>,
    storage: Option<crate::storage::Spec>,
    shared_topic: bool,
}

impl Target {
    pub(super) async fn drain(&self) -> Result<()> {
        if crate::blackhole::enabled(&self.config) {
            return self
                .coordinator
                .as_ref()
                .context("missing coordinator authority")?
                .check()
                .await;
        }
        if let Some(redo) = &self.redo {
            return crate::redo::managed::drain(
                &redo.location,
                &redo.owner,
                &self.config.downstream,
                false,
                self.config.authority.as_ref(),
            )
            .await;
        }
        let mut down = connect_mutating(&self.config, &self.key, self.cluster).await?;
        if self.config.native_sql() {
            return Ok(());
        }
        crate::worker::cancel_stale_ddl(&mut down, &self.key, self.config.authority.as_ref()).await
    }

    async fn remove(mut self, state: &Shared, id: &str) -> Result<()> {
        if let Some(authority) = &self.coordinator {
            clear_layout(authority, &self.key).await?;
        }
        let pd = self
            .config
            .connect_pd()
            .await?
            .with_gc_ttl(self.config.gc_ttl)
            .with_gc_scope(self.coordinator.as_ref(), self.revision)?;
        ensure!(pd.cluster_id == self.cluster, "source cluster changed");
        let mut pd = pd
            .source_for_gc_retirement(self.config.keyspace.as_ref())
            .await?;

        if let Some(redo) = &self.redo {
            crate::redo::managed::drain(
                &redo.location,
                &redo.owner,
                &self.config.downstream,
                true,
                self.config.authority.as_ref(),
            )
            .await?;
            if let Some(pd) = &mut pd {
                crate::redo::managed::release(&redo.location, &redo.owner, pd).await?;
            }
            if let Some(authority) = &self.coordinator {
                if let Some(meta) = crate::redo::managed::meta(&redo.location, &redo.owner).await? {
                    let replay = crate::redo::ranges::feed(&redo.owner, &meta.id);
                    clear_layout(authority, &replay).await?;
                    let source = meta.capture["cluster_id"]
                        .as_u64()
                        .context("redo source cluster is absent")?;
                    ensure!(source == self.cluster, "redo source cluster changed");
                    clear_layout(authority, &format!("{source}:redo:{}", meta.id)).await?;
                }
            }
        } else if crate::blackhole::enabled(&self.config) {
            if let Some(pd) = &mut pd {
                release(pd, &[self.key.clone()], &self.key).await?;
            }
            crate::blackhole::remove(
                self.coordinator
                    .as_ref()
                    .context("missing coordinator authority")?,
                &self.key,
            )
            .await?;
        } else if self.config.native_sql() {
            let mut down = connect_mutating(&self.config, &self.key, self.cluster).await?;
            crate::catalog::native::clear_markers(&self.config, &self.key, &mut down).await?;
            crate::catalog::native::remove(&self.config, &self.key).await?;
            if let Some(pd) = &mut pd {
                release(pd, &[self.key.clone()], &self.key).await?;
            }
        } else {
            self.remove_sql(state, id, &mut pd).await?;
        }
        if let Some(store) = &mut self.store {
            // A publisher that started before removal compares an older
            // manifest revision. Load writes already accepted before it.
            store.load().await?;
            store.clear().await?;
        }
        Ok(())
    }

    async fn remove_sql(&self, state: &Shared, id: &str, pd: &mut Option<Pd>) -> Result<()> {
        let mut down = connect_mutating(&self.config, &self.key, self.cluster).await?;
        crate::worker::metadata(&mut down).await?;
        crate::worker::cancel_stale_ddl(&mut down, &self.key, self.config.authority.as_ref())
            .await?;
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
        crate::catalog::cleanup_witness(&mut down, &self.key, true).await?;
        let prefix = format!("{}/table/", self.key);
        let mut keys: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(feed AS CHAR) FROM tidb_cdc.checkpoints WHERE feed=? OR LEFT(feed,?)=?",
        )
        .bind(&self.key)
        .bind(prefix.len() as u64)
        .bind(&prefix)
        .fetch_all(&mut down)
        .await?;
        if let Some(pd) = pd {
            if !keys.contains(&self.key) {
                keys.push(self.key.clone());
            }
            release(pd, &keys, &self.key).await?;
        }
        // Reconciliation uses the live manifest under the admission lock so
        // concurrent creates cannot lose their reservations.
        if let Some(spec) = &self.storage {
            state
                .lock()
                .await
                .reconcile_file_admissions(spec, &self.key)
                .await?;
            crate::storage::Storage::retire_member(spec, &self.key, &mut down).await?;
        }
        if let Some(spec) = &config.mq {
            if self.shared_topic && crate::mq::topic_group::shared_topic_format(spec)?.is_some() {
                state
                    .lock()
                    .await
                    .reconcile_broker_admissions(id, spec, &mut down)
                    .await?;
            }
            crate::mq::topic_group::retire_feed(&mut down, spec, &self.key).await?;
        }
        let mut tx = down.begin().await?;
        for table in [
            "dml_commits",
            "synced_status",
            "pending_syncpoints",
            "span_checkpoints",
            "span_blocks",
            "pending_ddl",
            "ddl_jobs",
            "ddl_adoptions",
            "exchange_intents",
            "schema_history",
            "resume_markers",
            "snapshots",
            "checkpoints",
            "table_owners",
            "table_members",
            "kafka_topics",
            "kafka_feeds",
            "pulsar_topics",
            "storage_schemas",
            "storage_feeds",
            "sink_bindings",
        ] {
            sqlx::query(&format!(
                "DELETE FROM tidb_cdc.{table} WHERE feed=? OR LEFT(feed,?)=?"
            ))
            .bind(&self.key)
            .bind(prefix.len() as u64)
            .bind(&prefix)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }
}

pub(super) async fn connect_mutating(
    config: &Config,
    key: &str,
    cluster: u64,
) -> Result<MySqlConnection> {
    let mut down = connect_feed(&config.downstream).await?;
    crate::configure_session(&mut down).await?;
    if config.native_sql() {
        crate::catalog::native::claim(&mut down, config, key, cluster).await?;
        crate::catalog::native::drain(&mut down, config.authority.as_ref().unwrap(), key).await?;
        return Ok(down);
    }
    crate::sql_session::claim(
        &mut down,
        config.authority.as_ref(),
        &crate::sql_session::Role::Control.key(key),
        config.sql_source(cluster),
    )
    .await?;
    Ok(down)
}

async fn release(pd: &mut Pd, keys: &[String], feed: &str) -> Result<()> {
    for key in keys {
        pd.release(key).await?;
    }
    for prefix in crate::gc_scope::temporary_prefixes(feed) {
        pd.release_prefix(&prefix).await?;
    }
    Ok(())
}

async fn clear_layout(authority: &crate::presence::Authority, key: &str) -> Result<()> {
    let (plan, revision) = crate::source::layout::Plan::load(authority, key).await?;
    if !plan.tables.is_empty() {
        crate::source::layout::Plan::default()
            .commit(authority, key, revision)
            .await?;
    }
    Ok(())
}
