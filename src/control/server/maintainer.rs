//! A coordinator assigns one complete feed engine to a capture. Assignment
//! revisions fence SQL sessions independently of the coordinator election.
use super::*;

mod lifecycle;
use axum::{extract::State, routing::get};
use std::sync::{atomic::Ordering, Mutex as StdMutex};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Work {
    pub run: bool,
    pub target: String,
    pub address: String,
    pub coordinator: String,
    #[serde(default)]
    pub coordinator_address: String,
    pub coordinator_epoch: u64,
    pub(super) binding: Binding,
    pub controller: String,
    pub(super) entry: Entry,
}
impl Work {
    pub(super) fn feed(&self) -> String {
        self.entry
            .runtime_key(self.binding.cluster_id, &self.controller)
    }

    pub(crate) fn routing_source(
        &self,
        feed: &str,
        coordinator: &str,
        epoch: u64,
    ) -> Result<Option<u64>> {
        if !self.run
            || self.entry.state != "normal"
            || self.coordinator != coordinator
            || self.coordinator_epoch != epoch
        {
            return Ok(None);
        }
        ensure!(feed == self.feed(), "foreign topology maintainer");
        Ok(Some(self.binding.cluster_id))
    }
}
pub(super) struct Placement {
    pub work: Work,
    pub authority: crate::presence::Authority,
    report: Arc<StdMutex<Value>>,
    fence_acknowledged: bool,
}
impl Placement {
    pub(super) fn delivery(&self) -> Option<Value> {
        self.report
            .lock()
            .unwrap()
            .get("delivery")
            .filter(|v| !v.is_null())
            .cloned()
    }
}

#[derive(Debug)]
pub(super) struct Lost(pub String);
impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Lost {}
#[derive(Debug)]
pub(super) struct Failed {
    pub code: String,
    message: String,
}
impl std::fmt::Display for Failed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Failed {}

fn needs_assigned_maintainer(sql_dispatch: bool, mq: Option<&crate::mq::Spec>) -> bool {
    // Catalog DDLs for broker and storage sinks can create nested range PASS
    // dispatchers even on one capture and with table splitting disabled.
    // Those dispatchers require an actual feed assignment, not the manifest
    // revision used for coordinator-local GC fencing. Blackhole does not send
    // these sink participants; the existing local path remains valid there.
    sql_dispatch || mq.is_some_and(|sink| !matches!(sink, crate::mq::Spec::Blackhole(_)))
}

impl Manager {
    pub(super) async fn quiesce_replay_ranges(&mut self, id: &str) -> Result<()> {
        self.stop(id).await?;
        let own = self
            .base
            .authority
            .as_ref()
            .context("coordinator has no authority")?
            .capture_id
            .clone();
        self.place(id, own, self.address.clone(), false).await?;
        let config = self.config(id);
        let redo = self
            .redo(id)?
            .context("SQL replay topology requires redo")?;
        let mut down = self.connect(id).await?;
        crate::configure_session(&mut down).await?;
        crate::redo::managed::fence_sessions(
            &mut down,
            config.authority.as_ref().unwrap(),
            &redo.owner,
            self.manifest.binding.cluster_id,
        )
        .await?;
        down.close().await?;
        Ok(())
    }
    pub(super) async fn promote_local_maintainer(&mut self, id: &str) -> Result<()> {
        // Moving a table must keep its already-running table trigger on the
        // same capture. Give the local engine an explicit, fenced assignment.
        self.stop(id).await?;
        let capture = self
            .base
            .authority
            .as_ref()
            .context("coordinator has no authority")?
            .capture_id
            .clone();
        self.place(id, capture, self.address.clone(), true).await?;
        self.fence_placement(id).await?;
        self.launch_remote(id)
    }
    async fn place(&mut self, id: &str, target: String, address: String, run: bool) -> Result<()> {
        ensure!(
            !self.recovery.fencing(id),
            "changefeed fencing is still in progress"
        );
        let coordinator = self
            .base
            .authority
            .as_ref()
            .context("coordinator has no authority")?;
        let work = Work {
            run,
            target: target.clone(),
            address,
            coordinator: coordinator.capture_id.clone(),
            coordinator_address: self.address.clone(),
            coordinator_epoch: coordinator.coordinator_epoch,
            binding: self.manifest.binding.clone(),
            controller: self.manifest.controller_id.clone(),
            entry: self.manifest.feeds[id].clone(),
        };
        let value = serde_json::to_vec(&work)?;
        let authority = if run {
            coordinator
                .assign_schedulable(
                    self.manifest.binding.cluster_id,
                    &self.key(id),
                    value,
                    &target,
                )
                .await?
        } else {
            coordinator.assign(&self.key(id), value, &target).await?
        };
        self.recovery.forget_placement(id);
        self.placements.insert(
            id.into(),
            Placement {
                work,
                authority,
                report: Arc::new(StdMutex::new(Value::Null)),
                fence_acknowledged: false,
            },
        );
        Ok(())
    }
    pub(super) async fn restore_placement(&mut self, id: &str) -> Result<()> {
        if self.placements.contains_key(id) {
            return Ok(());
        }
        let Some(authority) = &self.base.authority else {
            return Ok(());
        };
        if authority.assignment(&self.key(id)).await?.is_some() {
            self.place(
                id,
                authority.capture_id.clone(),
                self.address.clone(),
                false,
            )
            .await?;
        }
        Ok(())
    }
    pub(super) async fn prepare_placement_fence(&mut self, id: &str) -> Result<bool> {
        let Some(placement) = self.placements.get(id) else {
            return Ok(false);
        };
        // Retry a failed authority check with a new disabled assignment.
        if placement.work.run || placement.authority.is_fenced() {
            let target = self.base.authority.as_ref().unwrap().capture_id.clone();
            self.place(id, target, self.address.clone(), false).await?;
        } else if placement.fence_acknowledged {
            return Ok(false);
        }
        Ok(true)
    }

    pub(super) fn acknowledge_placement_fence(&mut self, id: &str) {
        self.placements.get_mut(id).unwrap().fence_acknowledged = true;
    }

    pub(super) async fn guard_placement(&mut self, id: &str) -> Result<()> {
        ensure!(
            !self.recovery.fencing(id),
            "changefeed fencing is still in progress"
        );
        self.recovery.forget_placement(id);
        if self.prepare_placement_fence(id).await? {
            self.fence_placement(id).await?;
            self.acknowledge_placement_fence(id);
        }
        Ok(())
    }

    async fn fence_placement(&self, id: &str) -> Result<()> {
        fence_placement(
            &self.config(id),
            self.redo(id)?.as_ref(),
            &self.key(id),
            self.manifest.binding.cluster_id,
        )
        .await
    }
    pub(super) async fn select_placement(&mut self, id: &str) -> Result<bool> {
        self.restore_placement(id).await?;
        let Some(authority) = &self.base.authority else {
            return Ok(false);
        };
        let captures = authority
            .schedulable_captures(self.manifest.binding.cluster_id)
            .await?;
        ensure!(!captures.is_empty(), "no schedulable maintainer capture");
        let single = captures.len() == 1;
        // A local redo archive is still host-local. S3 archives have independent
        // capture caches and their existing conditional writer lease.
        let local_redo = self.redo(id)?.is_some_and(|r| !r.location.s3);
        let previous = self
            .placements
            .get(id)
            .map_or(authority.capture_id.as_str(), |placement| {
                placement.work.target.as_str()
            });
        let preferred = match self.coordinator_operations.kind(id) {
            Some(coordinator_schedule::Kind::Move { target, .. }) => captures
                .iter()
                .find(|(capture, _)| capture == target)
                .cloned(),
            _ => None,
        };
        let target = if local_redo {
            ensure!(
                captures.iter().any(|(id, _)| id == &authority.capture_id),
                "host-local redo capture is draining"
            );
            (authority.capture_id.clone(), self.address.clone())
        } else if captures.len() == 1 {
            captures[0].clone()
        } else if let Some(preferred) = preferred {
            preferred
        } else {
            captures
                .into_iter()
                .min_by_key(|(capture, _)| {
                    (
                        self.workers
                            .keys()
                            .filter(|other| {
                                other.as_str() != id
                                    && self.manifest.feeds[*other].state == "normal"
                                    && self
                                        .placements
                                        .get(*other)
                                        .map_or(authority.capture_id.as_str(), |p| {
                                            p.work.target.as_str()
                                        })
                                        == capture
                            })
                            .count(),
                        // Equal load is already balanced. Retain the current
                        // maintainer (initially the coordinator) instead of
                        // moving its scheduler just because UUID order changed.
                        capture.as_str() != previous,
                        capture.clone(),
                    )
                })
                .context("no maintainer capture")?
        };
        let config = self.config(id);
        if (single || local_redo)
            && target.0 == authority.capture_id
            && !self.placements.contains_key(id)
            && !needs_assigned_maintainer(
                config.span_sinks || config.ordered_transactions,
                config.mq.as_ref(),
            )
            && self.redo(id)?.is_none()
        {
            return Ok(false);
        }
        self.place(id, target.0, target.1, true).await?;
        Ok(true)
    }
    pub(super) fn launch_remote(&mut self, id: &str) -> Result<()> {
        let placement = &self.placements[id];
        let work = placement.work.clone();
        let epoch = placement.authority.epoch;
        let report = placement.report.clone();
        let (stop, mut stopping) = watch::channel(false);
        let (started, ready) = watch::channel(false);
        let stats = self.stats.entry(id.into()).or_default().clone();
        let config = self.config(id);
        let fence = self.fence_target(id)?;
        let admission = self.launch_admission(id)?;
        let placement_authority = placement.authority.clone();
        stats.retry.lock().unwrap().limit = config.error_stuck_duration;
        if let Some(start) = config.start_ts {
            stats.sink_checkpoint_ts.fetch_max(start, Ordering::Relaxed);
        }
        let mut failed = self.fatal.subscribe();
        let authority = self.base.authority.clone().unwrap();
        let task = tokio::spawn(async move {
            let client = authority
                .tls
                .http()
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(4))
                .redirect(reqwest::redirect::Policy::none())
                .build()?;
            let request = Request {
                feed: work.feed(),
                revision: epoch,
            };
            let run = async {
                let (delay, failure) = {
                    let retry = stats.retry.lock().unwrap();
                    (
                        retry.remaining(std::time::Instant::now()),
                        retry.failure.clone(),
                    )
                };
                if let Some(failure) = failure {
                    return Err(Failed {
                        code: failure.code,
                        message: failure.message,
                    }
                    .into());
                }
                // Scheduling does not reset the coordinator's outstanding
                // backoff. GC renewal continues in the controller's GC task.
                tokio::time::sleep(delay).await;
                placement_authority.check().await?;
                // Keep downstream recovery out of the manager lock and finish
                // it before asking the remote capture to open the engine.
                if let Err(error) = async {
                    admission.run().await?;
                    fence.start_assigned(&placement_authority).await
                }
                .await
                {
                    if error.is::<crate::resume::SameCluster>() {
                        return Err(error);
                    }
                    log::warn!(
                        "maintainer startup deferred feed={}: {error:#}",
                        request.feed
                    );
                    return Err(Lost(format!("maintainer startup deferred: {error:#}")).into());
                }
                call(
                    &client,
                    &authority,
                    &work.address,
                    &work.target,
                    "start",
                    &request,
                )
                .await?;
                loop {
                    let status = call(
                        &client,
                        &authority,
                        &work.address,
                        &work.target,
                        "status",
                        &request,
                    )
                    .await?;
                    copy_stats(&stats, &status["sorter"]);
                    *report.lock().unwrap() = status.clone();
                    lifecycle::remote_status(&status, &work.target)?;
                    if status["state"] == "running" {
                        started.send_replace(true);
                    }
                    authority.check().await?;
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            };
            tokio::select! {biased;
                _=crate::presence::fenced(&mut failed)=>Err(Lost("coordinator lost ownership".into()).into()),
                _=crate::presence::fenced(&mut stopping)=>{
                    let _=call(&client,&authority,&work.address,&work.target,"stop",&request).await;
                    Ok(())
                },
                result=run=>result,
            }
        });
        let operation = self.coordinator_operations.ticket(id);
        self.workers.insert(
            id.into(),
            Running {
                stop,
                task,
                ready,
                operation,
            },
        );
        Ok(())
    }
    pub(super) async fn rebalance(&mut self) -> Result<()> {
        let regular_due = self.coordinator_balance.begin(std::time::Instant::now());
        let Some(authority) = &self.base.authority else {
            return Ok(());
        };
        let captures = authority.captures().await?;
        if captures.len() < 2 {
            return Ok(());
        }
        let own = authority.capture_id.clone();
        let alive = captures
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<BTreeSet<_>>();
        let mut assignments = Vec::new();
        let mut repairs = Vec::new();
        let mut stable = self.bootstraps.is_empty()
            && self.finishing.is_empty()
            && self.coordinator_operations.is_empty();
        for (id, entry) in &self.manifest.feeds {
            if entry.resume.is_some() || entry.draining || entry.state == "removing" {
                stable = false;
            }
            if entry.state != "normal" {
                continue;
            }
            if !self.workers.contains_key(id) || self.workers[id].task.is_finished() {
                stable = false;
                continue;
            }
            // A submitted start is still an add/move operator until this
            // exact worker has acknowledged initialization. Keep urgent lost
            // owner repair below independent of ordinary balance stability.
            if !self.workers[id].acknowledged() {
                stable = false;
            }
            let redo = self.redo(id)?;
            let movable = redo.as_ref().is_none_or(|r| r.location.s3);
            let placement = self.placements.get(id);
            let target = placement.map_or(own.as_str(), |p| p.work.target.as_str());
            // Lost owners and the initial conversion from an unplaced local
            // worker must not wait for the ordinary balancing interval.
            if movable && (!alive.contains(target) || (placement.is_none() && redo.is_none())) {
                repairs.push(id.clone());
            } else if alive.contains(target) {
                assignments.push((id.clone(), target.to_owned(), movable));
            } else {
                // Host-local redo cannot be evacuated from a missing capture.
                stable = false;
            }
        }
        if !repairs.is_empty() {
            let new = repairs
                .iter()
                .filter(|id| self.coordinator_operations.ticket(id).is_none())
                .take(self.coordinator_operations.basic_budget())
                .cloned()
                .collect::<Vec<_>>();
            self.coordinator_operations.basic(&new)?;
            for id in repairs
                .into_iter()
                .filter(|id| self.coordinator_operations.ticket(id).is_some())
                .collect::<Vec<_>>()
            {
                if self.coordinator_operations.kind(&id) == Some(&coordinator_schedule::Kind::Stop)
                {
                    continue;
                }
                let ticket = self.coordinator_operations.ticket(&id).unwrap();
                let kind = self.coordinator_operations.kind(&id).unwrap().clone();
                self.drive_reserved_operation(&ticket, &kind).await?;
            }
            return Ok(());
        }
        if !regular_due || !stable {
            return Ok(());
        }
        let moves = coordinator_schedule::plan(
            &assignments,
            &captures,
            self.coordinator_operations.balance_budget(false),
        )?;
        let reservations = moves
            .iter()
            .map(|(id, target)| {
                let origin = assignments
                    .iter()
                    .find(|(feed, _, _)| feed == id)
                    .context("missing maintainer movement origin")?
                    .1
                    .clone();
                Ok((id.clone(), origin, target.clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        self.coordinator_operations.balance(&reservations, false)?;
        for (id, target) in moves {
            log::info!("coordinator balance feed={id} preferred_capture={target}");
            // Re-evaluate placement against current membership and keep the
            // existing persisted assignment and SQL fencing path.
            let ticket = self.coordinator_operations.ticket(&id).unwrap();
            let kind = self.coordinator_operations.kind(&id).unwrap().clone();
            self.drive_reserved_operation(&ticket, &kind).await?;
        }
        Ok(())
    }
}
pub(super) async fn fence_placement(
    config: &Config,
    redo: Option<&RedoLaunch>,
    key: &str,
    cluster: u64,
) -> Result<()> {
    if crate::blackhole::enabled(config) {
        // Every discard checkpoint compares this exact assignment. There
        // are no Target SQL sessions to kill or drain.
        return config
            .authority
            .as_ref()
            .context("missing blackhole ownership")?
            .check()
            .await;
    }
    let mut down = match connect_feed(&config.downstream).await {
        Ok(down) => down,
        Err(error) if redo.is_some() => {
            config.authority.as_ref().unwrap().check().await?;
            // The archive lease fences capture independently of SQL.
            // follow_monitored reclaims both SQL roles before replay, so
            // an unavailable target must not prevent capture failover.
            log::warn!("redo SQL placement fencing deferred for {key}: {error:#}");
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    crate::configure_session(&mut down).await?;
    if config.native_sql() {
        crate::catalog::native::claim(&mut down, config, key, cluster).await?;
        crate::catalog::native::drain(&mut down, config.authority.as_ref().unwrap(), key).await?;
    } else if let Some(redo) = redo {
        crate::redo::managed::fence_sessions(
            &mut down,
            config.authority.as_ref().unwrap(),
            &redo.owner,
            cluster,
        )
        .await?;
    } else {
        crate::sql_session::claim(
            &mut down,
            config.authority.as_ref(),
            key,
            config.sql_source(cluster),
        )
        .await?;
        crate::sql_session::claim(
            &mut down,
            config.authority.as_ref(),
            &crate::dispatcher::slot(key),
            config.sql_source(cluster),
        )
        .await?;
        if config.mq.is_none() {
            crate::dispatcher::recover_parallel(config, key, cluster).await?;
            crate::dispatcher::recover_spans(config, key, cluster).await?;
            crate::worker::cancel_stale_ddl(&mut down, key, config.authority.as_ref()).await?;
        }
        if config.mq.is_some() {
            for role in [
                crate::sql_session::Role::Registry.key(key),
                crate::dispatcher::registry(key),
            ] {
                crate::sql_session::claim(&mut down, config.authority.as_ref(), &role, None)
                    .await?;
            }
        }
    }
    down.close().await?;
    Ok(())
}

fn copy_stats(stats: &crate::sorter::Stats, value: &Value) {
    macro_rules! copy {($($field:ident),*)=>{$(if let Some(v)=value[stringify!($field)].as_u64(){stats.$field.store(v,Ordering::Relaxed);})*};}
    copy!(
        queued_bytes,
        peak_queued_bytes,
        pending_rows,
        pending_bytes,
        disk_bytes,
        peak_disk_bytes,
        max_batch_bytes,
        max_batch_rows,
        collector_batches,
        collector_max_batch_frames,
        collector_max_batch_bytes,
        source_subscriptions,
        source_tables,
        retries,
        source_resolved_ts,
        last_synced_ts
    );
    if let Some(telemetry) = value.get("telemetry") {
        if let Ok(snapshot) = serde_json::from_value(telemetry.clone()) {
            stats.telemetry.replace(snapshot);
        }
    }
    if let Some(checkpoint) = value["sink_checkpoint_ts"].as_u64() {
        stats
            .sink_checkpoint_ts
            .fetch_max(checkpoint, Ordering::Relaxed);
        stats.retry.lock().unwrap().progress(checkpoint);
    }
    if !value["warning"].is_null() || !stats.retry.lock().unwrap().retrying() {
        *stats.warning.lock().unwrap() = value["warning"].clone();
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    feed: String,
    revision: u64,
}
async fn call(
    client: &reqwest::Client,
    authority: &crate::presence::Authority,
    address: &str,
    target: &str,
    action: &str,
    request: &Request,
) -> Result<Value> {
    let result = async {
        loop {
            let outgoing = client
                .post(
                    authority
                        .tls
                        .uri(address, &format!("/api/rust/maintainers/{action}")),
                )
                .json(request);
            let response = crate::messaging::request(
                outgoing,
                authority,
                target,
                &format!("maintainer/{action}"),
            )
            .await?
            .send()
            .await?;
            let response = match crate::messaging::Reply::read(response).await {
                Err(error) if error.is::<crate::messaging::LostReply>() => {
                    authority.check().await?;
                    continue;
                }
                response => response?,
            };
            ensure!(
                response.status().is_success(),
                "maintainer {action}: {}",
                response.status()
            );
            return response.json();
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(4), result)
        .await
        .map_err(|_| anyhow::anyhow!("maintainer message timed out"))
        .and_then(|r| r);
    result.map_err(|e: anyhow::Error| Lost(format!("maintainer transport: {e:#}")).into())
}

struct Task {
    revision: u64,
    stop: watch::Sender<bool>,
    report: Arc<StdMutex<Value>>,
    handle: Option<JoinHandle<()>>,
    stats: Arc<crate::sorter::Stats>,
    delivery: Option<Arc<crate::redo::managed::Delivery>>,
}
impl Task {
    fn active(&self) -> bool {
        self.handle
            .as_ref()
            .is_some_and(|handle| !handle.is_finished())
    }
    async fn stop(&mut self) -> Result<()> {
        self.stop.send_replace(true);
        // A cancelled HTTP request must retain the original join handle.
        let joined = match self.handle.as_mut() {
            Some(handle) => handle.await.map_err(anyhow::Error::from),
            None => Ok(()),
        };
        self.handle.take();
        joined
    }
}
impl Drop for Task {
    fn drop(&mut self) {
        if let Some(handle) = &self.handle {
            handle.abort();
        }
    }
}
#[derive(Clone)]
pub(super) struct Service {
    base: Config,
    binding: Binding,
    directory: PathBuf,
    registration: crate::presence::Authority,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
    tasks: Arc<Mutex<BTreeMap<String, Task>>>,
    drain: crate::presence::drain::Local,
}
impl Service {
    pub(super) fn new(
        base: Config,
        binding: Binding,
        directory: PathBuf,
        registration: crate::presence::Authority,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Self {
        Self {
            drain: crate::presence::drain::Local::new(&registration),
            base,
            binding,
            directory,
            registration,
            stopped,
            failed,
            tasks: Arc::default(),
        }
    }
    pub(super) fn with_drain(mut self, drain: crate::presence::drain::Local) -> Self {
        self.drain = drain;
        self
    }
    pub(super) async fn drain_remaining(&self) -> usize {
        self.tasks
            .lock()
            .await
            .values()
            .filter(|task| task.active())
            .count()
    }
    pub(super) async fn wait_closed(&self) -> Result<()> {
        // The capture has already signalled every maintainer. Join them before
        // Tokio tears down the timers used by outstanding retry requests.
        let tasks = std::mem::take(&mut *self.tasks.lock().await);
        let mut result = Ok(());
        for mut task in tasks.into_values() {
            result = result.and(task.stop().await);
        }
        result.context("join capture maintainers")
    }
    pub(super) fn router(self) -> Router {
        let local = self.registration.local_capture_id.clone();
        Router::new()
            .route("/api/rust/maintainers/start", post(start))
            .route("/api/rust/maintainers/status", post(status))
            .route("/api/rust/maintainers/stop", post(stop))
            .route("/api/rust/maintainers", get(list))
            .layer(axum::extract::DefaultBodyLimit::max(1 << 20))
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
            .with_state(self)
    }
    async fn work(&self, request: &Request) -> Result<(Work, crate::presence::Authority)> {
        ensure!(
            !*self.failed.borrow() && !*self.stopped.borrow(),
            "capture is stopping"
        );
        let (bytes, revision) = self
            .registration
            .assignment(&request.feed)
            .await?
            .context("assignment absent")?;
        ensure!(revision == request.revision, "assignment changed");
        let work: Work = serde_json::from_slice(&bytes)?;
        if let Some(native) = &work.entry.native {
            native.validate_ordering(work.entry.redo.is_some())?;
        }
        ensure!(
            work.binding == self.binding
                && work.target == self.registration.capture_id
                && work.run
                && work.feed() == request.feed
                && work.entry.state == "normal",
            "assignment does not authorize this capture/feed"
        );
        let authority = self
            .registration
            .assigned(
                &request.feed,
                revision,
                &work.coordinator,
                work.coordinator_epoch,
            )
            .await?;
        Ok((work, authority))
    }
    async fn start(&self, request: Request) -> Result<Value> {
        let (work, authority) = self.work(&request).await?;
        let mut tasks = self.tasks.lock().await;
        ensure!(!*self.stopped.borrow(), "capture is stopping");
        if let Some(task) = tasks.get(&request.feed) {
            ensure!(
                task.revision <= request.revision,
                "a newer maintainer is already installed"
            );
            if task.revision == request.revision {
                return Ok(task.report.lock().unwrap().clone());
            }
        }
        let view = self
            .registration
            .drain_target(work.binding.cluster_id)
            .await?;
        self.drain.observe(&view)?;
        let _creation = self.drain.enter(work.binding.cluster_id)?;
        let authority = authority.monitor_dml();
        authority.check().await?;
        tasks.remove(&request.feed);
        let mut config = self.base.clone();
        config.authority = Some(authority.clone());
        let mut config = project(config, &work.entry);
        config.gc_revision = Some(request.revision);
        use sha2::{Digest, Sha256};
        let directory = self
            .directory
            .join("maintainers")
            .join(format!("{:x}", Sha256::digest(request.feed.as_bytes())));
        config.sorter_dir = Some(directory.join("sorter"));
        config.validate()?;
        let redo = work
            .entry
            .redo
            .as_ref()
            .map(|spec| -> Result<RedoLaunch> {
                let generation = work
                    .entry
                    .generation
                    .as_deref()
                    .context("missing redo generation")?;
                Ok(RedoLaunch {
                    location: spec
                        .location(&work.controller, &work.entry.storage_key(), generation)?
                        .with_cache(&directory.join("redo"))?,
                    owner: format!("{}/redo/{generation}", request.feed),
                    quota: spec.disk_quota_bytes,
                    retention: spec.retention_seconds,
                    native_gc: work.entry.native.is_some(),
                    compression: spec.compression,
                    flush_concurrency: spec.flush_concurrency,
                })
            })
            .transpose()?;
        let delivery = redo
            .as_ref()
            .map(|_| Arc::new(crate::redo::managed::Delivery::default()));
        let (stop, mut control) = Control::new(config.upstream.clone());
        if !work.coordinator_address.is_empty() {
            control.retry_remote = Some(
                crate::retry::Remote::new(
                    &config.tls,
                    &work.coordinator_address,
                    request.feed.clone(),
                    request.revision,
                )?
                .peer(authority.clone(), work.coordinator.clone()),
            );
        }
        let stats = control.stats.clone();
        let report = Arc::new(StdMutex::new(
            json!({"state":"starting","feed":request.feed,"revision":request.revision,
            "capture":work.target,"epoch":authority.epoch,"coordinator_epoch":authority.coordinator_epoch}),
        ));
        let current = report.clone();
        let failed = self.failed.clone();
        let stopped = self.stopped.clone();
        let fenced = authority.subscribe();
        let actor_feed = request.feed.clone();
        let actor_stats = stats.clone();
        let actor_delivery = delivery.clone();
        let topology_redo = redo.clone();
        let table_trigger = work
            .entry
            .filter
            .clone()
            .filter(|_| {
                (config.span_sinks
                    || redo.is_some()
                        && (config.redo_table_scheduling || config.region_split.is_some()))
                    && config.mq.is_none()
            })
            .map(|filter| {
                let task = crate::catalog::scheduling::Task::new(
                    &config,
                    &actor_feed,
                    filter,
                    &work.target,
                    current.clone(),
                );
                if let Some(redo) = &redo {
                    task.with_redo(redo.location.clone(), redo.owner.clone())
                } else {
                    task
                }
            });
        let task = tokio::spawn(async move {
            let run = Box::pin(async {
                let mut round = 0u64;
                loop {
                    round = round
                        .checked_add(1)
                        .context("normal bootstrap round exhausted")?;
                    let bootstrap = async {
                        let snapshot =
                            super::bootstrap::normal::collect(&work, &authority, round).await?;
                        if let Some(redo) = &topology_redo {
                            crate::redo::topology::bootstrap(
                                &config,
                                &redo.location,
                                &redo.owner,
                                &current,
                            )
                            .await?;
                        }
                        Ok::<_, anyhow::Error>(snapshot)
                    }
                    .await;
                    match bootstrap {
                        Ok(snapshot) => {
                            current.lock().unwrap()["bootstrap"] = snapshot;
                            break;
                        }
                        Err(error) => {
                            current.lock().unwrap()["bootstrap"] = json!({"complete":false,"round":round,"error":format!("{error:#}")});
                            let attempt = control.retry_delay(error).await?;
                            tokio::select! {
                                _=control.cancelled()=>return Ok(()),
                                _=tokio::time::sleep_until(attempt.until)=>{},
                            }
                        }
                    }
                }
                let (initialized, mut ready) = watch::channel(false);
                let initialized_report = Box::pin(async {
                    while !*ready.borrow_and_update() {
                        if ready.changed().await.is_err() {
                            return std::future::pending::<Result<()>>().await;
                        }
                    }
                    current.lock().unwrap()["state"] = json!("running");
                    std::future::pending::<Result<()>>().await
                });
                // Keep the engine and operator driver out of the task's
                // combined inline future frame on Tokio's default stack.
                let execution = Box::pin(execute(
                    WorkerLaunch {
                        config: config.clone(),
                        filter: work.entry.filter,
                        feed: actor_feed.clone(),
                        redo,
                    },
                    None,
                    control,
                    actor_delivery.clone(),
                    initialized,
                ));
                let graph = Box::pin(async {
                    let mut merges = crate::dispatcher::topology::merge::Graph::default();
                    loop {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        let result = if let Some(redo) = &topology_redo {
                            Box::pin(crate::redo::topology::advance(
                                &config,
                                &redo.location,
                                &redo.owner,
                                &current,
                            ))
                            .await
                        } else {
                            Box::pin(merges.advance(&config, &actor_feed, &current)).await
                        };
                        if let Err(error) = result {
                            log::debug!(
                                "maintainer merge operator retry feed={actor_feed}: {error:#}"
                            );
                            authority.check().await?;
                        }
                    }
                    #[allow(unreachable_code)]
                    Ok::<(), anyhow::Error>(())
                });
                let scheduling = Box::pin(async {
                    if let Some(task) = table_trigger {
                        task.run().await
                    } else {
                        std::future::pending::<Result<()>>().await
                    }
                });
                tokio::select! {result=execution=>result,result=graph=>result,result=scheduling=>result,
                result=initialized_report=>result}
            });
            let monitor = async {
                loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    authority.check().await?;
                }
                #[allow(unreachable_code)]
                Ok::<(), anyhow::Error>(())
            };
            let result = lifecycle::run(failed, stopped, fenced, monitor, run).await;
            let mut status = current.lock().unwrap();
            lifecycle::report(&mut status, result);
            status["sorter"] = actor_stats.snapshot();
            status["delivery"] = actor_delivery
                .as_ref()
                .map_or(Value::Null, |d| d.snapshot());
        });
        tasks.insert(
            request.feed,
            Task {
                revision: request.revision,
                stop,
                report: report.clone(),
                handle: Some(task),
                stats,
                delivery,
            },
        );
        let status = report.lock().unwrap().clone();
        Ok(status)
    }
}
fn response(result: Result<Value>) -> Response {
    match result {
        Ok(v) => Json(v).into_response(),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{e:#}")})),
        )
            .into_response(),
    }
}
pub(super) async fn retry(
    State(state): State<Shared>,
    Json(request): Json<crate::retry::Request>,
) -> Response {
    response(
        async {
            let manager = state.lock().await;
            ensure!(
                !manager.closing && !*manager.fatal.borrow(),
                "coordinator is stopping"
            );
            let placement = manager
                .placements
                .values()
                .find(|p| p.work.feed() == request.feed)
                .context("retry assignment absent")?;
            ensure!(
                placement.work.run
                    && placement.authority.epoch == request.revision
                    && request.sequence > 0
                    && manager.manifest.feeds[&placement.work.entry.storage_key()].state
                        == "normal",
                "retry assignment changed"
            );
            placement.authority.check().await?;
            let stats = &manager.stats[&placement.work.entry.storage_key()];
            let reply = stats.retry.lock().unwrap().decide(
                &request,
                std::time::Instant::now(),
                rand::random(),
            )?;
            stats
                .sink_checkpoint_ts
                .fetch_max(request.checkpoint, Ordering::Relaxed);
            *stats.warning.lock().unwrap() = json!({
                "time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos,true),
                "code":request.error.code,"message":request.error.message,
            });
            Ok(serde_json::to_value(reply)?)
        }
        .await,
    )
}
async fn start(State(service): State<Service>, Json(request): Json<Request>) -> Response {
    response(service.start(request).await)
}
async fn status(State(service): State<Service>, Json(request): Json<Request>) -> Response {
    response(
        async {
            service.work(&request).await?;
            let tasks = service.tasks.lock().await;
            let task = tasks.get(&request.feed).context("maintainer absent")?;
            ensure!(task.revision == request.revision, "maintainer changed");
            let mut value = task.report.lock().unwrap().clone();
            value["sorter"] = task.stats.snapshot();
            value["delivery"] = task.delivery.as_ref().map_or(Value::Null, |d| d.snapshot());
            Ok(value)
        }
        .await,
    )
}
async fn stop(State(service): State<Service>, Json(request): Json<Request>) -> Response {
    response(
        async {
            service.work(&request).await?;
            let mut tasks = service.tasks.lock().await;
            if let Some(task) = tasks.get_mut(&request.feed) {
                ensure!(task.revision == request.revision, "maintainer changed");
                task.stop().await?;
            }
            Ok(json!({}))
        }
        .await,
    )
}
async fn list(State(service): State<Service>) -> Json<Value> {
    let tasks = service.tasks.lock().await;
    let items = tasks
        .values()
        .map(|task| {
            let mut report = task.report.lock().unwrap().clone();
            if let Some(inventory) = task.stats.blackhole_inventory.lock().unwrap().as_ref() {
                report["blackhole_inventory"] = json!(inventory);
            }
            report
        })
        .collect::<Vec<_>>();
    Json(json!({"capture_id":service.registration.capture_id,"items":items}))
}

pub(super) fn project(config: Config, entry: &Entry) -> Config {
    project_with_mode(config, entry, crate::sorter::SORTER_TXN)
}

pub(super) fn project_with_mode(mut config: Config, entry: &Entry, sorter_txn: bool) -> Config {
    config.isolation = None;
    config.pd_sink = entry.pd_sink;
    config.storage_dataset = entry
        .native
        .as_ref()
        .filter(|_| entry.pd_sink && entry.storage.is_some())
        .map(|native| native.gid.admission_key());
    config.low_latency = entry.low_latency();
    config.mq = entry.mq();
    config.ordered_transactions = sorter_txn && config.mq.is_none();
    config.keyspace = entry.keyspace.clone();
    config.kafka_identity = entry
        .native
        .as_ref()
        .filter(|native| crate::kafka::is_kafka(&native.sink_uri))
        .map(|_| crate::kafka::client_id::Identity::native(&entry.id));
    config.downstream = entry.downstream(&config.downstream).to_owned();
    if let Some(native) = &entry.native {
        config.error_stuck_duration = native.replica["changefeed_error_stuck_duration"]
            .as_u64()
            .map(Duration::from_nanos)
            .unwrap_or(crate::retry::DEFAULT_LIMIT);
        config.bdr_mode = native.replica["bdr_mode"].as_bool().unwrap_or(false);
        config.collector_batch =
            crate::source::collector_batch::Spec::from_replica(&native.replica)
                .expect("validated collector batch config");
        config.redo_collector_batch_count =
            crate::source::collector_batch::Spec::from_consistent(&native.replica)
                .expect("validated redo collector count");
        config.syncpoint = crate::syncpoint::Spec::from_replica(&native.replica)
            .expect("validated syncpoint config");
        let across = native.replica["scheduler"]["enable_table_across_nodes"]
            .as_bool()
            .unwrap_or(false)
            && (crate::sql_sink::is_sql(&native.sink_uri)
                || crate::kafka::is_kafka(&native.sink_uri)
                || crate::pulsar::is_pulsar(&native.sink_uri)
                || crate::storage::is_storage(&native.sink_uri));
        // Native SQL dispatchers deliver independent table prefixes even when
        // automatic splitting across captures is disabled. The latter still
        // controls region_split and the public split/merge operations.
        config.txn_order_tables = crate::native_create::txn_order_tables(&native.replica)
            .expect("validated transaction ordering rules")
            .map(std::sync::Arc::new);
        // The SQL dependency graph retains independent workers for unmatched tables.
        config.span_sinks = config.txn_order_tables.is_none()
            && entry.redo.is_none()
            && crate::sql_sink::is_sql(&native.sink_uri)
            && !config.ordered_transactions;
        // Native SQL waits for actual DML before requiring a target table.
        // Redo and span scheduling retain their existing baseline contract.
        config.allow_missing_targets =
            !across && entry.redo.is_none() && crate::sql_sink::is_sql(&native.sink_uri);
        config.redo_table_scheduling = entry.redo.is_some()
            && config.txn_order_tables.is_none()
            && crate::sql_sink::is_sql(&native.sink_uri);
        config.redo_spool_quota = entry
            .redo
            .as_ref()
            .and_then(|_| native.replica["consistent"]["spool_disk_quota"].as_u64());
        config.redo_flush_interval = entry.redo.as_ref().map(|_| {
            Duration::from_millis(
                native.replica["consistent"]["flush_interval"]
                    .as_u64()
                    .filter(|interval| *interval != 0)
                    .unwrap_or(2000),
            )
        });
        config.region_split =
            across.then(|| crate::source::regions::Split::from_replica(&native.replica));
        config.output_raw_change_event =
            crate::native_create::raw_change_event(&native.replica, &native.sink_uri);
        config.event_filter =
            crate::event_filter::Spec::for_sink(&native.replica, &native.sink_uri)
                .expect("validated persisted event filter");
        config.table_route = if entry.blackhole() {
            Default::default()
        } else {
            crate::table_route::Spec::from_replica(&native.replica)
                .expect("validated persisted table routing")
        };
        if crate::sql_sink::is_sql(&native.sink_uri) {
            if native.replica["allow_same_cluster"] == true {
                // Revalidate against the effective catalog filter after reload.
                // A missing or invalid proof keeps the cluster check enabled.
                config.isolation = entry.filter.as_ref().and_then(|filter| {
                    crate::table_route::Isolation::validate(filter, &config.table_route).ok()
                });
            }
            // Also upgrades manifests created before read-timeout projection.
            config.downstream = crate::sql_batch::project(&native.sink_uri, &native.replica)
                .expect("validated native SQL sink URI");
        }
    }
    if entry.filter.is_none() {
        config.table = entry.table.clone();
    }
    config.snapshot = entry.snapshot;
    config.start_ts = entry.checkpoint_override.or(entry.start_ts);
    config.target_ts = entry.target_ts;
    config.checkpoint_override = entry.checkpoint_override.is_some();
    config.force_replicate = entry.force_replicate;
    config.integrity = entry.integrity.clone();
    config.batch_size = entry.batch_size;
    config.sql_progress =
        (config.authority.is_some() && entry.redo.is_none() && !entry.pd_cursor())
            .then(|| super::progress::SqlProgress::new(entry));
    config.sorter = entry.sorter.clone();
    config
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_capture_catalog_sinks_require_real_maintainer_assignment() {
        use crate::mq::Spec;
        let kafka = Spec::Kafka(Box::new(
            crate::kafka::Spec::parse("kafka://127.0.0.1:9092/test?protocol=canal-json", vec![])
                .unwrap(),
        ));
        let pulsar = Spec::Pulsar(Box::new(
            crate::pulsar::Spec::parse("pulsar://localhost/events", vec![]).unwrap(),
        ));
        let storage = Spec::Storage(Box::new(
            crate::storage::Spec::parse("file:///tmp/ticdc-placement-test").unwrap(),
        ));
        let blackhole = Spec::Blackhole(crate::blackhole::Spec { blackhole: true });
        for sink in [&kafka, &pulsar, &storage] {
            assert!(needs_assigned_maintainer(false, Some(sink)));
        }
        assert!(!needs_assigned_maintainer(false, Some(&blackhole)));
        assert!(!needs_assigned_maintainer(false, None));
        assert!(needs_assigned_maintainer(true, None));
    }

    #[test]
    fn replacement_reports_cannot_rewind_checkpoint_or_clear_a_retained_warning() {
        let stats = crate::sorter::Stats::default();
        stats.sink_checkpoint_ts.store(42, Ordering::Relaxed);
        stats.retry.lock().unwrap().progress(42);
        stats
            .retry
            .lock()
            .unwrap()
            .next(std::time::Instant::now(), 0.5);
        *stats.warning.lock().unwrap() =
            json!({"code":"CDC:ErrOwnerUnknown","message":"temporary failure"});
        for checkpoint in [0, 41, 42] {
            copy_stats(
                &stats,
                &json!({"sink_checkpoint_ts":checkpoint,"warning":null}),
            );
            assert_eq!(stats.sink_checkpoint_ts.load(Ordering::Relaxed), 42);
            assert_eq!(
                stats.warning.lock().unwrap()["message"],
                "temporary failure"
            );
            assert!(stats.retry.lock().unwrap().retrying());
        }
        copy_stats(&stats, &json!({"sink_checkpoint_ts":43,"warning":null}));
        assert_eq!(stats.sink_checkpoint_ts.load(Ordering::Relaxed), 43);
        assert!(stats.warning.lock().unwrap().is_null());
        assert!(!stats.retry.lock().unwrap().retrying());
    }

    #[test]
    fn native_split_ddl_error_code_survives_context_and_remote_reporting() {
        let error = anyhow::Error::new(crate::span_sink::NotSplittable("`db`.`table`".into()))
            .context(crate::ddl::Fatal("catalog DDL at 42".into()))
            .context("maintainer execution");
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            super::super::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        let remote = anyhow::Error::new(Failed {
            code: super::super::running_error_code(&error).into(),
            message: format!("{error:#}"),
        })
        .context("coordinator polling remote maintainer");
        assert_eq!(
            super::super::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(format!("{remote:#}").contains("`db`.`table`"));
        assert!(format!("{remote:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
        // Message text alone is not authority to assign a typed native error.
        let ordinary = anyhow::anyhow!("[CDC:ErrTableAfterDDLNotSplitable]other error");
        assert_eq!(
            super::super::running_error_code(&ordinary),
            "CDC:ErrRustWorkerFailed"
        );
        assert!(!crate::retry::terminal(&ordinary));
    }

    #[tokio::test]
    async fn pause_retains_drain_intent_until_the_placement_fence_succeeds() {
        let (mut manager, _) = super::super::tests::manager();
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
        manager.placements.insert(
            "feed".into(),
            Placement {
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
            },
        );
        let (stop, mut stopping) = watch::channel(false);
        let (stopping_seen, observed) = tokio::sync::oneshot::channel();
        let (release, drain) = tokio::sync::oneshot::channel();
        manager.workers.insert(
            "feed".into(),
            Running {
                stop,
                ready: watch::channel(true).1,
                operation: None,
                task: tokio::spawn(async move {
                    crate::presence::fenced(&mut stopping).await;
                    stopping_seen.send(()).unwrap();
                    drain.await.unwrap();
                    Ok(())
                }),
            },
        );
        let state = Arc::new(Mutex::new(manager));
        let pause_request = tokio::spawn(pause(
            State(state.clone()),
            Path("feed".into()),
            Query(ApiQuery::default()),
        ));
        observed.await.unwrap();
        let read = tokio::time::timeout(
            Duration::from_secs(1),
            super::super::status(State(state.clone())),
        )
        .await
        .expect("pause held the coordinator lock while the worker drained");
        assert!(read.0["is_owner"].as_bool().unwrap());
        assert!(!pause_request.is_finished());
        release.send(()).unwrap();
        assert!(pause_request.await.unwrap().is_err());
        let mut manager = state.lock().await;
        let saved: Manifest =
            serde_json::from_slice(&fs::read(manager.directory.join("changefeeds.json")).unwrap())
                .unwrap();
        assert!(saved.feeds["feed"].draining);
        assert_eq!(saved.feeds["feed"].state, "stopped");
        manager.finish_drain("feed").await.unwrap();

        assert!(manager.placements["feed"].authority.is_fenced());
        recover_etcd();
        let result = manager.start_lifecycle(state.clone(), "feed");
        drop(manager);
        super::super::lifecycle::wait(result).await.unwrap();
        let manager = state.lock().await;
        assert!(!manager.manifest.feeds["feed"].draining);
        assert!(!manager.placements["feed"].authority.is_fenced());
        fs::remove_dir_all(&manager.directory).unwrap();
    }
}
