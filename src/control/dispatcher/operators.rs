//! Accepted scheduling requests outlive their HTTP attempt. Entries leave the
//! journal only after the corresponding local lifecycle transition completes.
use super::*;

pub(super) const BLOCK_CREATE: &str = "ticdc-rs/dispatcher-manager/BlockCreateDispatcher";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Action {
    Create,
    Remove,
    Merge,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    pub action: Action,
    pub feed: String,
    pub role: String,
    pub source: u64,
    pub capture: String,
    pub parent: u64,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_revision: Option<u64>,
    pub route: crate::span_sink::Route,
    pub checkpoint: u64,
    pub start: crate::ddl_ts::Start,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged: Option<super::schema::Stage>,
}
impl Request {
    pub(crate) fn validate(&self, source: u64, feed: &str, capture: &str) -> Result<()> {
        ensure!(
            self.source == source
                && self.feed == feed
                && self.capture == capture
                && self.route.capture == capture
                && self.route.table > 0
                && self.route.span.table_id > 0
                && self.route.span.start < self.route.span.end
                && self.parent > 0
                && self.parent <= i64::MAX as u64
                && self.revision > self.parent
                && self.revision <= i64::MAX as u64
                && match self.action {
                    Action::Create | Action::Merge => self.target_revision.is_none(),
                    Action::Remove => self
                        .target_revision
                        .is_some_and(|target| target > 0 && target < self.revision),
                }
                && self.checkpoint > 0
                && self.start.ts > 0
                && self.role == format!("{}/span/{}", slot(feed), self.route.id()),
            "invalid retained dispatcher request"
        );
        ensure!(
            self.staged.is_none() || self.action == Action::Create,
            "only Create can prepare an observed schema"
        );
        if let Some(stage) = &self.staged {
            ensure!(
                stage.session_revision > self.parent
                    && stage.session_revision < self.revision
                    && stage.descriptor_revision > 0
                    && stage.descriptor_revision < self.revision
                    && stage.discovered_ts > 0
                    && self.start.ts == stage.discovered_ts
                    && self.checkpoint == stage.discovered_ts,
                "invalid schema discovery boundary"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
pub(super) struct Journal(BTreeMap<String, Request>);
impl Journal {
    pub(super) fn begin(&mut self, mut request: Request) -> Result<(Request, bool)> {
        if let Some(old) = self.0.get(&request.role) {
            ensure!(
                old.parent <= request.parent
                    && (old.revision <= request.revision
                        || old.staged.is_some()
                            && request.staged.is_none()
                            && old.action == Action::Create
                            && request.action == Action::Create
                            && old.source == request.source
                            && old.feed == request.feed
                            && old.capture == request.capture
                            && old.route.table == request.route.table
                            && old.route.span == request.route.span),
                "stale dispatcher lifecycle request"
            );
            if old.revision == request.revision {
                let mut same = request.clone();
                same.checkpoint = old.checkpoint;
                same.start = old.start;
                ensure!(*old == same, "conflicting dispatcher lifecycle request");
                return Ok((old.clone(), false));
            }
            // A new parent can adopt a still-uncreated range. Its scheduling
            // retry is not evidence that the retained source prefix was sunk.
            if old.action == Action::Create
                && request.action == Action::Create
                && old.staged.is_none()
                && old.source == request.source
                && old.feed == request.feed
                && old.capture == request.capture
                && old.route.table == request.route.table
                && old.route.span == request.route.span
                && old.start.ts <= request.start.ts
            {
                request.start = old.start;
                request.checkpoint = request.checkpoint.min(old.checkpoint);
            }
        }
        self.0.insert(request.role.clone(), request.clone());
        Ok((request, true))
    }
    pub(super) fn current(&self, request: &Request) -> bool {
        self.0.get(&request.role).is_some_and(|old| old == request)
    }
    pub(super) fn finish(&mut self, request: &Request) -> bool {
        if !self.current(request) {
            return false;
        }
        self.0.remove(&request.role);
        true
    }
    pub(super) fn removing_role(&self, role: &str) -> bool {
        self.0
            .get(role)
            .is_some_and(|request| request.action == Action::Remove)
    }
    pub(super) fn creating(&self, role: &str, revision: u64) -> bool {
        self.0
            .get(role)
            .is_some_and(|request| request.action == Action::Create && request.revision == revision)
    }
    pub(super) fn all(&self) -> Vec<Request> {
        self.0.values().cloned().collect()
    }
    pub(super) fn iter(&self) -> impl Iterator<Item = &Request> {
        self.0.values()
    }
    pub(super) fn snapshot(&self, feed: &str) -> Vec<Request> {
        self.0
            .values()
            .filter(|request| request.feed == feed)
            .cloned()
            .collect()
    }
}

#[derive(Clone)]
pub(super) struct Factory {
    pub(super) permit: Arc<()>,
    pub(super) drain: Option<Arc<crate::presence::drain::local::Permit>>,
    pub(super) request: Request,
    pub(super) authority: Authority,
    pub(super) routing_revision: u64,
    pub(super) pending: Option<crate::ddl_ts::merge::Block>,
    pub(super) keyspace: Option<crate::source::KeyspaceIdentity>,
}

pub(super) struct Creation {
    update: watch::Sender<Factory>,
    ready: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Creation {
    fn drop(&mut self) {
        self.task.abort();
        self.ready.notify_waiters();
    }
}

fn status(request: &Request, instance: u64) -> Value {
    let route = &request.route;
    let mut value = json!({"feed":request.feed,"role":request.role,"id":route.replica,"table":route.table,
        "span":route.span,"capture":route.capture,"revision":request.revision,"instance":instance,
        "layout_revision":route.layout_revision,"catalog_revision":route.catalog_revision,
        "checkpoint":request.checkpoint,"start":request.start,"state":"idle","control_parent":request.parent});
    if let Some(stage) = &request.staged {
        value["schema"] = json!(stage);
        value["state"] = json!("preparing");
    }
    value
}

fn retain_start(request: &mut Request, observed: &Value) {
    // Assignment revisions authorize delivery; they do not create another
    // physical dispatcher or erase its original startup boundary.
    if observed.get("merge").is_none() && observed.get("schema").is_none() {
        request.start = serde_json::from_value(observed["start"].clone()).unwrap();
        request.checkpoint = request
            .checkpoint
            .max(observed["checkpoint"].as_u64().unwrap());
    }
}
fn adopt(actor: &mut SpanActor, mut factory: Factory) {
    factory.drain = actor.update.borrow().drain.clone();
    let mut observed = actor.status.lock().unwrap();
    if observed.get("merge").is_some() {
        if let Some(pending) = factory.pending {
            log::info!("merge dispatcher uses pending block event to calculate start ts feed={} mergedDispatcher={} pendingCommitTs={} pendingIsSyncPoint={} startTs={} skipSyncpointAtStartTs={} skipDMLAsStartTs={}",factory.request.feed,factory.request.route.id(),pending.ts,pending.syncpoint,factory.request.start.ts,factory.request.start.skip_syncpoint,factory.request.start.skip_dml);
        }
    }
    retain_start(&mut factory.request, &observed);
    *observed = status(&factory.request, actor.instance);
    actor.revision = factory.request.revision;
    actor.update.send_replace(factory);
}

pub(super) fn install(
    registry: &mut SpanRegistry,
    factory: Factory,
    mut stopped: watch::Receiver<bool>,
    mut failed: watch::Receiver<bool>,
) -> Arc<Mutex<Value>> {
    let request = &factory.request;
    let role = request.role.clone();
    let revision = request.revision;
    let observed = Arc::new(Mutex::new(status(request, revision)));
    log::info!("new dispatcher created feed={} dispatcher={} tableID: {} startTs={} skipSyncpointAtStartTs={} skipDMLAsStartTs={}",
        request.feed, request.route.replica, request.route.span.table_id, request.start.ts, request.start.skip_syncpoint, request.start.skip_dml);
    if let Some(pending) = factory.pending {
        log::info!("merge dispatcher uses pending block event to calculate start ts feed={} mergedDispatcher={} pendingCommitTs={} pendingIsSyncPoint={} startTs={} skipSyncpointAtStartTs={} skipDMLAsStartTs={}", request.feed, request.route.id(), pending.ts, pending.syncpoint, request.start.ts, request.start.skip_syncpoint, request.start.skip_dml);
    }
    let (update, mut assignments) = watch::channel(factory);
    let status = observed.clone();
    let task = tokio::spawn(async move {
        loop {
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>break,
                _=crate::presence::fenced(&mut failed)=>break,
                changed=assignments.changed()=>if changed.is_err() { break; },
                _=tokio::time::sleep(Duration::from_millis(500))=>{
                    let current = assignments.borrow_and_update().clone();
                    if current.authority.check().await.is_err() {
                        let mut state = status.lock().unwrap();
                        let active=assignments.borrow();
                        if Arc::ptr_eq(&active.permit,&current.permit) && state["revision"] == current.request.revision && !matches!(state["state"].as_str(),Some("closing"|"stopped")) {
                            state["state"] = json!("fenced");
                        }
                    }
                },
            }
        }
        let mut state = status.lock().unwrap();
        if !matches!(state["state"].as_str(), Some("closing" | "stopped")) {
            state["state"] = json!("fenced");
        }
    });
    registry.actors.insert(
        role,
        SpanActor {
            receipt: None,
            revision,
            instance: revision,
            status: observed.clone(),
            update,
            task,
        },
    );
    observed
}

// Native Create requests evaluate the pause once for an accepted cohort.
// Every new member holds this gate; retries reuse their original Creation.
struct Gate {
    opened: watch::Receiver<bool>,
    task: tokio::task::JoinHandle<()>,
}
impl Gate {
    fn new(mut stopped: watch::Receiver<bool>, mut failed: watch::Receiver<bool>) -> Arc<Self> {
        let (opened, receiver) = watch::channel(false);
        let task = tokio::spawn(async move {
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>return,
                _=crate::presence::fenced(&mut failed)=>return,
                _=crate::failpoints::value(BLOCK_CREATE)=>{},
            }
            opened.send_replace(true);
        });
        Arc::new(Self {
            opened: receiver,
            task,
        })
    }
    async fn wait(&self) -> bool {
        let mut opened = self.opened.clone();
        loop {
            if *opened.borrow_and_update() {
                return true;
            }
            if opened.changed().await.is_err() {
                return false;
            }
        }
    }
}
impl Drop for Gate {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn create(
    gate: Arc<Gate>,
    registry: Weak<Mutex<SpanRegistry>>,
    epochs: Arc<Mutex<MaintainerEpochs>>,
    mut update: watch::Receiver<Factory>,
    ready: Arc<tokio::sync::Notify>,
    mut stopped: watch::Receiver<bool>,
    mut failed: watch::Receiver<bool>,
) {
    // The shared pause outlives HTTP cancellation and parent adoption.
    tokio::select! {biased;
        _=crate::presence::fenced(&mut stopped)=>return,
        _=crate::presence::fenced(&mut failed)=>return,
        opened=gate.wait()=>if !opened { return; },
    }
    drop(gate);
    loop {
        let factory = update.borrow_and_update().clone();
        let request = &factory.request;
        if factory.authority.check().await.is_ok() {
            let epochs = epochs.lock().unwrap();
            if epochs.check(&request.feed, request.parent).is_ok() {
                let Some(registry) = registry.upgrade() else {
                    return;
                };
                let mut registry = registry.lock().unwrap();
                if registry.journal.current(request)
                    && (request.staged.is_some()
                        || registry.routing.get(&request.feed).is_none_or(|fence| {
                            fence
                                .check(request.parent, factory.routing_revision)
                                .is_ok()
                        }))
                {
                    let ticket = request.clone();
                    install(&mut registry, factory, stopped.clone(), failed.clone());
                    if ticket.staged.is_none() {
                        assert!(registry.journal.finish(&ticket));
                    }
                    ready.notify_waiters();
                    return;
                }
            }
        }
        // Parent loss keeps the accepted request for bootstrap. Only a fresh,
        // validated assignment can authorize its eventual local creation.
        tokio::select! {biased;
            _=crate::presence::fenced(&mut stopped)=>return,
            _=crate::presence::fenced(&mut failed)=>return,
            changed=update.changed()=>if changed.is_err() { return; },
            _=tokio::time::sleep(Duration::from_millis(500))=>{},
        }
    }
}

impl Service {
    pub(crate) fn prune_drain_work(&self) {
        let mut registry = self.span_actors.lock().unwrap();
        registry.actors.retain(|_, actor| !actor.task.is_finished());
        registry
            .creations
            .retain(|_, creation| !creation.task.is_finished());
    }
    // Acceptance is independent of physical construction and HTTP lifetime.
    // In particular, another CREATE can be accepted while this gate is paused.
    pub(super) fn enqueue_staged(&self, mut factory: Factory) -> Result<Value> {
        let epochs = self.maintainer_epochs.lock().unwrap();
        let mut registry = self.span_actors.lock().unwrap();
        let request = &factory.request;
        epochs.check(&request.feed, request.parent)?;
        registry.actors.retain(|_, actor| !actor.task.is_finished());
        registry
            .creations
            .retain(|_, creation| !creation.task.is_finished());
        let ack = json!({"role":request.role,"revision":request.revision,"accepted":true});
        // A canonical delivery assignment always wins over discovery.
        if registry
            .journal
            .snapshot(&request.feed)
            .iter()
            .any(|old| old.role == request.role && old.staged.is_none())
        {
            return Ok(ack);
        }
        if let Some(actor) = registry.actors.get(&request.role) {
            if actor.status.lock().unwrap().get("schema").is_none() {
                return Ok(ack);
            }
        }
        if registry
            .retired
            .get(&request.role)
            .is_some_and(|retired| *retired >= request.revision)
        {
            return Err(crate::presence::AssignmentChanged.into());
        }
        if !registry.actors.contains_key(&request.role) {
            factory.drain = match registry.creations.get(&request.role) {
                Some(creation) => creation.update.borrow().drain.clone(),
                None => Some(Arc::new(self.drain.enter(self.source)?)),
            };
        }
        let (ticket, fresh) = registry.journal.begin(factory.request.clone())?;
        factory.request = ticket.clone();
        if let Some(actor) = registry.actors.get_mut(&ticket.role) {
            adopt(actor, factory);
        } else if let Some(creation) = registry.creations.get(&ticket.role) {
            factory.drain = creation.update.borrow().drain.clone();
            creation.update.send_replace(factory);
        } else {
            let (update, receiver) = watch::channel(factory);
            let ready = Arc::new(tokio::sync::Notify::new());
            let task = tokio::spawn(create(
                Gate::new(self.stopped.clone(), self.failed.clone()),
                Arc::downgrade(&self.span_actors),
                self.maintainer_epochs.clone(),
                receiver,
                ready.clone(),
                self.stopped.clone(),
                self.failed.clone(),
            ));
            registry.creations.insert(
                ticket.role.clone(),
                Creation {
                    update,
                    ready,
                    task,
                },
            );
        }
        if fresh {
            log::info!("store current working add operator feed={} TableID: {} dispatcher={} parent={} revision={}", ticket.feed, ticket.route.span.table_id, ticket.route.replica, ticket.parent, ticket.revision);
        }
        Ok(ack)
    }
    pub(super) async fn create_spans(&self, members: &mut [Prepared]) -> Result<()> {
        self.refresh_drain().await?;
        self.create_after_drain_check(members).await
    }
    pub(super) async fn create_after_drain_check(&self, members: &mut [Prepared]) -> Result<()> {
        let mut factories = Vec::new();
        for (index, member) in members.iter().enumerate() {
            let Operation::Span { route, memory, .. } = &member.header.operation else {
                continue;
            };
            if member.config.mq.is_some() {
                // MQ DML remains on its ordered broker delivery path. Empty
                // block/PASS RPCs own real fenced intent roles, but do not
                // create SQL row writers or publish range data checkpoints.
                ensure!(
                    member
                        .header
                        .operation
                        .permits_span_sink(member.config.mq.as_ref(), &member.config.downstream,),
                    "invalid MQ DDL participant"
                );
                continue;
            }
            ensure!(
                *memory == 0 || (4096..=member.config.sorter.memory_quota_bytes).contains(memory),
                "invalid dispatcher creation memory budget"
            );
            let request = Request {
                action: Action::Create,
                feed: member.header.feed.clone(),
                role: member.role.clone(),
                source: self.source,
                capture: route.capture.clone(),
                parent: member.work.parent,
                revision: member.revision,
                target_revision: None,
                route: route.clone(),
                checkpoint: member.header.checkpoint,
                start: member.work.recovery.range_start(
                    route.table,
                    &route.replica,
                    &route.span,
                    member.header.after.unwrap_or(member.header.checkpoint),
                ),
                staged: None,
            };
            request.validate(
                self.source,
                &member.header.feed,
                &self.registration.capture_id,
            )?;
            factories.push((
                index,
                Factory {
                    permit: Arc::new(()),
                    drain: None,
                    request,
                    authority: member.authority.clone(),
                    routing_revision: member
                        .work
                        .routing
                        .context("span has no routing revision")?
                        .2,
                    pending: member.work.recovery.range_blocks.get(&route.id()).copied(),
                    keyspace: member.config.keyspace.clone(),
                },
            ));
        }
        if factories.is_empty() {
            return Ok(());
        }
        // A physical Remove can finish after a delivery assignment was
        // installed, leaving the identical durable work behind. assign_many
        // would reuse that revision forever. Only the registered receiver
        // which actually recorded that retirement may invalidate the exact
        // admitted role; do not turn a remote error string into authority.
        let retired = {
            let registry = self.span_actors.lock().unwrap();
            factories
                .iter()
                .filter_map(|(index, factory)| {
                    registry
                        .retired
                        .get(&factory.request.role)
                        .is_some_and(|revision| *revision >= factory.request.revision)
                        .then_some(*index)
                })
                .collect::<Vec<_>>()
        };
        if !retired.is_empty() {
            for index in retired {
                let member = &members[index];
                member
                    .authority
                    .invalidate_bound_assignment(&member.role, member.revision)
                    .await?;
                log::info!(
                    "invalidated retired dispatcher delivery assignment role={} revision={}",
                    member.role,
                    member.revision
                );
            }
            return Err(crate::presence::AssignmentChanged.into());
        }
        super::schema::activate_cohort(
            &factories
                .iter()
                .map(|(index, factory)| {
                    let member = &members[*index];
                    (&member.authority, &factory.request, member.header.ts)
                })
                .collect::<Vec<_>>(),
        )
        .await?;
        let activates_merge = {
            let registry = self.span_actors.lock().unwrap();
            factories.iter().any(|(_, factory)| {
                registry
                    .actors
                    .get(&factory.request.role)
                    .is_some_and(|actor| actor.status.lock().unwrap().get("merge").is_some())
            })
        };
        if activates_merge {
            let mut stopped = self.stopped.clone();
            let mut failed = self.failed.clone();
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>return Err(crate::worker::Stopped.into()),
                _=crate::presence::fenced(&mut failed)=>anyhow::bail!("capture fenced before merge activation"),
                _=crate::failpoints::value("ticdc-rs/dispatcher/BeforeMergeActivation")=>{},
            }
        }
        let schema_tables =
            {
                let registry = self.span_actors.lock().unwrap();
                factories
                    .iter()
                    .filter_map(|(_, factory)| {
                        let request = &factory.request;
                        let staged =
                            registry.actors.get(&request.role).is_some_and(|actor| {
                                actor.status.lock().unwrap().get("schema").is_some()
                            }) || registry.journal.0.get(&request.role).is_some_and(|old| {
                                old.feed == request.feed && old.staged.is_some()
                            });
                        staged.then_some(request.route.table)
                    })
                    .collect::<BTreeSet<_>>()
            };
        for table in schema_tables {
            let point = format!("ticdc-rs/dispatcher/BeforeSchemaAdoption/{table}");
            let mut stopped = self.stopped.clone();
            let mut failed = self.failed.clone();
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>return Err(crate::worker::Stopped.into()),
                _=crate::presence::fenced(&mut failed)=>anyhow::bail!("capture fenced before schema adoption"),
                _=crate::failpoints::value(&point)=>{},
            }
        }
        // intersect verifies the complete union against etcd before returning.
        Authority::intersect(
            &factories
                .iter()
                .map(|(_, factory)| factory.authority.clone())
                .collect::<Vec<_>>(),
        )
        .await?;
        let mut waiting = Vec::new();
        {
            // Always acquire the epoch cache before the actor registry.
            let epochs = self.maintainer_epochs.lock().unwrap();
            let mut registry = self.span_actors.lock().unwrap();
            registry.actors.retain(|_, actor| !actor.task.is_finished());
            registry
                .creations
                .retain(|_, creation| !creation.task.is_finished());
            let mut journal = registry.journal.clone();
            let mut accepted = Vec::new();
            for (index, mut factory) in factories {
                let request = &factory.request;
                epochs.check(&request.feed, request.parent)?;
                if let Some(fence) = registry.routing.get(&request.feed) {
                    fence.check(request.parent, factory.routing_revision)?;
                }
                if registry
                    .retired
                    .get(&request.role)
                    .is_some_and(|retired| *retired >= request.revision)
                    || registry.journal.removing_role(&request.role)
                {
                    return Err(crate::presence::AssignmentChanged.into());
                }
                if let Some(actor) = registry.actors.get_mut(&request.role) {
                    ensure!(
                        actor.revision <= request.revision
                            || actor.status.lock().unwrap().get("merge").is_some()
                            || actor.status.lock().unwrap().get("schema").is_some(),
                        "stale dispatcher delivery assignment"
                    );
                    members[index].span_actor = Some(actor.status.clone());
                    let merged = journal.snapshot(&request.feed).into_iter().find(|ticket| {
                        ticket.role == request.role
                            && (ticket.action == Action::Merge || ticket.staged.is_some())
                    });
                    adopt(actor, factory);
                    if let Some(ticket) = merged {
                        assert!(journal.finish(&ticket));
                    }
                    continue;
                }
                factory.drain = match registry.creations.get(&request.role) {
                    Some(creation) => creation.update.borrow().drain.clone(),
                    None => Some(Arc::new(self.drain.enter(self.source)?)),
                };
                let (ticket, fresh) = journal.begin(factory.request)?;
                factory.request = ticket;
                accepted.push((index, factory, fresh));
            }
            // Publish the whole validated cohort before any worker can pass
            // the creation gate or any caller can wait for an actor.
            registry.journal = journal;
            let mut gate = None;
            for (index, factory, fresh) in accepted {
                let ticket = &factory.request;
                if fresh {
                    log::info!("store current working add operator feed={} TableID: {} dispatcher={} parent={} revision={}", ticket.feed, ticket.route.span.table_id, ticket.route.replica, ticket.parent, ticket.revision);
                }
                if let Some(creation) = registry.creations.get(&ticket.role) {
                    waiting.push((index, creation.ready.clone()));
                    let mut factory = factory;
                    factory.drain = creation.update.borrow().drain.clone();
                    creation.update.send_replace(factory);
                } else {
                    let role = ticket.role.clone();
                    let (update, receiver) = watch::channel(factory);
                    let ready = Arc::new(tokio::sync::Notify::new());
                    let gate = gate
                        .get_or_insert_with(|| Gate::new(self.stopped.clone(), self.failed.clone()))
                        .clone();
                    let task = tokio::spawn(create(
                        gate,
                        Arc::downgrade(&self.span_actors),
                        self.maintainer_epochs.clone(),
                        receiver,
                        ready.clone(),
                        self.stopped.clone(),
                        self.failed.clone(),
                    ));
                    waiting.push((index, ready.clone()));
                    registry.creations.insert(
                        role,
                        Creation {
                            update,
                            ready,
                            task,
                        },
                    );
                }
            }
        }
        for (index, ready) in waiting {
            let member = &mut members[index];
            let mut stopped = self.stopped.clone();
            let mut failed = self.failed.clone();
            loop {
                let notified = ready.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let registry = self.span_actors.lock().unwrap();
                    if let Some(actor) = registry.actors.get(&member.role).filter(|actor| {
                        actor.revision == member.revision && !actor.task.is_finished()
                    }) {
                        member.span_actor = Some(actor.status.clone());
                        break;
                    }
                    if !registry.journal.creating(&member.role, member.revision) {
                        return Err(crate::presence::AssignmentChanged.into());
                    }
                }
                tokio::select! {biased;
                    _=crate::presence::fenced(&mut stopped)=>return Err(crate::worker::Stopped.into()),
                    _=crate::presence::fenced(&mut failed)=>anyhow::bail!("capture lost registration during dispatcher creation"),
                    _=&mut notified=>{},
                    _=tokio::time::sleep(Duration::from_millis(500))=>member.authority.check().await?,
                }
            }
            member.authority.check().await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn merge_activation_replaces_only_the_provisional_start_and_checkpoint() {
        let mut merged = request(10, 20);
        merged.start.skip_dml = true;
        merged.start.skip_syncpoint = true;
        let expected = merged.clone();
        let provisional = json!({"merge":{"operation":"pending"},"checkpoint":999,"start":{"ts":1,"skip_dml":false,"skip_syncpoint":false}});
        retain_start(&mut merged, &provisional);
        assert_eq!(merged, expected);
        let mut ordinary = request(10, 20);
        let observed =
            json!({"checkpoint":120,"start":{"ts":70,"skip_dml":false,"skip_syncpoint":true}});
        retain_start(&mut ordinary, &observed);
        assert_eq!(ordinary.start.ts, 70);
        assert!(!ordinary.start.skip_dml);
        assert!(ordinary.start.skip_syncpoint);
        assert_eq!(ordinary.checkpoint, 120);
    }
    fn request(parent: u64, revision: u64) -> Request {
        let feed = "7:managed:controller:feed".to_owned();
        let route = crate::span_sink::Route {
            table: 10,
            replica: "range".into(),
            span: crate::source::Span {
                table_id: 10,
                start: vec![1],
                end: vec![2],
            },
            capture: "capture".into(),
            layout_revision: 5,
            catalog_revision: 6,
            hint_revision: None,
        };
        Request {
            action: Action::Create,
            role: format!("{}/span/{}", slot(&feed), route.id()),
            feed,
            source: 7,
            capture: "capture".into(),
            parent,
            revision,
            target_revision: None,
            route,
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                skip_dml: false,
                skip_syncpoint: false,
            },
            staged: None,
        }
    }
    #[test]
    fn lost_attempt_keeps_the_accepted_start_and_new_parent_supersedes_its_completion() {
        let mut journal = Journal::default();
        let original = request(10, 20);
        original.validate(7, &original.feed, "capture").unwrap();
        let (ticket, fresh) = journal.begin(original.clone()).unwrap();
        assert!(fresh);
        let mut retry = original.clone();
        retry.checkpoint = 200;
        retry.start.ts = 200;
        let (retained, fresh) = journal.begin(retry).unwrap();
        assert!(!fresh);
        assert_eq!(retained, ticket);
        let mut replacement = request(30, 40);
        replacement.checkpoint = 300;
        replacement.start.ts = 300;
        let (adopted, fresh) = journal.begin(replacement).unwrap();
        assert!(fresh);
        assert_eq!(adopted.start, ticket.start);
        assert_eq!(adopted.checkpoint, ticket.checkpoint);
        assert!(!journal.finish(&ticket));
        assert!(journal.begin(original).is_err());
        assert!(journal.finish(&adopted));
        assert!(journal.snapshot(&ticket.feed).is_empty());
    }
    #[test]
    fn removal_targets_one_physical_instance_across_parent_and_delivery_changes() {
        let mut remove = request(30, 40);
        remove.action = Action::Remove;
        remove.target_revision = Some(20);
        remove.validate(7, &remove.feed, "capture").unwrap();
        let mut journal = Journal::default();
        journal.begin(remove.clone()).unwrap();
        let mut adopted = remove.clone();
        adopted.parent = 50;
        adopted.revision = 60;
        adopted.validate(7, &adopted.feed, "capture").unwrap();
        journal.begin(adopted.clone()).unwrap();
        assert!(!journal.finish(&remove));
        let mut wrong = adopted.clone();
        wrong.target_revision = Some(21);
        assert!(journal.begin(wrong).is_err());
        let mut wrong = adopted.clone();
        wrong.target_revision = Some(60);
        assert!(wrong.validate(7, &wrong.feed, "capture").is_err());
        let mut wrong = adopted.clone();
        wrong.action = Action::Create;
        assert!(wrong.validate(7, &wrong.feed, "capture").is_err());
        assert!(journal.finish(&adopted));
    }
    #[test]
    fn request_identity_rejects_foreign_context_and_revision_reuse() {
        let original = request(10, 20);
        assert!(original.validate(8, &original.feed, "capture").is_err());
        assert!(original.validate(7, "other", "capture").is_err());
        assert!(original.validate(7, &original.feed, "other").is_err());
        let mut journal = Journal::default();
        journal.begin(original.clone()).unwrap();
        let mut conflicting = original.clone();
        conflicting.route.catalog_revision += 1;
        assert!(journal.begin(conflicting).is_err());
        assert_eq!(journal.snapshot(&original.feed), vec![original]);
    }
    #[test]
    fn canonical_work_replaces_a_newer_discovery_request_with_its_actual_recovery_boundary() {
        let mut discovered = request(10, 50);
        discovered.staged = Some(super::super::schema::Stage {
            session_revision: 11,
            descriptor_revision: 12,
            discovered_ts: 100,
        });
        discovered.validate(7, &discovered.feed, "capture").unwrap();
        let mut resumed = discovered.clone();
        resumed.parent = 20;
        resumed.revision = 60;
        resumed.staged.as_mut().unwrap().session_revision = 21;
        // The persisted descriptor predates this new root and session.
        resumed.validate(7, &resumed.feed, "capture").unwrap();
        let mut journal = Journal::default();
        journal.begin(discovered.clone()).unwrap();
        let mut normal = request(10, 30);
        normal.start.ts = 80;
        normal.checkpoint = 90;
        let (adopted, fresh) = journal.begin(normal.clone()).unwrap();
        assert!(fresh);
        assert_eq!(adopted, normal);
        assert!(!journal.finish(&discovered));
        assert!(journal.finish(&normal));
        let mut foreign = normal.clone();
        foreign.capture = "other".into();
        journal.begin(discovered.clone()).unwrap();
        assert!(journal.begin(foreign).is_err());
        // A provisional start is only a discovery hint. Adoption keeps the
        // physical birth while using the delivery assignment's recovery.
        let observed = status(&discovered, 50);
        retain_start(&mut normal, &observed);
        assert_eq!(normal.start.ts, 80);
        assert_eq!(normal.checkpoint, 90);
        assert_eq!(observed["instance"], 50);
        discovered.action = Action::Merge;
        assert!(discovered.validate(7, &discovered.feed, "capture").is_err());
    }
}
