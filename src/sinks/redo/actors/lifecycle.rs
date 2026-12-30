//! Accepted writer construction owns a real task before it owns an execution
//! queue. Delivery revisions may adopt that task or the same physical queue.
use super::*;

const CREATE: &str = "ticdc-rs/dispatcher-manager/BlockCreateDispatcher";

pub(super) struct Physical {
    _drain: Arc<crate::presence::drain::local::Permit>,
    pub instance: u64,
    pub queue: Arc<AsyncMutex<()>>,
    pub bytes: AtomicU64,
    pub checkpoint: AtomicU64,
    pub sql_reuses: AtomicU64,
    pub validation: Mutex<super::super::apply::ValidationCache>,
    pub closing: AtomicBool,
}
impl Physical {
    pub(super) fn new(instance: u64, drain: Arc<crate::presence::drain::local::Permit>) -> Self {
        Self {
            _drain: drain,
            instance,
            queue: Arc::default(),
            bytes: AtomicU64::new(0),
            checkpoint: AtomicU64::new(0),
            sql_reuses: AtomicU64::new(0),
            validation: Mutex::default(),
            closing: AtomicBool::new(false),
        }
    }
}

#[derive(Clone)]
pub(super) struct Assigned {
    pub work: Work,
    pub revision: u64,
    pub authority: Authority,
}
impl Assigned {
    fn actor(self, physical: Arc<Physical>) -> Arc<Actor> {
        Arc::new(Actor {
            work: self.work,
            revision: self.revision,
            authority: self.authority,
            physical,
        })
    }
}
impl Work {
    fn retained_by_parent(&self, root: &Value) -> bool {
        // Coordinator adoption first fences the old assignment with run=false
        // while its feed remains normal. Keep inert queues for that handoff;
        // delivery still checks the exact running assignment separately.
        root["entry"]["state"] == "normal"
            && root["binding"]["cluster_id"].as_u64() == Some(self.source)
            && root["entry"]["redo"]["level"] == "eventual"
            && root["entry"]["generation"]
                .as_str()
                .is_some_and(|generation| {
                    self.owner == format!("{}/redo/{generation}", self.parent)
                })
    }

    // Parent and layout epochs authorize delivery, rather than constituting
    // another physical writer. A changed owner, capture or range is a birth.
    pub(in crate::redo) fn same_writer(&self, next: &Self) -> bool {
        self.kind == Kind::Writer
            && next.kind == Kind::Writer
            && self.source == next.source
            && self.archive == next.archive
            && self.owner == next.owner
            && self.parent == next.parent
            && self.capture == next.capture
            && self.downstream == next.downstream
            && self.shape == next.shape
    }
}

pub(super) struct Creation {
    pub instance: u64,
    assignment: watch::Sender<Assigned>,
    ready: watch::Receiver<bool>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Creation {
    fn drop(&mut self) {
        self.task.abort();
    }
}
#[derive(Default)]
pub(super) struct State {
    pub items: BTreeMap<String, Arc<Actor>>,
    pub creating: BTreeMap<String, Creation>,
    pub closing: BTreeMap<String, super::closing::Closing>,
    pub preparing: BTreeMap<String, super::closing::Preparing>,
    pub retiring: BTreeMap<String, super::retiring::Retiring>,
}

impl Registry {
    pub(super) async fn install(&self, request: &Request) -> Result<&'static str> {
        ensure!(
            !*self.stopped.borrow() && !*self.failed.borrow(),
            "redo capture is stopping"
        );
        let existing = {
            let actors = self.actors.lock().unwrap();
            actors
                .items
                .get(&request.role)
                .filter(|actor| actor.revision == request.revision)
                .map(|actor| (actor.authority.clone(), "ready"))
                .or_else(|| {
                    actors.creating.get(&request.role).and_then(|creation| {
                        let assigned = creation.assignment.borrow();
                        (assigned.revision == request.revision)
                            .then(|| (assigned.authority.clone(), "creating"))
                    })
                })
        };
        if let Some((authority, state)) = existing {
            // A failed ownership check permanently fences this handle. Pruning
            // can retain the writer, so revalidate even an unchanged revision
            // before binding a fresh handle to its queue or pending Create.
            if !authority.is_fenced() {
                authority.check().await?;
                return Ok(state);
            }
        }
        let assigned = self.validate(request).await?;
        self.refresh_drain().await?;
        if super::super::retirement::closing::retired(&assigned.authority, &assigned.work)
            .await?
            .is_some()
        {
            self.actors.lock().unwrap().creating.remove(&request.role);
            return Ok("retired");
        }
        let mut actors = self.actors.lock().unwrap();
        if let Some(closing) = actors.closing.get(&request.role) {
            if closing.done.load(Ordering::Acquire) {
                if closing.independent()
                    || assigned.work.layout_revision <= closing.work().layout_revision
                {
                    return Ok("closed");
                }
                actors.closing.remove(&request.role);
            }
        }
        if let Some(prepared) = actors.preparing.get(&request.role) {
            ensure!(
                prepared.work().same_writer(&assigned.work),
                "redo merge adoption identity changed"
            );
            let physical = prepared.physical.clone();
            actors.preparing.remove(&request.role);
            actors
                .items
                .insert(request.role.clone(), assigned.actor(physical));
            return Ok("ready");
        }
        if let Some(old) = actors.items.get(&request.role) {
            ensure!(old.revision <= request.revision, "stale redo activation");
            if old.revision == request.revision {
                ensure!(old.work == assigned.work, "conflicting redo activation");
                if !old.authority.is_fenced() {
                    return Ok("ready");
                }
            }
            if old.revision == request.revision || old.work.same_writer(&assigned.work) {
                let physical = old.physical.clone();
                actors
                    .items
                    .insert(request.role.clone(), assigned.actor(physical));
                return Ok("ready");
            }
        }
        if let Some(old) = actors.creating.get(&request.role) {
            let previous = old.assignment.borrow().clone();
            ensure!(previous.revision <= request.revision, "stale redo Create");
            if previous.work.same_writer(&assigned.work) {
                if previous.revision == request.revision {
                    ensure!(previous.work == assigned.work, "conflicting redo Create");
                    if !previous.authority.is_fenced() {
                        return Ok("creating");
                    }
                }
                old.assignment.send_replace(assigned);
                return Ok("creating");
            } else {
                ensure!(
                    previous.revision < request.revision,
                    "conflicting redo Create identity"
                );
            }
            actors.creating.remove(&request.role);
        }
        // SQL replay retains its existing synchronous activation contract.
        // The table trigger must remain available to publish real DDL actions.
        let drain = Arc::new(self.drain.enter(self.source)?);
        if assigned.work.kind != Kind::Writer || assigned.work.shape.table == 0 {
            actors.items.insert(
                request.role.clone(),
                assigned.actor(Arc::new(Physical::new(request.revision, drain))),
            );
            return Ok("ready");
        }
        let role = request.role.clone();
        let instance = request.revision;
        let (assignment, updates) = watch::channel(assigned.clone());
        let (completed, ready) = watch::channel(false);
        let registry = self.clone();
        let key = role.clone();
        let task = tokio::spawn(async move {
            registry
                .construct(key, instance, updates, completed, drain)
                .await;
        });
        actors.creating.insert(
            role.clone(),
            Creation {
                instance,
                assignment,
                ready,
                task,
            },
        );
        log::info!("store current working add operator feed={} kind=redo-writer TableID: {} dispatcher={} parent={} revision={} instance={instance}", assigned.work.parent, assigned.work.shape.span.as_ref().map_or(assigned.work.shape.table,|span|span.table_id), assigned.work.shape.replica, assigned.work.parent_epoch, assigned.revision);
        Ok("creating")
    }

    async fn construct(
        &self,
        role: String,
        instance: u64,
        mut assignments: watch::Receiver<Assigned>,
        completed: watch::Sender<bool>,
        drain: Arc<crate::presence::drain::local::Permit>,
    ) {
        let mut stopped = self.stopped.clone();
        let mut failed = self.failed.clone();
        // Evaluate a counted pause once for this construction. Rebinding a
        // parent while paused does not consume another construction or gate.
        tokio::select! {biased;
            _=crate::presence::fenced(&mut stopped)=>return,
            _=crate::presence::fenced(&mut failed)=>return,
            _=crate::failpoints::value(CREATE)=>{},
        }
        loop {
            let assigned = assignments.borrow_and_update().clone();
            if assigned.authority.check().await.is_ok() {
                match super::super::retirement::closing::retired(
                    &assigned.authority,
                    &assigned.work,
                )
                .await
                {
                    Ok(Some(_)) => {
                        let mut actors = self.actors.lock().unwrap();
                        if actors
                            .creating
                            .get(&role)
                            .is_some_and(|creation| creation.instance == instance)
                        {
                            actors.creating.remove(&role);
                        }
                        return;
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                    Ok(None) => {}
                }
                let mut actors = self.actors.lock().unwrap();
                let current = actors.creating.get(&role).is_some_and(|creation| {
                    creation.instance == instance
                        && creation.assignment.borrow().revision == assigned.revision
                        && !assigned.authority.is_fenced()
                });
                if current {
                    let actor = assigned.actor(Arc::new(Physical::new(instance, drain.clone())));
                    log::info!("new dispatcher created feed={} kind=redo-writer dispatcher={} tableID: {} parent={} revision={} instance={instance}", actor.work.parent, actor.work.shape.replica, actor.work.shape.span.as_ref().map_or(actor.work.shape.table,|span|span.table_id), actor.work.parent_epoch, actor.revision);
                    actors.items.insert(role.clone(), actor);
                    // Notify every delivery waiter before dropping this task's
                    // handle. Removing its journal and installing are atomic.
                    completed.send_replace(true);
                    actors.creating.remove(&role);
                    return;
                }
            }
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>return,
                _=crate::presence::fenced(&mut failed)=>return,
                changed=assignments.changed()=>if changed.is_err(){return;},
                _=tokio::time::sleep(Duration::from_millis(500))=>{},
            }
        }
    }

    pub(super) async fn wait(&self, role: &str, revision: u64) -> Result<Arc<Actor>> {
        let mut stopped = self.stopped.clone();
        let mut failed = self.failed.clone();
        loop {
            let mut ready = {
                let actors = self.actors.lock().unwrap();
                if let Some(actor) = actors.items.get(role) {
                    ensure!(actor.revision <= revision, "redo actor revision changed");
                    if actor.revision == revision {
                        return Ok(actor.clone());
                    }
                }
                let creation = actors
                    .creating
                    .get(role)
                    .context("redo execution object is not installed")?;
                ensure!(
                    creation.assignment.borrow().revision == revision,
                    "redo Create revision changed"
                );
                creation.ready.clone()
            };
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>anyhow::bail!("redo capture stopped before Create completed"),
                _=crate::presence::fenced(&mut failed)=>anyhow::bail!("redo capture fenced before Create completed"),
                result=ready.wait_for(|value|*value)=>{result.context("redo Create was cancelled")?;},
            }
        }
    }

    pub(super) async fn live_parent(&self, work: &Work) -> Result<Option<Value>> {
        let Some((bytes, _)) = self.authority.assignment(&work.parent).await? else {
            return Ok(None);
        };
        let root: Value = serde_json::from_slice(&bytes)?;
        if !work.retained_by_parent(&root) {
            return Ok(None);
        }
        Ok(Some(root))
    }
    // Retention preserves a real queue or accepted task; it grants no write
    // authority. Every actual delivery still checks its exact assignment.
    pub(super) async fn desired(&self, work: &Work) -> Result<bool> {
        if work.kind != Kind::Writer {
            return Ok(false);
        }
        let Some(root) = self.live_parent(work).await? else {
            return Ok(false);
        };
        if work.discovery.is_some() {
            return super::super::discovery::retained(&self.authority, work).await;
        }
        let (plan, revision) = layout::Plan::load(&self.authority, &work.namespace()).await?;
        if work.shape.table == 0 {
            return Ok(root["target"] == work.capture);
        }
        Ok(plan
            .verify(
                &layout::Assignment {
                    table: work.shape.table,
                    replica: work.shape.replica.clone(),
                    revision,
                },
                work.shape.span.as_ref(),
                &work.capture,
            )
            .is_ok())
    }

    pub(super) async fn prune(&self) {
        let (items, creating) = {
            let actors = self.actors.lock().unwrap();
            (
                actors
                    .items
                    .iter()
                    .map(|(role, actor)| (role.clone(), actor.clone()))
                    .collect::<Vec<_>>(),
                actors
                    .creating
                    .iter()
                    .map(|(role, creation)| {
                        (
                            role.clone(),
                            creation.instance,
                            creation.assignment.borrow().clone(),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
        };
        self.sql
            .lock()
            .unwrap()
            .retain(|_, entry| entry.used.elapsed() <= SQL_CACHE_IDLE);
        for (role, actor) in items {
            actor.physical.validation.lock().unwrap().expire();
            if actor.authority.check().await.is_ok() {
                continue;
            }
            if actor.work.kind == Kind::Writer
                && !matches!(self.desired(&actor.work).await, Ok(false))
            {
                continue;
            }
            let mut actors = self.actors.lock().unwrap();
            if actors
                .items
                .get(&role)
                .is_some_and(|current| Arc::ptr_eq(current, &actor))
            {
                actors.items.remove(&role);
                self.sql
                    .lock()
                    .unwrap()
                    .retain(|(_, key), entry| key != &role || entry.revision != actor.revision);
            }
        }
        for (role, instance, assigned) in creating {
            if assigned.authority.check().await.is_ok()
                || !matches!(self.desired(&assigned.work).await, Ok(false))
            {
                continue;
            }
            let mut actors = self.actors.lock().unwrap();
            if actors.creating.get(&role).is_some_and(|current| {
                current.instance == instance
                    && current.assignment.borrow().revision == assigned.revision
            }) {
                actors.creating.remove(&role);
            }
        }
        self.prune_topology().await;
        self.prune_retirements().await;
    }

    pub(super) async fn reports(&self) -> (Vec<Value>, Vec<Value>) {
        let (items, creating) = {
            let actors = self.actors.lock().unwrap();
            (
                actors
                    .items
                    .iter()
                    .map(|(role, actor)| (role.clone(), actor.clone()))
                    .collect::<Vec<_>>(),
                actors
                    .creating
                    .iter()
                    .map(|(role, creation)| {
                        (
                            role.clone(),
                            creation.instance,
                            creation.assignment.borrow().clone(),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
        };
        let mut reports = Vec::new();
        for (role, actor) in items {
            if actor.authority.check().await.is_ok() {
                let mut value = report(&role, &actor.work, actor.revision, actor.physical.instance);
                value["state"] = json!(if actor.physical.closing.load(Ordering::Acquire) {
                    "closing"
                } else if actor.work.discovery.is_some() {
                    "preparing"
                } else {
                    "ready"
                });
                value["bytes"] = json!(actor.physical.bytes.load(Ordering::Relaxed));
                value["checkpoint"] = json!(actor.physical.checkpoint.load(Ordering::Relaxed));
                value["sql_connection_reuses"] =
                    json!(actor.physical.sql_reuses.load(Ordering::Relaxed));
                reports.push(value);
            }
        }
        let mut operators = Vec::new();
        for (role, instance, assigned) in creating {
            if assigned.authority.check().await.is_ok() {
                let mut value = report(&role, &assigned.work, assigned.revision, instance);
                value["action"] = json!("create");
                value["state"] = json!("creating");
                operators.push(value);
            }
        }
        (reports, operators)
    }
}

pub(super) fn report(role: &str, work: &Work, revision: u64, instance: u64) -> Value {
    json!({"role":role,"revision":revision,"instance":instance,"kind":work.kind,"owner":work.owner,"archive":work.archive,"source":work.source,"parent":work.parent,"parent_epoch":work.parent_epoch,"capture":work.capture,"namespace":work.namespace(),"shape":work.shape,"layout_revision":work.layout_revision,"discovery":work.discovery})
}

#[cfg(test)]
mod tests {
    use super::*;
    fn writer() -> Work {
        Work {
            kind: Kind::Writer,
            archive: "archive".into(),
            owner: "7:managed:c:f/redo/g".into(),
            source: 7,
            parent: "7:managed:c:f".into(),
            parent_epoch: 10,
            coordinator: "owner".into(),
            coordinator_epoch: 3,
            capture: "a".into(),
            address: "a:8300".into(),
            downstream: String::new(),
            shape: Shape {
                table: 42,
                replica: "replica".into(),
                span: Some(crate::source::Span {
                    table_id: 42,
                    start: vec![1],
                    end: vec![2],
                }),
            },
            layout_revision: 20,
            discovery: None,
        }
    }
    #[test]
    fn coordinator_fencing_retains_same_generation_queues_but_pause_revokes_them() {
        let work = writer();
        let root = json!({"run":false,"entry":{"state":"normal","generation":"g",
            "redo":{"level":"eventual"}},"binding":{"cluster_id":7}});
        assert!(work.retained_by_parent(&root));
        for state in ["stopped", "removing", "failed", "finished"] {
            let mut paused = root.clone();
            paused["entry"]["state"] = json!(state);
            assert!(!work.retained_by_parent(&paused), "{state}");
        }
        for (field, replacement) in [
            ("generation", json!("new-generation")),
            ("redo", json!({"level":"none"})),
        ] {
            let mut replaced = root.clone();
            replaced["entry"][field] = replacement;
            assert!(!work.retained_by_parent(&replaced), "{field}");
        }
        let mut other_source = root.clone();
        other_source["binding"]["cluster_id"] = json!(8);
        assert!(!work.retained_by_parent(&other_source));
        assert!(!work.retained_by_parent(&Value::Null));
    }
    #[test]
    fn writer_birth_is_independent_of_delivery_epochs_but_bound_to_physical_identity() {
        let work = writer();
        let mut next = work.clone();
        next.parent_epoch = 30;
        next.coordinator = "new-owner".into();
        next.coordinator_epoch = 25;
        next.layout_revision = 40;
        next.address = "a:8301".into();
        next.discovery = Some(crate::redo::discovery::Stage {
            descriptor_revision: 12,
            session_revision: 13,
            layout_revision: 14,
            discovered_ts: 100,
        });
        assert!(work.same_writer(&next));
        for field in [
            "kind",
            "archive",
            "owner",
            "source",
            "parent",
            "capture",
            "downstream",
            "shape",
        ] {
            let mut changed = serde_json::to_value(&next).unwrap();
            changed[field] = match field {
                "kind" => json!("replay"),
                "source" => json!(8),
                "shape" => json!({"table":42,"replica":"other","span":next.shape.span}),
                _ => json!("other"),
            };
            assert!(
                !work.same_writer(&serde_json::from_value(changed).unwrap()),
                "{field}"
            );
        }
    }
    #[test]
    fn accepted_create_reports_no_data_progress_or_delivery_credentials() {
        let mut work = writer();
        work.downstream = "mysql://user:secret@db".into();
        let value = report(&work.role().unwrap(), &work, 20, 10);
        assert_eq!(value["instance"], 10);
        assert_eq!(value["revision"], 20);
        for field in [
            "checkpoint",
            "bytes",
            "downstream",
            "authority",
            "sql_connection_reuses",
        ] {
            assert!(value.get(field).is_none(), "{field}");
        }
        assert!(!value.to_string().contains("secret"));
    }
}
