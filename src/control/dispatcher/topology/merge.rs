//! A real, non-delivering merge replacement coexists with its retiring parents.
use super::*;
use crate::dispatcher::operators::{self, Action, Factory, Request};
mod ddl;
mod recovery;
pub(crate) use recovery::cancel_lost;
pub(super) use recovery::{load as load_registry, registry_key};

pub(crate) const PATH: &str = "/api/rust/dispatchers/merge";
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Parent {
    replica: Replica,
    instance: u64,
    checkpoint: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    feed: String,
    source: u64,
    operation: String,
    origin_parent: u64,
    parent: u64,
    coordinator: String,
    coordinator_epoch: u64,
    route: crate::span_sink::Route,
    parents: Vec<Parent>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Envelope {
    feed: String,
    role: String,
    operation: String,
    revision: u64,
}
fn key(role: &str, operation: &str) -> String {
    format!("{role}/merge/{operation}")
}
impl Command {
    fn role(&self) -> String {
        format!("{}/span/{}", slot(&self.feed), self.route.id())
    }
    fn envelope(&self, revision: u64) -> Envelope {
        Envelope {
            feed: self.feed.clone(),
            role: self.role(),
            operation: self.operation.clone(),
            revision,
        }
    }
    fn set_parent(&mut self, parent: &Authority) {
        self.parent = parent.epoch;
        self.coordinator = parent.capture_id.clone();
        self.coordinator_epoch = parent.coordinator_epoch;
    }
    fn ticket(&self, revision: u64) -> Result<Request> {
        let checkpoint = self
            .parents
            .iter()
            .map(|p| p.checkpoint)
            .min()
            .context("merge has no parents")?;
        Ok(Request {
            action: Action::Merge,
            feed: self.feed.clone(),
            role: self.role(),
            source: self.source,
            capture: self.route.capture.clone(),
            parent: self.parent,
            revision,
            target_revision: None,
            route: self.route.clone(),
            checkpoint,
            start: crate::ddl_ts::Start {
                ts: checkpoint,
                ..Default::default()
            },
            staged: None,
        })
    }
    fn validate(&self, pending: &Pending) -> Result<()> {
        let transition = pending
            .transitions
            .get(&self.route.table)
            .context("merge intent absent")?;
        ensure!(
            transition.kind == "merge"
                && transition.id == self.operation
                && self.origin_parent > 0
                && self.origin_parent <= self.parent,
            "foreign merge intent"
        );
        let children = children(transition)?;
        let (_, parents) = children
            .iter()
            .find(|(child, _)| {
                child.id == self.route.replica
                    && child.capture == self.route.capture
                    && child.span == self.route.span
            })
            .context("merge replacement is absent from its intent")?;
        ensure!(
            self.parents.len() == parents.len()
                && self
                    .parents
                    .iter()
                    .zip(parents)
                    .all(|(actual, wanted)| actual.replica == *wanted
                        && actual.instance > 0
                        && actual.checkpoint > 0),
            "foreign merge parents"
        );
        Ok(())
    }
    fn member(&self, plan: &Plan) -> bool {
        plan.tables.get(&self.route.table).is_some_and(|layout| {
            layout.spans.iter().any(|child| {
                child.id == self.route.replica
                    && child.capture == self.route.capture
                    && child.span == self.route.span
            })
        }) && plan.merges.get(&self.route.id()).is_some_and(|parents| {
            parents
                .iter()
                .eq(self.parents.iter().map(|parent| &parent.replica))
        })
    }
    async fn proof(&self, authority: &Authority) -> Result<Option<(Authority, bool)>> {
        ensure!(
            self.coordinator == authority.capture_id
                && self.coordinator_epoch == authority.coordinator_epoch,
            "foreign merge coordinator"
        );
        let root = authority.bind_assignment(&self.feed, self.parent).await?;
        let (pending, pending_revision) = load(&root, &self.feed).await?;
        let (plan, layout_revision) = Plan::load(&root, &self.feed).await?;
        let catalog_revision = root
            .assignment(&crate::span_sink::catalog_key(&self.feed))
            .await?
            .context("merge catalog absent")?
            .1;
        if self.route.layout_revision != layout_revision
            || self.route.catalog_revision != catalog_revision
        {
            return Ok(None);
        }
        let waiting = pending
            .transitions
            .get(&self.route.table)
            .is_some_and(|transition| transition.id == self.operation);
        if waiting && pending.transitions[&self.route.table].abort.is_some() {
            return Ok(None);
        }
        let mut bindings = vec![
            (super::key(&self.feed), pending_revision),
            (crate::source::layout::key(&self.feed), layout_revision),
            (crate::span_sink::catalog_key(&self.feed), catalog_revision),
        ];
        if waiting {
            self.validate(&pending)?;
        } else {
            let Some((bytes, revision)) = root.assignment(&results_key(&self.feed)).await? else {
                return Ok(None);
            };
            let results: BTreeMap<i64, String> = serde_json::from_slice(&bytes)?;
            if results.get(&self.route.table) != Some(&self.operation) || !self.member(&plan) {
                return Ok(None);
            }
            bindings.push((results_key(&self.feed), revision));
        }
        Ok(Some((root.bind_assignments(&bindings).await?, waiting)))
    }
}
fn children(transition: &Transition) -> Result<Vec<(Replica, Vec<Replica>)>> {
    if transition.kind != "merge" || transition.source_only {
        return Ok(Vec::new());
    }
    let mut result = Vec::new();
    for child in transition
        .after
        .as_ref()
        .context("merge has no target layout")?
        .spans
        .iter()
        .filter(|child| !transition.old.contains(child))
    {
        let id = crate::span_sink::identity(transition.table, &child.id, &child.span);
        let parents = transition
            .merges
            .get(&id)
            .context("merge has no parent geometry")?;
        ensure!(
            parents.len() == 2
                && parents
                    .iter()
                    .all(|p| transition.old.contains(p) && p.span.table_id == child.span.table_id)
                && parents[0].span.start == child.span.start
                && parents[0].span.end == parents[1].span.start
                && parents[1].span.end == child.span.end,
            "invalid merge parent geometry"
        );
        result.push((child.clone(), parents.clone()));
    }
    ensure!(!result.is_empty(), "merge has no replacement");
    Ok(result)
}
async fn inventories(authority: &Authority) -> Result<BTreeMap<String, Value>> {
    let client = authority
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(4))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut result = BTreeMap::new();
    for (capture, address) in authority.captures().await? {
        let response = crate::messaging::command(
            client.get(authority.tls.uri(&address, "/api/rust/dispatchers")),
            authority,
            &capture,
            "dispatcher/merge/list",
        )
        .await?;
        ensure!(
            response.status().is_success(),
            "merge inventory unavailable"
        );
        let value: Value = response.json()?;
        ensure!(value["capture_id"] == capture, "foreign merge inventory");
        result.insert(capture, value);
    }
    Ok(result)
}
#[derive(Debug)]
struct ParentsNotReady;
impl std::fmt::Display for ParentsNotReady {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("merge parent dispatcher is not ready")
    }
}
impl std::error::Error for ParentsNotReady {}

fn parents(
    feed: &str,
    table: i64,
    replicas: &[Replica],
    inventory: &BTreeMap<String, Value>,
) -> Result<Vec<Parent>> {
    replicas
        .iter()
        .map(|replica| {
            let role = format!(
                "{}/span/{}",
                slot(feed),
                crate::span_sink::identity(table, &replica.id, &replica.span)
            );
            let actor = inventory
                .get(&replica.capture)
                .and_then(|value| value["spans"].as_array())
                .and_then(|actors| {
                    actors.iter().find(|actor| {
                        actor["feed"] == feed
                            && actor["role"] == role
                            && actor["capture"] == replica.capture
                            && actor["table"] == table
                            && actor["span"] == json!(replica.span)
                            && actor.get("merge").is_none()
                            && actor.get("schema").is_none()
                            && !matches!(actor["state"].as_str(), Some("stopped"))
                    })
                })
                .ok_or(ParentsNotReady)?;
            Ok(Parent {
                replica: replica.clone(),
                instance: actor["instance"]
                    .as_u64()
                    .filter(|v| *v > 0)
                    .context("merge parent has no instance")?,
                checkpoint: actor["checkpoint"]
                    .as_u64()
                    .filter(|v| *v > 0)
                    .context("merge parent has no checkpoint")?,
            })
        })
        .collect()
}
// A published initial Region layout can precede its actual parent actors.
// Wait outside layout admission without freezing the feed that creates them.
pub(crate) async fn parents_ready(
    authority: &Authority,
    feed: &str,
    table: i64,
    replicas: &[Replica],
) -> Result<bool> {
    let inventory = inventories(authority).await?;
    let result = match parents(feed, table, replicas, &inventory) {
        Ok(_) => Ok(true),
        Err(error) if error.is::<ParentsNotReady>() => Ok(false),
        Err(error) => Err(error),
    };
    authority.check().await?;
    result
}
// Refuse an uninitialized merge before freezing its feed. A pending Create
// is not evidence that a physical parent is ready for native merge admission.
pub(super) async fn admissible(
    authority: &Authority,
    feed: &str,
    transition: &Transition,
) -> Result<()> {
    let inventory = inventories(authority).await?;
    for (_, replicas) in children(transition)? {
        parents(feed, transition.table, &replicas, &inventory)?;
    }
    authority.check().await
}
// API admission can immediately follow the child's first delivery. Confirm
// that actual working assignment before deciding an older merge still owns
// this table, instead of depending on the maintainer's next graph poll.
pub(super) async fn confirm_working(authority: &Authority, feed: &str) -> Result<()> {
    if recovery::load(authority, feed).await?.0.is_empty() {
        return Ok(());
    }
    let Some((parent, _, _)) = super::root(authority, feed).await? else {
        return Ok(());
    };
    for _ in 0..2 {
        if recovery::load(&parent, feed).await?.0.is_empty() {
            return Ok(());
        }
        let inventory = inventories(&parent).await?;
        match recovery::finish(&parent, feed, &inventory).await {
            Ok(()) => return Ok(()),
            Err(error)
                if error.is::<crate::presence::AssignmentChanged>()
                    || error.is::<crate::presence::OwnershipChanged>() =>
            {
                parent.check().await?
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
pub(super) async fn prepare(
    parent: &Authority,
    feed: &str,
    pending: &Pending,
    pending_revision: u64,
) -> Result<bool> {
    let mut inventory = None;
    let client = parent
        .tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(4))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let captures = parent.captures().await?;
    for transition in pending.transitions.values().filter(|transition| {
        transition.kind == "merge" && !transition.source_only && transition.abort.is_none()
    }) {
        recovery::retain(parent, feed, transition, pending_revision).await?;
        for (child, replicas) in children(transition)? {
            let role = format!(
                "{}/span/{}",
                slot(feed),
                crate::span_sink::identity(transition.table, &child.id, &child.span)
            );
            let command_key = key(&role, &transition.id);
            let saved = parent.assignment(&command_key).await?;
            let mut command = if let Some((bytes, _)) = &saved {
                serde_json::from_slice::<Command>(bytes)?
            } else {
                if inventory.is_none() {
                    inventory = Some(inventories(parent).await?);
                }
                let (_, layout_revision) = Plan::load(parent, feed).await?;
                let catalog_revision = parent
                    .assignment(&crate::span_sink::catalog_key(feed))
                    .await?
                    .context("merge catalog absent")?
                    .1;
                Command {
                    feed: feed.into(),
                    source: feed
                        .split(':')
                        .next()
                        .context("invalid merge feed")?
                        .parse()?,
                    operation: transition.id.clone(),
                    origin_parent: parent.epoch,
                    parent: parent.epoch,
                    coordinator: parent.capture_id.clone(),
                    coordinator_epoch: parent.coordinator_epoch,
                    route: crate::span_sink::Route {
                        table: transition.table,
                        replica: child.id.clone(),
                        span: child.span.clone(),
                        capture: child.capture.clone(),
                        layout_revision,
                        catalog_revision,
                        hint_revision: None,
                    },
                    parents: parents(
                        feed,
                        transition.table,
                        &replicas,
                        inventory.as_ref().unwrap(),
                    )?,
                }
            };
            command.set_parent(parent);
            command.validate(pending)?;
            let bytes = serde_json::to_vec(&command)?;
            let bound = parent
                .bind_assignment(&super::key(feed), pending_revision)
                .await?;
            let revision = if let Some((_, revision)) = saved.filter(|(saved, _)| *saved == bytes) {
                revision
            } else {
                bound
                    .assign(&command_key, bytes, &child.capture)
                    .await?
                    .epoch
            };
            let Some((_, address)) = captures
                .iter()
                .find(|(capture, _)| capture == &child.capture)
            else {
                return Ok(false);
            };
            let response = crate::messaging::command(
                client
                    .post(parent.tls.uri(address, PATH))
                    .json(&command.envelope(revision)),
                &bound,
                &child.capture,
                "dispatcher/merge",
            )
            .await?;
            ensure!(
                response.status().is_success(),
                "merge replacement admission failed"
            );
            let value: Value = response.json()?;
            ensure!(
                value["revision"] == revision
                    && value["role"] == role
                    && value["instance"].as_u64().is_some_and(|v| v > 0)
                    && value["state"] == "preparing",
                "invalid merge replacement acknowledgement"
            );
        }
    }
    parent.check().await?;
    Ok(true)
}
impl Service {
    async fn prepare_merge(&self, envelope: Envelope) -> Result<Value> {
        ensure!(
            envelope.feed.len() <= 400
                && envelope
                    .role
                    .starts_with(&format!("{}/span/", slot(&envelope.feed)))
                && !envelope.operation.is_empty()
                && envelope.operation.len() <= 64,
            "invalid merge envelope"
        );
        let command_key = key(&envelope.role, &envelope.operation);
        let (bytes, revision) = self
            .registration
            .assignment(&command_key)
            .await?
            .context("merge command absent")?;
        ensure!(revision == envelope.revision, "merge command changed");
        let command: Command = serde_json::from_slice(&bytes)?;
        ensure!(
            command.feed == envelope.feed
                && command.role() == envelope.role
                && command.operation == envelope.operation,
            "foreign merge command"
        );
        let ticket = command.ticket(revision)?;
        ticket.validate(self.source, &envelope.feed, &self.registration.capture_id)?;
        let parent = self
            .registration
            .assigned(
                &command_key,
                revision,
                &command.coordinator,
                command.coordinator_epoch,
            )
            .await?
            .bind_assignment(&command.feed, command.parent)
            .await?;
        let (authority, waiting) = command
            .proof(&parent)
            .await?
            .context("merge command no longer owns its geometry")?;
        authority.check().await?;
        self.refresh_drain().await?;
        let epochs = self.maintainer_epochs.lock().unwrap();
        epochs.check(&ticket.feed, ticket.parent)?;
        let mut registry = self.span_actors.lock().unwrap();
        registry.actors.retain(|_, actor| !actor.task.is_finished());
        ensure!(
            !registry.journal.removing_role(&ticket.role)
                && !registry.retired.contains_key(&ticket.role),
            "merge replacement is closing"
        );
        if let Some(actor) = registry.actors.get(&ticket.role) {
            ensure!(
                actor.status.lock().unwrap()["merge"]["operation"] == command.operation,
                "merge identity conflicts with an existing working dispatcher"
            );
        }
        ensure!(
            waiting || registry.actors.contains_key(&ticket.role),
            "completed merge cannot recreate an absent replacement"
        );
        let drain = match registry.actors.get(&ticket.role) {
            Some(actor) => actor.update.borrow().drain.clone(),
            None => Some(Arc::new(self.drain.enter(self.source)?)),
        };
        let (ticket, _) = registry.journal.begin(ticket)?;
        let routing_revision = registry
            .routing
            .get(&ticket.feed)
            .map_or(0, |fence| fence.revision);
        let mut factory = Factory {
            permit: Arc::new(()),
            drain,
            request: ticket.clone(),
            authority,
            routing_revision,
            pending: None,
            keyspace: registry
                .actors
                .get(&ticket.role)
                .and_then(|actor| actor.update.borrow().keyspace.clone()),
        };
        let observed = if let Some(actor) = registry.actors.get_mut(&ticket.role) {
            factory.drain = actor.update.borrow().drain.clone();
            ensure!(actor.revision <= revision, "stale merge command");
            actor.revision = revision;
            actor.update.send_replace(factory);
            actor.status.clone()
        } else {
            operators::install(
                &mut registry,
                factory,
                self.stopped.clone(),
                self.failed.clone(),
            )
        };
        let instance = registry.actors[&ticket.role].instance;
        let mut status = observed.lock().unwrap();
        status["revision"] = json!(revision);
        status["control_parent"] = json!(command.parent);
        status["layout_revision"] = json!(command.route.layout_revision);
        status["catalog_revision"] = json!(command.route.catalog_revision);
        status["state"] = json!("preparing");
        status["merge"] = json!({"operation":command.operation,"command":command_key,"origin_parent":command.origin_parent,"parents":command.parents});
        Ok(json!({"role":ticket.role,"revision":revision,"instance":instance,"state":"preparing"}))
    }
    pub(crate) async fn adopt_merges(&self, feed: &str, parent: &Authority) -> Result<()> {
        let actors = self
            .span_actors
            .lock()
            .unwrap()
            .actors
            .values()
            .map(|a| a.status.lock().unwrap().clone())
            .filter(|a| {
                a["feed"] == feed
                    && a.get("merge").is_some()
                    && !matches!(a["state"].as_str(), Some("closing" | "stopped"))
            })
            .collect::<Vec<_>>();
        for actor in actors {
            let command_key = actor["merge"]["command"]
                .as_str()
                .context("merge actor has no command")?;
            let Some((bytes, revision)) = parent.assignment(command_key).await? else {
                continue;
            };
            let mut command: Command = serde_json::from_slice(&bytes)?;
            command.set_parent(parent);
            command.route.layout_revision = Plan::load(parent, feed).await?.1;
            command.route.catalog_revision = parent
                .assignment(&crate::span_sink::catalog_key(feed))
                .await?
                .context("merge catalog absent")?
                .1;
            let Some((bound, _)) = command.proof(parent).await? else {
                continue;
            };
            let next = serde_json::to_vec(&command)?;
            let revision = if next == bytes {
                revision
            } else {
                bound
                    .assign(command_key, next, &self.registration.capture_id)
                    .await?
                    .epoch
            };
            self.prepare_merge(command.envelope(revision)).await?;
        }
        Ok(())
    }
}
pub(crate) async fn receive(
    State(service): State<Service>,
    Json(envelope): Json<Envelope>,
) -> Response {
    let mut stopped = service.stopped.clone();
    let mut failed = service.failed.clone();
    let result = tokio::select! {biased;
        _=crate::presence::fenced(&mut stopped)=>Err(crate::worker::Stopped.into()),
        _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture fenced")),
        result=service.prepare_merge(envelope)=>result,
    };
    match result {
        Ok(value) => Json(value).into_response(),
        Err(error) => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}"),"fatal":false})),
        )
            .into_response(),
    }
}

// Count only an actual preparing object, validated against its canonical
// command and the current intent. Accepted requests alone are not actors.
pub(crate) async fn scheduled(
    authority: &Authority,
    feed: &str,
    parent: u64,
    actor: &Value,
) -> Result<bool> {
    if actor["state"] != "preparing" || actor["control_parent"].as_u64() != Some(parent) {
        return Ok(false);
    }
    let Some(command_key) = actor["merge"]["command"].as_str() else {
        return Ok(false);
    };
    let Some((bytes, revision)) = authority.assignment(command_key).await? else {
        return Ok(false);
    };
    let command: Command = serde_json::from_slice(&bytes)?;
    if command.feed != feed
        || command.parent != parent
        || command.role() != actor["role"]
        || command.route.capture != actor["capture"]
        || command.route.span != serde_json::from_value(actor["span"].clone())?
        || actor["revision"].as_u64() != Some(revision)
        || !actor["instance"]
            .as_u64()
            .is_some_and(|v| v > 0 && v <= revision)
        || key(&command.role(), &command.operation) != command_key
    {
        return Ok(false);
    }
    let Some((bound, _)) = command.proof(authority).await? else {
        return Ok(false);
    };
    bound
        .assignments_unchanged(&[(command_key.to_owned(), revision)])
        .await
}

#[derive(Clone, Serialize)]
struct Owned {
    command: Command,
    revision: u64,
    instance: u64,
}
#[derive(Default)]
pub(crate) struct Graph {
    active: BTreeMap<String, Owned>,
    initialized: bool,
}
impl Graph {
    // The actual maintainer owns the graph until its child accepts a delivery
    // assignment, including the interval after layout commit and before start.
    pub(crate) async fn advance(
        &mut self,
        config: &Config,
        feed: &str,
        report: &Arc<Mutex<Value>>,
    ) -> Result<()> {
        let Some(parent) = config.authority.as_ref() else {
            return Ok(());
        };
        if !config.span_sinks {
            if config.mq.is_some() {
                // The same durable journal and routing drain fence the ordered
                // MQ slot; its Sources reopen from that slot's checkpoint.
                Box::pin(super::super::routing::finish_move(
                    config,
                    feed,
                    feed.split(':').next().context("invalid MQ feed")?.parse()?,
                ))
                .await?;
            }
            return Ok(());
        }
        Box::pin(ddl::cancel(config, feed)).await?;
        let (pending, _) = load(parent, feed).await?;
        let (retained, _) = recovery::load(parent, feed).await?;
        let observed_merge = pending
            .transitions
            .values()
            .any(|transition| transition.kind == "merge");
        let recovering = !self.initialized
            && report.lock().unwrap()["bootstrap"]["responses"]
                .as_object()
                .is_some_and(|responses| {
                    responses.values().any(|peer| {
                        peer["operators"].as_array().is_some_and(|operators| {
                            operators
                                .iter()
                                .any(|operator| operator["action"] == "merge")
                        })
                    })
                });
        if pending.transitions.is_empty()
            && self.active.is_empty()
            && !recovering
            && retained.is_empty()
        {
            self.initialized = true;
            return Ok(());
        }
        Box::pin(super::super::routing::finish_move(
            config,
            feed,
            feed.split(':')
                .next()
                .context("invalid merge feed")?
                .parse()?,
        ))
        .await?;
        let (pending, pending_revision) = load(parent, feed).await?;
        if !observed_merge
            && pending
                .transitions
                .values()
                .all(|transition| transition.kind != "merge")
            && self.active.is_empty()
            && !recovering
            && retained.is_empty()
        {
            self.initialized = true;
            return Ok(());
        }
        let (_, layout_revision) = Plan::load(parent, feed).await?;
        let snapshot = parent
            .bind_assignments(&[
                (super::key(feed), pending_revision),
                (crate::source::layout::key(feed), layout_revision),
            ])
            .await?;
        let inventory = inventories(&snapshot).await?;
        let mut current = BTreeMap::new();
        recovery::finish(&snapshot, feed, &inventory).await?;
        for (capture, state) in inventory {
            for actor in state["spans"]
                .as_array()
                .context("invalid merge graph inventory")?
                .iter()
                .filter(|actor| {
                    actor["feed"] == feed
                        && actor["state"] == "preparing"
                        && actor.get("merge").is_some()
                })
            {
                let role = actor["role"]
                    .as_str()
                    .context("merge graph actor has no role")?;
                let command_key = actor["merge"]["command"]
                    .as_str()
                    .context("merge graph actor has no command")?;
                let Some((bytes, revision)) = snapshot.assignment(command_key).await? else {
                    continue;
                };
                let command: Command = serde_json::from_slice(&bytes)?;
                if actor["revision"] != revision {
                    continue;
                }
                ensure!(
                    command.parent == parent.epoch
                        && command.feed == feed
                        && command.role() == role
                        && command.route.capture == capture
                        && key(role, &command.operation) == command_key,
                    "foreign merge graph actor"
                );
                let Some((bound, _)) = command.proof(&snapshot).await? else {
                    continue;
                };
                bound
                    .bind_assignment(command_key, revision)
                    .await?
                    .check()
                    .await?;
                let instance = actor["instance"]
                    .as_u64()
                    .filter(|v| *v > 0 && *v <= revision)
                    .context("merge graph has no physical replacement")?;
                current.insert(
                    role.to_owned(),
                    Owned {
                        command,
                        revision,
                        instance,
                    },
                );
            }
        }
        snapshot.check().await?;
        for (role, owned) in &current {
            if !self.active.contains_key(role) && owned.command.origin_parent < parent.epoch {
                log::info!("restore merge operator feed={feed} mergedDispatcher={} instance={} parent={} parents={}",owned.command.route.replica,owned.instance,parent.epoch,serde_json::to_string(&owned.command.parents)?);
            }
        }
        self.active = current;
        self.initialized = true;
        report.lock().unwrap()["merge_operators"] = serde_json::to_value(&self.active)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn committed_merge_keeps_its_exact_child_and_parent_geometry_until_activation() {
        let transition = transition();
        let (child, parents) = children(&transition).unwrap().pop().unwrap();
        let command = Command {
            feed: "7:managed:controller:feed".into(),
            source: 7,
            operation: transition.id.clone(),
            origin_parent: 10,
            parent: 40,
            coordinator: "coordinator".into(),
            coordinator_epoch: 5,
            route: crate::span_sink::Route {
                table: 42,
                replica: child.id,
                span: child.span,
                capture: child.capture,
                layout_revision: 50,
                catalog_revision: 9,
                hint_revision: None,
            },
            parents: parents
                .into_iter()
                .map(|replica| Parent {
                    replica,
                    instance: 20,
                    checkpoint: 50,
                })
                .collect(),
        };
        let mut plan = Plan {
            tables: BTreeMap::from([(42, transition.after.unwrap())]),
            merges: transition.merges,
        };
        assert!(command.member(&plan));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = "foreign".into();
        assert!(!command.member(&plan));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = command.route.capture.clone();
        plan.merges.get_mut(&command.route.id()).unwrap().reverse();
        assert!(!command.member(&plan));
    }
    pub(super) fn transition() -> Transition {
        let replica = |id: &str, capture: &str, start, end| Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        };
        let left = replica("left", "a", 1, 2);
        let right = replica("right", "b", 2, 3);
        let child = replica("merged", "a", 1, 3);
        Transition {
            id: "operation".into(),
            table: 42,
            kind: "merge".into(),
            source_only: false,
            delivery: None,
            before: Some(Layout {
                physical: vec![42],
                spans: vec![left.clone(), right.clone()],
            }),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![child.clone()],
            }),
            old: vec![left.clone(), right.clone()],
            merges: BTreeMap::from([(
                crate::span_sink::identity(42, &child.id, &child.span),
                vec![left, right],
            )]),
            abort: None,
        }
    }
    #[test]
    fn mq_merge_recovers_source_geometry_without_sql_parent_or_child_actors() {
        let mut source = transition();
        // Previous SQL journals remain SQL operations when the new flag is
        // absent. Losing this distinction on recovery would wait forever for
        // MQ SQL parent actors that never existed.
        let mut legacy = serde_json::to_value(&source).unwrap();
        legacy.as_object_mut().unwrap().remove("source_only");
        let legacy: Transition = serde_json::from_value(legacy).unwrap();
        assert!(!legacy.source_only);
        assert_eq!(children(&legacy).unwrap().len(), 1);
        assert_eq!(legacy.retiring("feed").len(), 2);

        source.source_only = true;
        source.merges.clear();
        let saved = serde_json::to_vec(&source).unwrap();
        let recovered: Transition = serde_json::from_slice(&saved).unwrap();
        assert_eq!(recovered, source);
        assert_eq!(recovered.old.len(), 2);
        assert_eq!(recovered.after.as_ref().unwrap().spans.len(), 1);
        assert!(children(&recovered).unwrap().is_empty());
        assert!(recovered.retiring("feed").is_empty());
        // The same geometry still needs its real parent proofs under SQL.
        source.source_only = false;
        assert!(children(&source).is_err());
    }

    #[test]
    fn merge_requires_actual_parent_births_and_uses_their_minimum_checkpoint() {
        let transition = transition();
        let (child, parents) = children(&transition).unwrap().pop().unwrap();
        let feed = "7:managed:controller:feed";
        let inventory=parents.iter().enumerate().map(|(i,p)|(p.capture.clone(),json!({"capture_id":p.capture,"spans":[{"feed":feed,"role":format!("{}/span/{}",slot(feed),crate::span_sink::identity(42,&p.id,&p.span)),"table":42,"capture":p.capture,"span":p.span,"instance":20+i,"checkpoint":70-i*20,"state":"idle"}]}))).collect::<BTreeMap<_,_>>();
        let actual = super::parents(feed, 42, &parents, &inventory).unwrap();
        let command = Command {
            feed: feed.into(),
            source: 7,
            operation: transition.id.clone(),
            origin_parent: 10,
            parent: 10,
            coordinator: "coordinator".into(),
            coordinator_epoch: 5,
            route: crate::span_sink::Route {
                table: 42,
                replica: child.id,
                span: child.span,
                capture: child.capture,
                layout_revision: 8,
                catalog_revision: 9,
                hint_revision: None,
            },
            parents: actual,
        };
        let pending = Pending {
            parent: 10,
            transitions: BTreeMap::from([(42, transition)]),
        };
        command.validate(&pending).unwrap();
        let ticket = command.ticket(30).unwrap();
        ticket.validate(7, feed, "a").unwrap();
        assert_eq!(ticket.action, Action::Merge);
        assert_eq!(ticket.checkpoint, 50);
        assert_eq!(ticket.start.ts, 50);
        let mut invalid = inventory.clone();
        invalid.get_mut("b").unwrap()["spans"][0]["schema"] = json!({"discovered_ts":100});
        assert!(super::parents(feed, 42, &parents, &invalid)
            .unwrap_err()
            .is::<ParentsNotReady>());
        invalid.get_mut("b").unwrap()["spans"][0]
            .as_object_mut()
            .unwrap()
            .remove("schema");
        invalid.get_mut("b").unwrap()["spans"][0]["checkpoint"] = json!(0);
        assert!(!super::parents(feed, 42, &parents, &invalid)
            .unwrap_err()
            .is::<ParentsNotReady>());
        let mut absent = inventory;
        absent.get_mut("b").unwrap()["spans"] = json!([]);
        assert!(super::parents(feed, 42, &parents, &absent)
            .unwrap_err()
            .is::<ParentsNotReady>());
    }
    #[test]
    fn recovered_merge_rejects_changed_operation_or_parent_geometry() {
        let mut original = transition();
        assert_eq!(children(&original).unwrap().len(), 1);
        let id = original.merges.keys().next().unwrap().clone();
        original.merges.get_mut(&id).unwrap()[1].span.start = vec![0];
        assert!(children(&original).is_err());
        let original = transition();
        let (child, parents) = children(&original).unwrap().pop().unwrap();
        let command = Command {
            feed: "7:managed:controller:feed".into(),
            source: 7,
            operation: "obsolete".into(),
            origin_parent: 10,
            parent: 40,
            coordinator: "coordinator".into(),
            coordinator_epoch: 5,
            route: crate::span_sink::Route {
                table: 42,
                replica: child.id,
                span: child.span,
                capture: child.capture,
                layout_revision: 8,
                catalog_revision: 9,
                hint_revision: None,
            },
            parents: parents
                .into_iter()
                .map(|replica| Parent {
                    replica,
                    instance: 20,
                    checkpoint: 50,
                })
                .collect(),
        };
        assert!(command
            .validate(&Pending {
                parent: 40,
                transitions: BTreeMap::from([(42, original)])
            })
            .is_err());
    }
}
