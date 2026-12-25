//! Explicit removal of one physical dispatcher instance. Closing stops new
//! deliveries, drains its actual lane, and survives a maintainer handoff.
use super::*;
use operators::{Action, Request};

mod client;
pub(crate) use client::{reconcile, retire_selected};
pub(super) const PATH: &str = "/api/rust/dispatchers/remove";
const NOT_READY: &str =
    "ticdc-rs/dispatcher/NotReadyToCloseDispatcher";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Envelope {
    feed: String,
    role: String,
    target_revision: u64,
    revision: u64,
}
fn key(role: &str, capture: &str, instance: u64) -> String {
    format!("{role}/remove/{capture}/{instance}")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    feed: String,
    source: u64,
    capture: String,
    parent: u64,
    target_revision: u64,
    coordinator: String,
    coordinator_epoch: u64,
    route: crate::span_sink::Route,
    checkpoint: u64,
    start: crate::ddl_ts::Start,
}
impl Command {
    fn role(&self) -> String {
        format!("{}/span/{}", slot(&self.feed), self.route.id())
    }
    fn ticket(&self, revision: u64) -> Request {
        Request {
            action: Action::Remove,
            feed: self.feed.clone(),
            role: self.role(),
            source: self.source,
            capture: self.capture.clone(),
            parent: self.parent,
            revision,
            target_revision: Some(self.target_revision),
            route: self.route.clone(),
            checkpoint: self.checkpoint,
            start: self.start,
            staged: None,
        }
    }
    fn envelope(&self, revision: u64) -> Envelope {
        Envelope {
            feed: self.feed.clone(),
            role: self.role(),
            target_revision: self.target_revision,
            revision,
        }
    }
    fn set_parent(&mut self, authority: &Authority) {
        self.parent = authority.epoch;
        self.coordinator = authority.capture_id.clone();
        self.coordinator_epoch = authority.coordinator_epoch;
    }
}
#[derive(Clone)]
struct Permit {
    ticket: Request,
    authority: Authority,
}
pub(super) struct Removal {
    update: watch::Sender<Permit>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Removal {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// A removal addresses one physical birth, not every delivery revision below
// its command epoch. A late command for a missing birth must not fence a
// replacement that already owns a newer delivery assignment.
fn retirement_revision(ticket: &Request, actor: Option<(u64, u64)>) -> Option<u64> {
    match actor {
        Some((instance, revision)) if Some(instance) == ticket.target_revision => Some(revision),
        None => ticket.target_revision,
        _ => None,
    }
}
fn record_retirement(registry: &mut SpanRegistry, ticket: &Request, revision: Option<u64>) {
    if let Some(revision) = revision {
        registry
            .retired
            .entry(ticket.role.clone())
            .and_modify(|old| *old = (*old).max(revision))
            .or_insert(revision);
    }
}

async fn close(
    registry: Weak<Mutex<SpanRegistry>>,
    epochs: Arc<Mutex<MaintainerEpochs>>,
    mut assignments: watch::Receiver<Permit>,
    lane: Arc<tokio::sync::Mutex<()>>,
    mut stopped: watch::Receiver<bool>,
    mut failed: watch::Receiver<bool>,
) {
    let _lane = tokio::select! {biased;
        _=crate::presence::fenced(&mut stopped)=>return,
        _=crate::presence::fenced(&mut failed)=>return,
        guard=lane.lock_owned()=>guard,
    };
    loop {
        let blocked = tokio::select! {biased;
            _=crate::presence::fenced(&mut stopped)=>return,
            _=crate::presence::fenced(&mut failed)=>return,
            result=crate::failpoints::active(NOT_READY)=>result,
        };
        let permit = assignments.borrow_and_update().clone();
        if !blocked && permit.authority.check().await.is_ok() {
            let epochs = epochs.lock().unwrap();
            if epochs
                .check(&permit.ticket.feed, permit.ticket.parent)
                .is_ok()
            {
                let Some(registry) = registry.upgrade() else {
                    return;
                };
                let mut registry = registry.lock().unwrap();
                if registry.journal.current(&permit.ticket) {
                    let retired = retirement_revision(
                        &permit.ticket,
                        registry
                            .actors
                            .get(&permit.ticket.role)
                            .map(|actor| (actor.instance, actor.revision)),
                    );
                    let target = permit.ticket.target_revision.unwrap();
                    if let Some(actor) = registry
                        .actors
                        .get(&permit.ticket.role)
                        .filter(|actor| actor.instance == target)
                    {
                        let mut status = actor.status.lock().unwrap();
                        status["state"] = json!("stopped");
                        log::info!("dispatcher component has stopped and is ready for cleanup feed={} dispatcher={} tableID: {} checkpointTs={}",permit.ticket.feed,permit.ticket.route.replica,permit.ticket.route.span.table_id,status["checkpoint"]);
                        drop(status);
                        registry.actors.remove(&permit.ticket.role);
                    }
                    record_retirement(&mut registry, &permit.ticket, retired);
                    assert!(registry.journal.finish(&permit.ticket));
                    return;
                }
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

impl Service {
    async fn remove_span(&self, envelope: Envelope) -> Result<Value> {
        ensure!(
            envelope.feed.len() <= 400
                && envelope
                    .role
                    .starts_with(&format!("{}/span/", slot(&envelope.feed)))
                && envelope.target_revision > 0,
            "invalid dispatcher removal envelope"
        );
        let command_key = key(
            &envelope.role,
            &self.registration.capture_id,
            envelope.target_revision,
        );
        let (bytes, revision) = self
            .registration
            .assignment(&command_key)
            .await?
            .context("dispatcher remove assignment absent")?;
        ensure!(
            revision == envelope.revision,
            "dispatcher remove assignment changed"
        );
        let command: Command = serde_json::from_slice(&bytes)?;
        ensure!(
            command.envelope(revision).feed == envelope.feed
                && command.role() == envelope.role
                && command.target_revision == envelope.target_revision,
            "foreign dispatcher remove command"
        );
        let ticket = command.ticket(revision);
        ticket.validate(self.source, &envelope.feed, &self.registration.capture_id)?;
        let authority = self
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
        authority.check().await?;
        let lane = self.lane(&ticket.role);
        let epochs = self.maintainer_epochs.lock().unwrap();
        epochs.check(&ticket.feed, ticket.parent)?;
        let mut registry = self.span_actors.lock().unwrap();
        registry
            .removals
            .retain(|_, removal| !removal.task.is_finished());
        let exists = registry
            .actors
            .get(&ticket.role)
            .is_some_and(|actor| actor.instance == command.target_revision);
        if !exists {
            // Cancelling an accepted, uncreated instance is explicit too. It
            // creates no Remove journal entry, matching native nonexistent removal.
            if let Some(pending) =
                registry
                    .journal
                    .snapshot(&ticket.feed)
                    .into_iter()
                    .find(|pending| {
                        pending.role == ticket.role
                            && pending.action == Action::Create
                            && pending.revision == command.target_revision
                    })
            {
                registry.creations.remove(&ticket.role);
                assert!(registry.journal.finish(&pending));
            }
            let retired = retirement_revision(
                &ticket,
                registry
                    .actors
                    .get(&ticket.role)
                    .map(|actor| (actor.instance, actor.revision)),
            );
            record_retirement(&mut registry, &ticket, retired);
            return Ok(
                json!({"revision":revision,"target_revision":command.target_revision,"state":"stopped"}),
            );
        }
        let (ticket, fresh) = registry.journal.begin(ticket)?;
        registry.actors[&ticket.role].status.lock().unwrap()["state"] = json!("closing");
        if fresh {
            log::info!("store current working remove operator feed={} dispatcher={} tableID: {} parent={} revision={} instance={}",ticket.feed,ticket.route.replica,ticket.route.span.table_id,ticket.parent,ticket.revision,command.target_revision);
        }
        let role = ticket.role.clone();
        let permit = Permit { ticket, authority };
        if let Some(removal) = registry.removals.get(&role) {
            removal.update.send_replace(permit);
        } else {
            let (update, receiver) = watch::channel(permit);
            let task = tokio::spawn(close(
                Arc::downgrade(&self.span_actors),
                self.maintainer_epochs.clone(),
                receiver,
                lane,
                self.stopped.clone(),
                self.failed.clone(),
            ));
            registry.removals.insert(role, Removal { update, task });
        }
        Ok(json!({"revision":revision,"target_revision":command.target_revision,"state":"closing"}))
    }
    pub(crate) async fn adopt_removals(&self, feed: &str, parent: &Authority) -> Result<()> {
        let requests = self
            .span_actors
            .lock()
            .unwrap()
            .journal
            .snapshot(feed)
            .into_iter()
            .filter(|ticket| ticket.action == Action::Remove && ticket.parent < parent.epoch)
            .collect::<Vec<_>>();
        for ticket in requests {
            let target = ticket
                .target_revision
                .context("removal has no physical instance")?;
            let command_key = key(&ticket.role, &ticket.capture, target);
            let (bytes, revision) = parent
                .assignment(&command_key)
                .await?
                .context("retained remove command absent")?;
            let mut command: Command = serde_json::from_slice(&bytes)?;
            ensure!(
                command.ticket(revision).route == ticket.route
                    && command.feed == ticket.feed
                    && command.target_revision == target
                    && command.capture == ticket.capture,
                "retained remove command identity changed"
            );
            ensure!(
                command.parent <= parent.epoch,
                "future retained remove command"
            );
            let revision = if command.parent < parent.epoch {
                command.set_parent(parent);
                parent
                    .assign(
                        &command_key,
                        serde_json::to_vec(&command)?,
                        &command.capture,
                    )
                    .await?
                    .epoch
            } else {
                revision
            };
            self.remove_span(command.envelope(revision)).await?;
        }
        Ok(())
    }
}

pub(super) async fn receive(
    State(service): State<Service>,
    Json(envelope): Json<Envelope>,
) -> Response {
    let mut stopped = service.stopped.clone();
    let mut failed = service.failed.clone();
    let result = tokio::select! {biased;
        _=crate::presence::fenced(&mut stopped)=>Err(crate::worker::Stopped.into()),
        _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture lost registration")),
        result=service.remove_span(envelope)=>result,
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn late_remove_cannot_fence_a_replacement_delivery_epoch() {
        let command = Command {
            feed: "7:managed:controller:feed".into(),
            source: 7,
            capture: "capture".into(),
            parent: 500,
            target_revision: 20,
            coordinator: "coordinator".into(),
            coordinator_epoch: 10,
            route: crate::span_sink::Route {
                table: 10,
                replica: "range".into(),
                span: crate::source::Span {
                    table_id: 10,
                    start: vec![1],
                    end: vec![2],
                },
                capture: "capture".into(),
                layout_revision: 30,
                catalog_revision: 40,
                hint_revision: None,
            },
            checkpoint: 100,
            start: crate::ddl_ts::Start {
                ts: 100,
                skip_dml: false,
                skip_syncpoint: false,
            },
        };
        let ticket = command.ticket(900);
        ticket.validate(7, &command.feed, "capture").unwrap();
        let mut registry = SpanRegistry::default();
        record_retirement(
            &mut registry,
            &ticket,
            retirement_revision(&ticket, Some((20, 700))),
        );
        assert_eq!(registry.retired[&ticket.role], 700);
        // Birth 800 is a later dispatcher, even though the delayed remove's
        // command revision is 900. Replaying it cannot retire that birth.
        record_retirement(
            &mut registry,
            &ticket,
            retirement_revision(&ticket, Some((800, 850))),
        );
        assert!(registry.retired[&ticket.role] < 800);
        record_retirement(&mut registry, &ticket, retirement_revision(&ticket, None));
        assert_eq!(registry.retired[&ticket.role], 700);
    }
}
