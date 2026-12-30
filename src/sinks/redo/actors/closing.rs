//! A retained close owns the same serial queue through parent changes.
//! Provisional merge children own real queues, but no delivery permission.
use super::super::topology::{Action, Command, Envelope};
use super::*;

const NOT_READY: &str = "ticdc-rs/dispatcher/NotReadyToCloseDispatcher";
#[derive(Clone)]
pub(super) struct Permit {
    command: Command,
    revision: u64,
    key: String,
    authority: Authority,
}
pub(super) struct Closing {
    permit: watch::Sender<Permit>,
    pub done: Arc<AtomicBool>,
    instance: u64,
    task: tokio::task::JoinHandle<()>,
}
impl Closing {
    pub(super) fn independent(&self) -> bool {
        self.permit.borrow().command.retirement.is_some()
    }
    pub fn work(&self) -> Work {
        self.permit.borrow().command.work.clone()
    }
}
impl Drop for Closing {
    fn drop(&mut self) {
        self.task.abort();
    }
}
pub(super) struct Preparing {
    permit: Permit,
    pub physical: Arc<Physical>,
}
impl Preparing {
    pub fn work(&self) -> &Work {
        &self.permit.command.work
    }
}

impl Registry {
    async fn closing_archive(&self, role: &str) -> Result<Option<Meta>> {
        let retirement = {
            let actors = self.actors.lock().unwrap();
            let Some(closing) = actors.closing.get(role) else {
                return Ok(None);
            };
            if closing.done.load(Ordering::Acquire) {
                return Ok(None);
            }
            let permit = closing.permit.borrow();
            permit.command.retirement.as_ref().map(|proof| {
                (
                    proof.admission.uri.clone(),
                    permit.command.work.owner.clone(),
                )
            })
        };
        let Some((uri, owner)) = retirement else {
            return Ok(None);
        };
        let location = crate::redo::Location::parse(&uri)?;
        crate::redo::managed::meta(&location, &owner).await
    }

    pub(super) async fn topology(&self, envelope: Envelope) -> Result<Value> {
        ensure!(
            !*self.stopped.borrow() && !*self.failed.borrow(),
            "redo capture is stopping"
        );
        let (bytes, revision) = self
            .authority
            .assignment(&envelope.key)
            .await?
            .context("redo control absent")?;
        ensure!(
            revision == envelope.revision,
            "redo control revision changed"
        );
        let command: Command = serde_json::from_slice(&bytes)?;
        ensure!(
            command.key()? == envelope.key
                && command.work.source == self.source
                && command.work.capture == self.authority.capture_id,
            "foreign redo control"
        );
        let authority = self
            .authority
            .assigned(
                &envelope.key,
                revision,
                &command.work.coordinator,
                command.work.coordinator_epoch,
            )
            .await?;
        let authority = command.proof(&authority).await?;
        authority.check().await?;
        self.refresh_drain().await?;
        let retired = if command.action == Action::Close {
            super::super::retirement::closing::retired(&authority, &command.work).await?
        } else {
            None
        };
        let role = command.work.role()?;
        let published = if command.action == Action::Close && command.retirement.is_none() {
            self.closing_archive(&role).await?
        } else {
            None
        };
        let permit = Permit {
            command,
            revision,
            key: envelope.key,
            authority,
        };
        let mut actors = self.actors.lock().unwrap();
        let (instance, state) = match permit.command.action {
            Action::Merge => {
                ensure!(
                    !actors.items.contains_key(&role)
                        && !actors.creating.contains_key(&role)
                        && !actors.closing.contains_key(&role),
                    "redo merge identity is already active"
                );
                if let Some(previous) = actors.preparing.get_mut(&role) {
                    ensure!(
                        previous.work().same_writer(&permit.command.work)
                            && previous.permit.command.operation == permit.command.operation
                            && previous.permit.revision <= revision,
                        "conflicting redo merge preparation"
                    );
                    if previous.permit.command.work.parent_epoch < permit.command.work.parent_epoch
                    {
                        log::info!("restore merge operator feed={} kind=redo-writer operation={} dispatcher={} instance={} oldParent={} parent={}",permit.command.work.parent,permit.command.operation,permit.command.work.shape.replica,previous.physical.instance,previous.permit.command.work.parent_epoch,permit.command.work.parent_epoch);
                    }
                    previous.permit = permit.clone();
                } else {
                    actors.preparing.insert(
                        role.clone(),
                        Preparing {
                            permit: permit.clone(),
                            physical: Arc::new(Physical::new(
                                revision,
                                Arc::new(self.drain.enter(self.source)?),
                            )),
                        },
                    );
                }
                (actors.preparing[&role].physical.instance, "preparing")
            }
            Action::Close => {
                let replaced = if let (Some(previous), Some(actor)) =
                    (actors.closing.get(&role), actors.items.get(&role))
                {
                    if previous.instance != actor.physical.instance {
                        ensure!(
                            actor.work.same_writer(&permit.command.work)
                                && permit.command.instance == actor.physical.instance
                                && actor.physical.instance > previous.instance,
                            "redo close incarnation is not current"
                        );
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };
                if replaced {
                    actors.closing.remove(&role);
                }
                if let Some(previous) = actors.closing.get(&role) {
                    {
                        let old = previous.permit.borrow();
                        let done = previous.done.load(Ordering::Acquire);
                        let command = &permit.command;
                        ensure!(
                            old.revision <= revision
                                && old.command.work.same_writer(&command.work)
                                && (old.command.operation == command.operation
                                    || command.reuses_closed_writer(
                                        &old.command,
                                        done,
                                        previous.instance,
                                    )
                                    || command.follows_retirement(
                                        &old.command,
                                        done,
                                        previous.instance,
                                        published.as_ref(),
                                    )),
                            "conflicting redo close"
                        );
                    }
                    previous.permit.send_replace(permit.clone());
                } else {
                    let physical = actors
                        .items
                        .get(&role)
                        .map(|actor| {
                            ensure!(
                                actor.work.same_writer(&permit.command.work)
                                    && (permit.command.instance == 0
                                        || actor.physical.instance == permit.command.instance),
                                "redo close targets another physical instance"
                            );
                            Ok::<_, anyhow::Error>(actor.physical.clone())
                        })
                        .transpose()?;
                    if let Some(proof) = &permit.command.retirement {
                        let known = retired.as_ref().is_some_and(|closed| {
                            closed.target.same_physical(&proof.admission.target)
                        });
                        ensure!(
                            known
                                || physical.is_some()
                                    && actors.retiring.get(&role).is_some_and(|retiring| retiring
                                        .admits(&proof.admission.target, proof.admission_revision)),
                            "independent Close has no accepted physical Remove"
                        );
                    }
                    let cancelled = actors.creating.remove(&role);
                    let instance = physical.as_ref().map_or_else(
                        || {
                            cancelled.as_ref().map_or_else(
                                || {
                                    retired
                                        .as_ref()
                                        .filter(|closed| {
                                            closed.target.work.same_writer(&permit.command.work)
                                        })
                                        .map_or(permit.command.instance, |closed| {
                                            closed.target.instance
                                        })
                                },
                                |creation| creation.instance,
                            )
                        },
                        |physical| physical.instance,
                    );
                    if let Some(physical) = &physical {
                        physical.closing.store(true, Ordering::Release);
                    }
                    let done = Arc::new(AtomicBool::new(physical.is_none()));
                    let (update, assignments) = watch::channel(permit.clone());
                    let registry = self.clone();
                    let completed = done.clone();
                    let name = role.clone();
                    let task = tokio::spawn(async move {
                        if let Some(physical) = physical {
                            registry.drain(name, physical, assignments, completed).await;
                        }
                    });
                    actors.closing.insert(
                        role.clone(),
                        Closing {
                            permit: update,
                            done,
                            instance,
                            task,
                        },
                    );
                }
                let closing = &actors.closing[&role];
                let result = (
                    closing.instance,
                    if closing.done.load(Ordering::Acquire) {
                        "closed"
                    } else {
                        "closing"
                    },
                );
                // Canonical closure now owns this queue. The independently
                // accepted waiting task must not report a second Remove.
                actors.retiring.remove(&role);
                result
            }
        };
        Ok(
            json!({"role":role,"revision":revision,"operation":permit.command.operation,"instance":instance,"state":state}),
        )
    }

    async fn drain(
        &self,
        role: String,
        physical: Arc<Physical>,
        mut assignments: watch::Receiver<Permit>,
        done: Arc<AtomicBool>,
    ) {
        let mut stopped = self.stopped.clone();
        let mut failed = self.failed.clone();
        let _queue = tokio::select! {biased;
            _=crate::presence::fenced(&mut stopped)=>return,
            _=crate::presence::fenced(&mut failed)=>return,
            queue=physical.queue.clone().lock_owned()=>queue,
        };
        loop {
            let blocked = tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>return,
                _=crate::presence::fenced(&mut failed)=>return,
                blocked=crate::failpoints::active(NOT_READY)=>blocked,
            };
            let permit = assignments.borrow_and_update().clone();
            if !blocked && permit.authority.check().await.is_ok() {
                if permit.command.retirement.is_some() {
                    if let Err(error) =
                        crate::redo::retirement::closing::record(&permit.authority, &permit.command)
                            .await
                    {
                        log::debug!("record independent closed queue: {error:#}");
                        tokio::select! {biased;
                            _=crate::presence::fenced(&mut stopped)=>return,
                            _=crate::presence::fenced(&mut failed)=>return,
                            changed=assignments.changed()=>if changed.is_err(){return;},
                            _=tokio::time::sleep(Duration::from_millis(500))=>{},
                        }
                        continue;
                    }
                }
                let mut actors = self.actors.lock().unwrap();
                if actors
                    .closing
                    .get(&role)
                    .is_some_and(|closing| closing.permit.borrow().revision == permit.revision)
                {
                    if actors
                        .items
                        .get(&role)
                        .is_some_and(|actor| Arc::ptr_eq(&actor.physical, &physical))
                    {
                        actors.items.remove(&role);
                    }
                    log::info!("redo writer queue drained feed={} dispatcher={} instance={} operation={} parent={}",permit.command.work.parent,permit.command.work.shape.replica,physical.instance,permit.command.operation,permit.command.work.parent_epoch);
                    done.store(true, Ordering::Release);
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
    pub(super) async fn topology_reports(&self) -> (Vec<Value>, Vec<Value>, Vec<Value>) {
        let (preparing, closing) = {
            let actors = self.actors.lock().unwrap();
            (
                actors
                    .preparing
                    .values()
                    .map(|p| (p.permit.clone(), p.physical.instance))
                    .collect::<Vec<_>>(),
                actors
                    .closing
                    .values()
                    .map(|p| {
                        (
                            p.permit.borrow().clone(),
                            p.instance,
                            p.done.load(Ordering::Acquire),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
        };
        let mut children = Vec::new();
        let mut operators = Vec::new();
        let mut closures = Vec::new();
        for (permit, instance, closed) in preparing
            .into_iter()
            .map(|(p, i)| (p, i, false))
            .chain(closing)
        {
            if permit.authority.check().await.is_err() {
                continue;
            }
            let work = &permit.command.work;
            let mut value = super::lifecycle::report(
                &work.role().expect("validated redo control"),
                work,
                permit.revision,
                instance,
            );
            value["control_key"] = json!(permit.key);
            value["operation"] = json!(permit.command.operation);
            if let Some(proof) = &permit.command.retirement {
                let scope = &proof.receipt.scope;
                value["retirement"] = json!(proof);
                value["coverage_complete"] = json!(true);
                value["coverage_receipt"] = json!(proof.receipt);
                value["drop_ts"] = json!(scope.before);
                value["source_resolved"] = json!(proof.source_resolved);
                value["retained_rows"] = json!(proof.rows);
                value["retained_bytes"] = json!(proof.decoded_bytes);
                value["source_namespace"] =
                    json!(format!("{}/retire/{}", scope.owner, scope.attempt));
                value["gc_service"] = json!(format!("{}/retire/{}/gc", scope.owner, scope.attempt));
                value["coverage"] = json!(proof.coverage_path().ok());
            }
            value["action"] = json!(if permit.command.action == Action::Merge {
                "merge"
            } else {
                "remove"
            });
            value["state"] = json!(if permit.command.action == Action::Merge {
                "preparing"
            } else if closed {
                "closed"
            } else {
                "closing"
            });
            if permit.command.action == Action::Merge {
                children.push(value);
            } else if closed {
                closures.push(value);
            } else {
                operators.push(value);
            }
        }
        (children, operators, closures)
    }
    pub(super) async fn prune_topology(&self) {
        let entries = {
            let actors = self.actors.lock().unwrap();
            actors
                .preparing
                .iter()
                .map(|(r, p)| (r.clone(), true, p.permit.clone()))
                .chain(
                    actors
                        .closing
                        .iter()
                        .map(|(r, p)| (r.clone(), false, p.permit.borrow().clone())),
                )
                .collect::<Vec<_>>()
        };
        for (role, preparing, permit) in entries {
            if permit.authority.check().await.is_ok() {
                continue;
            }
            let active = match self.live_parent(&permit.command.work).await {
                Ok(parent) => parent.is_some(),
                Err(_) => continue,
            };
            if active {
                if !matches!(self.desired(&permit.command.work).await, Ok(false)) {
                    continue;
                }
                match super::super::topology::load(
                    &self.authority,
                    &permit.command.work.namespace(),
                )
                .await
                {
                    Ok((pending, _)) if permit.command.matches(&pending).is_err() => {}
                    _ => continue,
                }
            }
            let mut actors = self.actors.lock().unwrap();
            if preparing {
                if actors
                    .preparing
                    .get(&role)
                    .is_some_and(|p| p.permit.revision == permit.revision)
                {
                    actors.preparing.remove(&role);
                }
            } else if actors
                .closing
                .get(&role)
                .is_some_and(|p| p.permit.borrow().revision == permit.revision)
            {
                actors.closing.remove(&role);
            }
        }
    }
}
pub(super) async fn serve(
    State(registry): State<Registry>,
    Json(envelope): Json<Envelope>,
) -> Result<Json<Value>, (StatusCode, String)> {
    registry
        .topology(envelope)
        .await
        .map(Json)
        .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))
}
