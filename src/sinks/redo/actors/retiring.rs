//! An accepted source DROP owns its actual Writer while coverage is pending.
//! This task does not fence writes or close a queue from observation alone.
use super::*;
use crate::redo::retirement::{protocol::Fact, Command, Envelope};

#[derive(Clone)]
struct Permit {
    command: Command,
    revision: u64,
    authority: Authority,
    fact: Fact,
}
pub(super) struct Retiring {
    permit: watch::Sender<Permit>,
    physical: Arc<Physical>,
    phase: Arc<Mutex<Value>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Retiring {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Retiring {
    pub(super) fn admits(
        &self,
        target: &crate::redo::retirement::protocol::Target,
        revision: u64,
    ) -> bool {
        let permit = self.permit.borrow();
        permit.revision == revision
            && permit.command.target == *target
            && self.physical.instance == target.instance
    }
}

impl Registry {
    async fn retire(&self, envelope: Envelope) -> Result<Value> {
        ensure!(
            !*self.stopped.borrow() && !*self.failed.borrow(),
            "redo capture is stopping"
        );
        let (bytes, revision) = self
            .authority
            .assignment(&envelope.key)
            .await?
            .context("redo Remove command absent")?;
        ensure!(revision == envelope.revision, "redo Remove command changed");
        let command: Command = serde_json::from_slice(&bytes)?;
        let target = &command.target;
        let work = &target.work;
        ensure!(
            command.key()? == envelope.key
                && work.source == self.source
                && work.capture == self.authority.local_capture_id,
            "foreign redo Remove command"
        );
        let authority = self
            .authority
            .assigned(
                &envelope.key,
                revision,
                &work.coordinator,
                work.coordinator_epoch,
            )
            .await?;
        // Source membership uses the maintainer parent epoch. A command's
        // newer revision fences this operation but is not another maintainer.
        let authority = authority
            .assigned(
                &work.parent,
                work.parent_epoch,
                &work.coordinator,
                work.coordinator_epoch,
            )
            .await?;
        let (authority, fact) = command.proof(&authority).await?;
        let role = work.role()?;
        let assigned = self
            .validate(&Request {
                role: role.clone(),
                revision: target.revision,
            })
            .await?;
        ensure!(assigned.work == *work, "redo Remove assignment changed");
        assigned.authority.check().await?;
        authority.check().await?;
        let permit = Permit {
            command,
            revision,
            authority,
            fact,
        };
        let mut actors = self.actors.lock().unwrap();
        ensure!(
            !actors.closing.contains_key(&role),
            "redo Writer is already closing"
        );
        let actor = actors
            .items
            .get(&role)
            .context("retiring Writer is not ready")?;
        ensure!(
            actor.revision == permit.command.target.revision
                && actor.work == permit.command.target.work
                && actor.physical.instance == permit.command.target.instance
                && !actor.physical.closing.load(Ordering::Acquire),
            "redo Remove targets a different physical Writer"
        );
        let physical = actor.physical.clone();
        if let Some(previous) = actors.retiring.get(&role) {
            let old = previous.permit.borrow();
            ensure!(
                Arc::ptr_eq(&previous.physical, &physical)
                    && old.revision <= revision
                    && old.command.adopts(&permit.command),
                "conflicting redo Remove admission"
            );
            drop(old);
            if previous.permit.borrow().revision < revision {
                previous.permit.send_replace(permit.clone());
            }
        } else {
            let (updates, permits) = watch::channel(permit.clone());
            let registry = self.clone();
            let retained = physical.clone();
            let phase = Arc::new(Mutex::new(
                json!({"state":"waiting_coverage","coverage_complete":false}),
            ));
            let progress = phase.clone();
            let task = tokio::spawn(async move {
                registry.wait_coverage(retained, permits, progress).await;
            });
            actors.retiring.insert(
                role.clone(),
                Retiring {
                    permit: updates,
                    physical,
                    phase,
                    task,
                },
            );
            log::info!(
                "store current working remove operator feed={} kind=redo-writer dispatcher={} instance={} drop={} state=waiting_coverage",
                permit.command.target.work.parent,
                permit.command.target.work.shape.replica,
                permit.command.target.instance,
                permit.fact.drop_ts
            );
        }
        let state = actors.retiring[&role].phase.lock().unwrap()["state"].clone();
        Ok(json!({"role":role,"revision":revision,
            "instance":permit.command.target.instance,"state":state}))
    }

    async fn wait_coverage(
        &self,
        _physical: Arc<Physical>,
        mut permits: watch::Receiver<Permit>,
        phase: Arc<Mutex<Value>>,
    ) {
        let mut stopped = self.stopped.clone();
        let mut failed = self.failed.clone();
        let mut completed = false;
        let mut failures = 0;
        loop {
            let permit = permits.borrow_and_update().clone();
            if !completed && failures < 3 {
                let drain = async {
                    permit.authority.check().await?;
                    let _slot = self.drains.acquire().await?;
                    permit.authority.check().await?;
                    *phase.lock().unwrap() =
                        json!({"state":"draining_source","coverage_complete":false});
                    let location = crate::redo::Location::parse(&permit.command.uri)?;
                    if let Some(registered) = crate::redo::retirement::index::existing(
                        &permit.authority,
                        &location,
                        &permit.fact,
                        &permit.command,
                    )
                    .await?
                    {
                        return Ok(registered);
                    }
                    let recovered = crate::redo::retirement::recovery::load(
                        &permit.authority,
                        &location,
                        &permit.fact,
                        &permit.command,
                    )
                    .await?;
                    let (coverage, mut retention) = if let Some(recovered) = recovered {
                        recovered
                    } else {
                        tokio::time::timeout(
                            Duration::from_secs(60),
                            crate::redo::retirement::drain::run(
                                &self.base,
                                &permit.authority,
                                &permit.command,
                                &permit.fact,
                            ),
                        )
                        .await
                        .context("independent redo source drain timed out")??
                    };
                    crate::failpoints::value("ticdc-rs/redo-retirement/BeforeCoverageRegistration")
                        .await;
                    crate::redo::retirement::index::register(
                        &permit.authority,
                        &location,
                        &permit.fact,
                        &coverage,
                        &mut retention,
                    )
                    .await
                };
                let result = tokio::select! {biased;
                    _=crate::presence::fenced(&mut stopped)=>return,
                    _=crate::presence::fenced(&mut failed)=>return,
                    changed=permits.changed()=>{if changed.is_err(){return;}failures=0;continue;},
                    result=drain=>result,
                };
                match result {
                    Ok(registered) => {
                        let coverage = registered.coverage;
                        let location = crate::redo::Location::parse(&permit.command.uri)
                            .expect("validated retirement URI");
                        *phase.lock().unwrap() = json!({"state":"covered","coverage_complete":true,
                            "source_resolved":coverage.source_resolved,"retained_rows":coverage.rows,
                            "retained_bytes":coverage.decoded_bytes,"coverage":coverage.path(&location.root).ok(),
                            "coverage_index_revision":registered.revision,"coverage_receipt":registered.receipt,
                            "source_namespace":format!("{}/retire/{}",coverage.scope.owner,coverage.scope.attempt),
                            "gc_service":format!("{}/retire/{}/gc",coverage.scope.owner,coverage.scope.attempt)});
                        let proof = crate::redo::retirement::closing::Proof {
                            admission: permit.command.clone(),
                            admission_revision: permit.revision,
                            receipt: registered.receipt,
                            rows: coverage.rows,
                            decoded_bytes: coverage.decoded_bytes,
                            source_resolved: coverage.source_resolved,
                            drop_job_sha: coverage.drop_job_sha,
                        };
                        let close = async {
                            crate::failpoints::value(
                                "ticdc-rs/redo-retirement/AfterCoverageRegistration",
                            )
                            .await;
                            let envelope =
                                crate::redo::retirement::closing::send(&permit.authority, proof)
                                    .await?;
                            self.topology(envelope).await
                        };
                        let closed = tokio::select! {biased;
                            _=crate::presence::fenced(&mut stopped)=>return,
                            _=crate::presence::fenced(&mut failed)=>return,
                            changed=permits.changed()=>{if changed.is_err(){return;}failures=0;continue;},
                            result=close=>result,
                        };
                        match closed {
                            Ok(_) => {
                                completed = true;
                            }
                            Err(error) => {
                                failures += 1;
                                phase.lock().unwrap()["error"] = json!(format!("{error:#}"));
                            }
                        }
                    }
                    Err(error) => {
                        failures += 1;
                        *phase.lock().unwrap() = json!({"state":"coverage_unavailable","coverage_complete":false,"error":format!("{error:#}")});
                    }
                }
            }
            // Successful Close admission transfers ownership to the existing
            // retained closing task and its real serial queue.
            tokio::select! {biased;
                _=crate::presence::fenced(&mut stopped)=>return,
                _=crate::presence::fenced(&mut failed)=>return,
                changed=permits.changed()=>{if changed.is_err(){return;}failures=0;},
                _=tokio::time::sleep(Duration::from_secs(5)),if !completed && failures < 3=>{},
            }
        }
    }

    pub(super) async fn retirement_reports(&self) -> Vec<Value> {
        let accepted = {
            let actors = self.actors.lock().unwrap();
            actors
                .retiring
                .iter()
                .filter(|(role, entry)| {
                    !actors.closing.contains_key(*role)
                        && actors
                            .items
                            .get(*role)
                            .is_some_and(|actor| Arc::ptr_eq(&actor.physical, &entry.physical))
                })
                .map(|(role, entry)| {
                    (
                        role.clone(),
                        entry.permit.borrow().clone(),
                        entry.phase.lock().unwrap().clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        let mut reports = Vec::new();
        for (role, permit, phase) in accepted {
            if permit.authority.check().await.is_err() {
                continue;
            }
            let target = &permit.command.target;
            let mut report =
                super::lifecycle::report(&role, &target.work, permit.revision, target.instance);
            report["action"] = json!("remove");
            for (key, value) in phase.as_object().expect("retirement task phase") {
                report[key] = value.clone();
            }
            report["control_key"] = json!(permit.command.key().expect("validated redo Remove"));
            report["actor_revision"] = json!(target.revision);
            report["drop_ts"] = json!(permit.fact.drop_ts);
            reports.push(report);
        }
        reports
    }

    pub(super) async fn prune_retirements(&self) {
        let entries = {
            let actors = self.actors.lock().unwrap();
            actors
                .retiring
                .iter()
                .map(|(role, entry)| {
                    (
                        role.clone(),
                        entry.permit.borrow().clone(),
                        entry.physical.clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        for (role, permit, physical) in entries {
            // A fenced maintainer may be adopted while its feed is normal.
            // Pause, generation replacement or removal of this range cancels
            // the waiting task; a newer instance can never inherit its fact.
            if !matches!(self.desired(&permit.command.target.work).await, Ok(false)) {
                let actors = self.actors.lock().unwrap();
                if actors.items.get(&role).is_some_and(|actor| {
                    Arc::ptr_eq(&actor.physical, &physical)
                        && !actor.physical.closing.load(Ordering::Acquire)
                }) && !actors.closing.contains_key(&role)
                {
                    continue;
                }
            }
            let mut actors = self.actors.lock().unwrap();
            if actors.retiring.get(&role).is_some_and(|entry| {
                entry.permit.borrow().revision == permit.revision
                    && Arc::ptr_eq(&entry.physical, &physical)
            }) {
                actors.retiring.remove(&role);
            }
        }
    }
}

pub(super) async fn serve(
    State(registry): State<Registry>,
    Json(envelope): Json<Envelope>,
) -> Result<Json<Value>, (StatusCode, String)> {
    registry
        .retire(envelope)
        .await
        .map(Json)
        .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))
}
