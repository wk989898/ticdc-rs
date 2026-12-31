//! A capture closes creation before acknowledging drain or STOPPING.
use super::*;
use crate::compat::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Liveness {
    Running,
    Draining,
    Stopping,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Observation {
    pub(crate) source: u64,
    pub(crate) capture: String,
    pub(crate) registration_epoch: u64,
    pub(crate) drain_revision: u64,
    pub(crate) target: Option<Target>,
    pub(crate) liveness: Liveness,
    pub(crate) admitted: usize,
}

struct View {
    snapshot: Snapshot,
    liveness: Liveness,
    admitted: usize,
}

#[derive(Clone)]
pub(crate) struct Local {
    capture: String,
    registration_epoch: u64,
    views: Arc<Mutex<BTreeMap<u64, View>>>,
}

pub(crate) struct Permit {
    local: Local,
    source: u64,
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.local
            .views
            .lock()
            .unwrap()
            .get_mut(&self.source)
            .unwrap()
            .admitted -= 1;
    }
}

impl Local {
    pub(crate) fn new(registration: &Authority) -> Self {
        Self {
            capture: registration.local_capture_id.clone(),
            registration_epoch: registration.epoch,
            views: Arc::default(),
        }
    }

    pub(crate) fn observe(&self, snapshot: &Snapshot) -> Result<Observation> {
        let mut views = self.views.lock().unwrap();
        let view = views.entry(snapshot.source).or_insert_with(|| View {
            snapshot: Snapshot {
                source: snapshot.source,
                target: None,
                clearing: None,
                completed: None,
                revision: 0,
            },
            liveness: Liveness::Running,
            admitted: 0,
        });
        if view.snapshot.revision > snapshot.revision {
            return Err(AssignmentChanged.into());
        }
        if view.snapshot.revision == snapshot.revision {
            ensure!(
                view.snapshot.target == snapshot.target,
                "conflicting drain epoch"
            );
        } else {
            view.snapshot = snapshot.clone();
            view.liveness = if snapshot.permits(&self.capture) {
                Liveness::Running
            } else {
                Liveness::Draining
            };
        }
        Ok(self.report(view))
    }

    // Reserve before any asynchronous construction, and retain the permit
    // through installation or the complete lifetime of a transient RPC.
    pub(crate) fn enter(&self, source: u64) -> Result<Permit> {
        self.admit(source, false)
    }

    // Existing delivery, including a durable DDL PASS, must finish while the
    // capture drains. STOPPING closes this path atomically with the zero check.
    pub(crate) fn enter_existing(&self, source: u64) -> Result<Permit> {
        self.admit(source, true)
    }

    fn admit(&self, source: u64, existing: bool) -> Result<Permit> {
        let mut views = self.views.lock().unwrap();
        let view = views
            .get_mut(&source)
            .context("capture has not observed drain admission")?;
        ensure!(
            view.liveness == Liveness::Running || existing && view.liveness == Liveness::Draining,
            "capture is draining/stopping"
        );
        view.admitted = view
            .admitted
            .checked_add(1)
            .context("capture admission overflow")?;
        Ok(Permit {
            local: self.clone(),
            source,
        })
    }

    pub(crate) fn stopping(
        &self,
        source: u64,
        revision: u64,
        remaining: usize,
    ) -> Result<Observation> {
        let mut views = self.views.lock().unwrap();
        let view = views
            .get_mut(&source)
            .context("capture has not observed drain admission")?;
        ensure!(
            view.snapshot.revision == revision
                && view
                    .snapshot
                    .target
                    .as_ref()
                    .is_some_and(|target| target.capture == self.capture
                        && target.registration_epoch == self.registration_epoch),
            "stale drain stop command"
        );
        ensure!(
            view.admitted == 0 && remaining == 0,
            "capture still owns admitted work"
        );
        ensure!(
            view.liveness != Liveness::Running,
            "capture has not entered draining"
        );
        view.liveness = Liveness::Stopping;
        Ok(self.report(view))
    }

    fn report(&self, view: &View) -> Observation {
        Observation {
            source: view.snapshot.source,
            capture: self.capture.clone(),
            registration_epoch: self.registration_epoch,
            drain_revision: view.snapshot.revision,
            target: view.snapshot.target.clone(),
            liveness: view.liveness,
            admitted: view.admitted,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn local(epoch: u64) -> Local {
        Local {
            capture: "worker".into(),
            registration_epoch: epoch,
            views: Arc::default(),
        }
    }
    fn snapshot(revision: u64, target: Option<(&str, u64)>) -> Snapshot {
        Snapshot {
            clearing: None,
            completed: None,
            source: 7,
            revision,
            target: target.map(|(capture, registration_epoch)| Target {
                capture: capture.into(),
                registration_epoch,
            }),
        }
    }

    #[test]
    fn drain_closes_admission_before_acknowledging_and_waits_for_inflight_creation() {
        let local = local(11);
        assert!(local.enter(7).is_err());
        local.observe(&snapshot(0, None)).unwrap();
        let permit = local.enter(7).unwrap();
        let draining = local.observe(&snapshot(17, Some(("worker", 11)))).unwrap();
        assert_eq!(
            (draining.liveness, draining.admitted),
            (Liveness::Draining, 1)
        );
        assert!(local.enter(7).is_err());
        assert!(local.stopping(7, 17, 0).is_err());
        drop(permit);
        let pass = local.enter_existing(7).unwrap();
        assert!(local.stopping(7, 17, 0).is_err());
        drop(pass);
        assert!(local.stopping(7, 17, 1).is_err());
        assert_eq!(
            local.stopping(7, 17, 0).unwrap().liveness,
            Liveness::Stopping
        );
        assert!(local.enter_existing(7).is_err());
        assert_eq!(
            local
                .observe(&snapshot(17, Some(("worker", 11))))
                .unwrap()
                .liveness,
            Liveness::Stopping
        );
    }

    #[test]
    fn restart_and_old_clear_or_stop_cannot_acknowledge_a_new_process_or_session() {
        let local = local(12);
        local.observe(&snapshot(17, Some(("worker", 11)))).unwrap();
        assert!(local.stopping(7, 17, 0).is_err());
        local.observe(&snapshot(18, Some(("worker", 12)))).unwrap();
        assert!(local.stopping(7, 17, 0).is_err());
        assert!(local.observe(&snapshot(17, None)).is_err());
        assert!(local.observe(&snapshot(18, None)).is_err());
        local.stopping(7, 18, 0).unwrap();
        local.observe(&snapshot(19, None)).unwrap();
        assert!(local.stopping(7, 18, 0).is_err());
        assert!(local.enter(7).is_ok());
    }

    #[test]
    fn destination_and_other_source_keep_admitting_while_the_target_drains() {
        let local = local(11);
        local.observe(&snapshot(17, Some(("peer", 13)))).unwrap();
        let permit = local.enter(7).unwrap();
        let mut other = snapshot(18, Some(("worker", 11)));
        other.source = 8;
        local.observe(&other).unwrap();
        assert!(local.enter(8).is_err());
        assert!(local.enter(7).is_ok());
        drop(permit);
    }
}
