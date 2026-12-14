//! A capture closes creation before acknowledging drain or STOPPING.
use super::*;
use std::{collections::BTreeMap, sync::Mutex};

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
#[path = "local/tests.rs"]
mod tests;
