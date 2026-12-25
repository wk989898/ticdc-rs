//! Coverage authorizes an actual accepted queue close, never an invented birth.
use super::{
    admission::Command as Admission,
    index::{self, Receipt},
    protocol::{Fact, Target},
};
use crate::{
    presence::Authority,
    redo::{
        actors::Work,
        managed,
        topology::{self, Action, Command},
        Location,
    },
    source::layout,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Proof {
    pub admission: Admission,
    pub admission_revision: u64,
    pub receipt: Receipt,
    pub rows: usize,
    pub decoded_bytes: u64,
    pub source_resolved: u64,
    pub drop_job_sha: String,
}
impl Proof {
    pub fn operation(&self) -> Result<String> {
        Ok(format!(
            "retire-{}",
            super::hash(self.admission.key()?.as_bytes())
        ))
    }
    pub fn matches(&self, command: &Command) -> Result<()> {
        ensure!(
            command.action == Action::Close
                && command.work == self.admission.target.work
                && command.actor_revision == self.admission.target.revision
                && command.instance == self.admission.target.instance
                && command.instance > 0
                && command.pending_revision == 0
                && command.origin_parent > 0
                && command.origin_parent <= command.work.parent_epoch
                && command.operation == self.operation()?
                && command.parents_empty()
                && self.admission_revision > 0
                && self.receipt.fact_key == self.admission.fact_key
                && self.receipt.fact_revision == self.admission.fact_revision
                && self.receipt.scope.owner == command.work.owner
                && self.receipt.scope.archive == command.work.archive
                && self.source_resolved >= self.receipt.scope.before
                && super::digest(&self.drop_job_sha)
                && Some(&self.receipt.scope.span) == command.work.shape.span.as_ref(),
            "invalid independent redo Close target"
        );
        Ok(())
    }
    pub async fn data(&self, root: &Authority) -> Result<(Fact, crate::redo::Meta)> {
        let (bytes, revision) = root
            .assignment(&self.receipt.fact_key)
            .await?
            .context("retirement Close fact absent")?;
        ensure!(
            revision == self.receipt.fact_revision,
            "retirement Close fact changed"
        );
        let fact: Fact = serde_json::from_slice(&bytes)?;
        let location = Location::parse(&self.admission.uri)?;
        let meta = managed::meta(&location, &fact.owner)
            .await?
            .context("retirement Close archive absent")?;
        self.admission.target.validate(&fact, &meta)?;
        let (receipts, _) = index::receipts(root, &self.admission.target.work.namespace()).await?;
        ensure!(
            receipts.iter().any(|entry| entry == &self.receipt),
            "complete retirement receipt is no longer registered"
        );
        let receipt = self.receipt.clone();
        let owned_fact = fact.clone();
        let owned_meta = meta.clone();
        let coverage = tokio::task::spawn_blocking(move || {
            receipt.coverage(&location, &owned_fact, &owned_meta)
        })
        .await??;
        ensure!(
            coverage.rows == self.rows
                && coverage.decoded_bytes == self.decoded_bytes
                && coverage.source_resolved == self.source_resolved,
            "independent Close coverage totals changed"
        );
        ensure!(
            coverage.drop_job_sha == self.drop_job_sha,
            "independent Close DROP job changed"
        );
        Ok((fact, meta))
    }
    pub async fn authority(&self, root: &Authority, command: &Command) -> Result<Authority> {
        self.matches(command)?;
        let key = self.admission.key()?;
        let (bytes, revision) = root
            .assignment(&key)
            .await?
            .context("independent Remove admission absent")?;
        ensure!(
            revision == self.admission_revision
                && serde_json::from_slice::<Admission>(&bytes)? == self.admission,
            "independent Remove admission changed"
        );
        let (authority, fact) = self.admission.proof(root).await?;
        self.data(root).await?;
        let role = command.work.role()?;
        let (bytes, revision) = root
            .assignment(&role)
            .await?
            .context("independent Close actor assignment absent")?;
        ensure!(
            revision == command.actor_revision
                && serde_json::from_slice::<Work>(&bytes)? == command.work,
            "independent Close actor assignment changed"
        );
        let (plan, revision) = layout::Plan::load(root, &command.work.namespace()).await?;
        ensure!(
            revision == command.work.layout_revision,
            "independent Close layout changed"
        );
        plan.verify(
            &layout::Assignment {
                table: command.work.shape.table,
                replica: command.work.shape.replica.clone(),
                revision,
            },
            command.work.shape.span.as_ref(),
            &command.work.capture,
        )?;
        authority
            .bind_assignments(&[
                (key, self.admission_revision),
                (role, command.actor_revision),
                (layout::key(&command.work.namespace()), revision),
            ])
            .await?
            .check()
            .await?;
        ensure!(
            fact.drop_ts == self.receipt.scope.before,
            "independent Close interval changed"
        );
        // Parent/fact/control still fence execution. Other tables may update
        // layout and assignments while this exact physical queue is draining.
        Ok(authority)
    }
    pub fn command(&self) -> Result<Command> {
        Ok(Command::retire(
            self.admission.target.clone(),
            self.operation()?,
            self.clone(),
        ))
    }
    pub fn coverage_path(&self) -> Result<std::path::PathBuf> {
        Ok(self
            .receipt
            .scope
            .directory(&Location::parse(&self.admission.uri)?.root)?
            .join("coverage.json"))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Closed {
    pub proof: Proof,
    pub target: Target,
}
impl Closed {
    pub(in crate::redo) fn covers_drop(&self, ts: u64, job: &serde_json::Value) -> Result<bool> {
        Ok(self.proof.receipt.scope.before == ts
            && self.proof.source_resolved >= ts
            && self.proof.drop_job_sha == crate::redo::distributed::block::digest(job)?)
    }
    fn same_birth(&self, other: &Self) -> bool {
        self.target.same_physical(&other.target) && self.proof.receipt == other.proof.receipt
    }
    pub fn matches_work(&self, work: &Work) -> bool {
        self.target.work.kind == crate::redo::actors::Kind::Writer
            && self.target.work.owner == work.owner
            && self.target.work.archive == work.archive
            && self.target.work.source == work.source
            && self.target.work.shape.table == work.shape.table
            && self.target.work.shape.span == work.shape.span
    }
}
fn closed_key(proof: &Proof) -> Result<String> {
    Ok(format!(
        "{}/closed/{}",
        index::key(&proof.admission.target.work.namespace()),
        proof.receipt.slot()?
    ))
}

pub(in crate::redo) async fn record(root: &Authority, command: &Command) -> Result<()> {
    let proof = command
        .retirement
        .as_ref()
        .context("independent Close proof absent")?;
    proof.matches(command)?;
    proof.data(root).await?;
    let closed = Closed {
        proof: proof.clone(),
        target: proof.admission.target.clone(),
    };
    let mut birth_revision = command.actor_revision;
    // The aggregate retains the first actual queue identity. Each later
    // physical close has its own receipt; none borrows another birth's Ack.
    for (key, aggregate) in [
        (closed_key(proof)?, true),
        (format!("{}/closed", command.key()?), false),
    ] {
        let saved = root.assignment(&key).await?;
        if let Some((bytes, _)) = &saved {
            let old: Closed = serde_json::from_slice(bytes)?;
            ensure!(
                old.proof.receipt == closed.proof.receipt && (aggregate || old.same_birth(&closed)),
                "conflicting independent closed receipt"
            );
            root.check().await?;
            if !aggregate {
                birth_revision = old.target.revision;
            }
        } else {
            root.bind_assignment(&key, 0)
                .await?
                .assign(&key, serde_json::to_vec(&closed)?, &root.local_capture_id)
                .await?;
        }
    }
    let role = command.work.role()?;
    if let Some((bytes, revision)) = root.assignment(&role).await? {
        if revision == birth_revision {
            ensure!(
                serde_json::from_slice::<Work>(&bytes)?.same_writer(&command.work),
                "drained Writer assignment changed"
            );
            root.bind_assignment(&role, revision)
                .await?
                .assign(&role, bytes, &command.work.capture)
                .await?;
        }
    }
    Ok(())
}

pub(in crate::redo) async fn retired(root: &Authority, work: &Work) -> Result<Option<Closed>> {
    if work.kind != crate::redo::actors::Kind::Writer
        || work.discovery.is_some()
        || work.shape.table <= 0
    {
        return Ok(None);
    }
    let (receipts, _) = index::receipts(root, &work.namespace()).await?;
    for receipt in receipts {
        if receipt.scope.owner != work.owner
            || receipt.scope.archive != work.archive
            || receipt.scope.table != work.shape.table
            || Some(&receipt.scope.span) != work.shape.span.as_ref()
        {
            continue;
        }
        let key = format!(
            "{}/closed/{}",
            index::key(&work.namespace()),
            receipt.slot()?
        );
        let Some((bytes, revision)) = root.assignment(&key).await? else {
            continue;
        };
        let closed: Closed = serde_json::from_slice(&bytes)?;
        ensure!(
            closed.proof.receipt == receipt
                && closed.matches_work(work)
                && closed.target == closed.proof.admission.target,
            "foreign independent closed receipt"
        );
        let location = Location::parse(&closed.proof.admission.uri)?;
        let meta = managed::meta(&location, &work.owner)
            .await?
            .context("retired redo archive absent")?;
        // A later RECOVER is a new lifecycle even with the same logical ID.
        if meta.resolved >= receipt.scope.before {
            continue;
        }
        closed.proof.data(root).await?;
        root.bind_assignment(&key, revision).await?.check().await?;
        return Ok(Some(closed));
    }
    Ok(None)
}

pub(in crate::redo) async fn send(root: &Authority, proof: Proof) -> Result<topology::Envelope> {
    let command = proof.command()?;
    let authority = command.proof(root).await?;
    let key = command.key()?;
    let old = root.assignment(&key).await?;
    let bytes = serde_json::to_vec(&command)?;
    let revision = match old {
        Some((saved, revision)) if saved == bytes => {
            authority.check().await?;
            revision
        }
        old => {
            authority
                .bind_assignment(&key, old.map_or(0, |(_, r)| r))
                .await?
                .assign(&key, bytes, &command.work.capture)
                .await?
                .epoch
        }
    };
    let pointer = intent_key(&proof.receipt, &command.work)?;
    let saved = root.assignment(&pointer).await?;
    let bytes = serde_json::to_vec(&command)?;
    if saved.as_ref().is_none_or(|(old, _)| *old != bytes) {
        authority
            .bind_assignment(&pointer, saved.map_or(0, |(_, r)| r))
            .await?
            .assign(&pointer, bytes, &command.work.capture)
            .await?;
    }
    Ok(topology::Envelope { key, revision })
}

fn intent_key(receipt: &Receipt, work: &Work) -> Result<String> {
    Ok(format!(
        "{}/close-intent/{}/{}/{}",
        index::key(&work.namespace()),
        receipt.slot()?,
        work.capture,
        work.shape.id()?
    ))
}
pub(in crate::redo) async fn restore(
    root: &Authority,
    location: &Location,
    fact: &Fact,
    work: &Work,
    actor_revision: u64,
    inventory: &serde_json::Value,
    client: &reqwest::Client,
) -> Result<bool> {
    let (receipts, _) = index::receipts(root, &work.namespace()).await?;
    for receipt in receipts {
        if receipt.fact_key != fact.key()? || Some(&receipt.scope.span) != work.shape.span.as_ref()
        {
            continue;
        }
        let Some((bytes, _)) = root.assignment(&intent_key(&receipt, work)?).await? else {
            continue;
        };
        let old: Command = serde_json::from_slice(&bytes)?;
        let Some(mut proof) = old.retirement.clone() else {
            continue;
        };
        ensure!(
            old.work.same_writer(work)
                && proof.receipt == receipt
                && proof.admission.uri == location.uri,
            "independent Close intent changed geometry"
        );
        let accepted = inventory["operators"]
            .as_array()
            .into_iter()
            .flatten()
            .chain(inventory["closures"].as_array().into_iter().flatten())
            .any(|report| {
                report["control_key"] == old.key().unwrap_or_default()
                    && report["parent_epoch"].as_u64() == Some(work.parent_epoch)
                    && report["instance"].as_u64() == Some(old.instance)
                    && report["retirement"].is_object()
            });
        if accepted && old.work == *work && old.actor_revision == actor_revision {
            return Ok(true);
        }
        proof.admission.target = Target {
            work: work.clone(),
            revision: actor_revision,
            instance: old.instance,
        };
        let key = proof.admission.key()?;
        let saved = root
            .assignment(&key)
            .await?
            .context("retained Remove admission absent")?;
        let prior: Admission = serde_json::from_slice(&saved.0)?;
        ensure!(
            prior.adopts(&proof.admission),
            "independent Close adoption changes its physical birth"
        );
        let bytes = serde_json::to_vec(&proof.admission)?;
        proof.admission_revision = if bytes == saved.0 {
            saved.1
        } else {
            root.bind_assignment(&key, saved.1)
                .await?
                .assign(&key, bytes, &work.capture)
                .await?
                .epoch
        };
        let envelope = send(root, proof).await?;
        let reply = crate::messaging::command_small(
            client
                .post(root.tls.uri(&work.address, topology::PATH))
                .json(&envelope)
                .timeout(std::time::Duration::from_secs(5)),
            root,
            &work.capture,
            "redo/retirement/restore",
        )
        .await?;
        ensure!(
            reply.status().is_success(),
            "independent Close rebind rejected: {}",
            reply.text()
        );
        return Ok(true);
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> Proof {
        let (meta, observation, target) = super::super::protocol::tests::fixture();
        let fact = Fact::observe(&meta, &observation).unwrap().unwrap();
        let table = fact.validate(&meta).unwrap();
        Proof {
            admission: Admission {
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                target: target.clone(),
                uri: "file:///archive".into(),
            },
            admission_revision: 70,
            receipt: Receipt {
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                scope: super::super::Scope {
                    attempt: uuid::Uuid::new_v4().to_string(),
                    owner: fact.owner,
                    archive: fact.archive,
                    table: table.id,
                    fingerprint: table.fingerprint,
                    span: target.work.shape.span.unwrap(),
                    after: fact.after,
                    before: fact.drop_ts,
                },
                sha: "0".repeat(64),
            },
            rows: 0,
            decoded_bytes: 0,
            source_resolved: fact.drop_ts,
            drop_job_sha: "0".repeat(64),
        }
    }
    #[test]
    fn completed_queue_can_leave_only_the_exact_source_drop_barrier() {
        let job = serde_json::json!({"type":4,"id":100});
        let mut proof = fixture();
        proof.drop_job_sha = crate::redo::distributed::block::digest(&job).unwrap();
        let closed = Closed {
            target: proof.admission.target.clone(),
            proof,
        };
        let ts = closed.proof.receipt.scope.before;
        assert!(closed.covers_drop(ts, &job).unwrap());
        assert!(!closed.covers_drop(ts + 1, &job).unwrap());
        assert!(!closed
            .covers_drop(ts, &serde_json::json!({"type":4,"id":101}))
            .unwrap());
    }
    #[test]
    fn independent_close_is_bound_to_the_accepted_physical_target_and_control_kind() {
        let proof = fixture();
        let command = proof.command().unwrap();
        proof.matches(&command).unwrap();
        for changed in [
            {
                let mut c = command.clone();
                c.instance += 1;
                c
            },
            {
                let mut c = command.clone();
                c.actor_revision += 1;
                c
            },
            {
                let mut c = command.clone();
                c.action = Action::Merge;
                c
            },
            {
                let mut c = command.clone();
                c.pending_revision = 100;
                c
            },
            {
                let mut c = command.clone();
                c.operation.push_str("-wrong");
                c
            },
            {
                let mut c = command.clone();
                c.work.capture = uuid::Uuid::new_v4().to_string();
                c
            },
        ] {
            assert!(proof.matches(&changed).is_err());
        }
        let mut changed = proof.clone();
        changed.admission_revision = 0;
        assert!(changed.matches(&command).is_err());
        let mut changed = proof.clone();
        changed.receipt.scope.span.start.push(0);
        assert!(changed.matches(&command).is_err());
    }
    #[test]
    fn parent_adoption_preserves_the_operation_and_the_actual_closed_birth() {
        let proof = fixture();
        let mut adopted = proof.clone();
        adopted.admission.target.work.parent_epoch += 10;
        adopted.admission.target.work.layout_revision += 10;
        adopted.admission.target.revision += 10;
        adopted.admission_revision += 10;
        assert_eq!(proof.operation().unwrap(), adopted.operation().unwrap());
        assert_eq!(closed_key(&proof).unwrap(), closed_key(&adopted).unwrap());
        adopted.matches(&adopted.command().unwrap()).unwrap();
        assert!(proof.matches(&adopted.command().unwrap()).is_err());
        let first = Closed {
            target: proof.admission.target.clone(),
            proof,
        };
        let mut next = Closed {
            target: adopted.admission.target.clone(),
            proof: adopted,
        };
        assert!(first.same_birth(&next));
        next.target.instance += 1;
        assert!(!first.same_birth(&next));
    }
    #[test]
    fn published_drop_can_transfer_an_unfinished_close_only_for_the_same_live_queue() {
        let proof = fixture();
        let prior = proof.command().unwrap();
        let mut canonical = prior.clone();
        canonical.retirement = None;
        canonical.operation = "canonical-drop".into();
        canonical.pending_revision = 100;
        let mut meta = prior.work.meta(10, proof.receipt.scope.before);
        let accepts = |command: &Command, meta: &crate::redo::Meta| {
            command.follows_retirement(&prior, false, prior.instance, Some(meta))
        };
        assert!(accepts(&canonical, &meta));
        assert!(!canonical.follows_retirement(&prior, false, prior.instance, None));
        for instance in [0, prior.instance + 1] {
            let mut wrong = canonical.clone();
            wrong.instance = instance;
            assert!(!accepts(&wrong, &meta));
        }
        let mut stale = canonical.clone();
        stale.actor_revision -= 1;
        assert!(!accepts(&stale, &meta));
        meta.resolved -= 1;
        assert!(!accepts(&canonical, &meta));
        meta.resolved += 1;
        meta.id.push_str("-other");
        assert!(!accepts(&canonical, &meta));
    }
    #[test]
    fn canonical_drop_can_bridge_only_a_completed_known_independent_instance() {
        let proof = fixture();
        let prior = proof.command().unwrap();
        let mut canonical = prior.clone();
        canonical.retirement = None;
        canonical.operation = "canonical-drop".into();
        canonical.pending_revision = 100;
        canonical.instance = 0;
        assert!(canonical.follows_retirement(&prior, true, prior.instance, None));
        assert!(!canonical.follows_retirement(&prior, false, prior.instance, None));
        assert!(!canonical.follows_retirement(&prior, true, prior.instance + 1, None));
        let mut wrong = canonical.clone();
        wrong.work.capture = uuid::Uuid::new_v4().to_string();
        assert!(!wrong.follows_retirement(&prior, true, prior.instance, None));
        let value = serde_json::to_value(&canonical).unwrap();
        assert!(value.get("retirement").is_none());
        let legacy: Command = serde_json::from_value(value).unwrap();
        assert!(legacy.retirement.is_none());
    }
}
