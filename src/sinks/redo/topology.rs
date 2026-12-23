//! Accepted Writer topology is durable intent, not an active range revision.
//! The active layout changes only after the real retiring queues have drained.
use super::{actors, archive::Meta, ranges::Shape};
use crate::{
    presence::Authority,
    source::layout::{self, Layout, Plan, Replica},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
mod driver;
pub(in crate::redo) use driver::inventory;
pub(crate) use driver::{advance, bootstrap};

#[derive(Debug)]
pub(crate) struct MergeParentsInitializing;
impl std::fmt::Display for MergeParentsInitializing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("redo merge parents are not ready")
    }
}
impl std::error::Error for MergeParentsInitializing {}

pub(crate) const PATH: &str = "/api/rust/redo/dispatchers/topology";
pub(crate) fn key(feed: &str) -> String {
    format!("{feed}/redo-topology")
}
fn results_key(feed: &str) -> String {
    format!("{}/results", key(feed))
}
fn feed(meta: &Meta) -> Result<String> {
    Ok(format!(
        "{}:redo:{}",
        super::apply::source_cluster(meta)?,
        meta.id
    ))
}
fn parent(meta: &Meta) -> Result<&str> {
    super::apply::session_feed(meta)?
        .rsplit_once("/redo/")
        .map(|(p, _)| p)
        .context("redo parent absent")
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    id: String,
    table: i64,
    kind: String,
    before: Option<Layout>,
    after: Option<Layout>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    parents: BTreeMap<String, Vec<Parent>>,
}
impl Operation {
    fn accepts(&self, physical: i64, kind: &str, target: Option<&str>) -> Result<bool> {
        if self.kind != kind {
            return Ok(false);
        }
        let before = self
            .before
            .iter()
            .flat_map(|l| &l.spans)
            .filter(|r| r.span.table_id == physical)
            .collect::<Vec<_>>();
        let after = self
            .after
            .iter()
            .flat_map(|l| &l.spans)
            .filter(|r| r.span.table_id == physical)
            .collect::<Vec<_>>();
        Ok(match kind {
            "move" | "move_one" => {
                !after.is_empty() && after.iter().all(|r| Some(r.capture.as_str()) == target)
            }
            "split" => !before.is_empty() && after.len() > before.len(),
            "merge" => self
                .children()?
                .iter()
                .any(|(child, _)| child.span.table_id == physical),
            _ => false,
        })
    }
    fn retiring(&self) -> Vec<Replica> {
        self.before
            .iter()
            .flat_map(|l| &l.spans)
            .filter(|r| !self.after.as_ref().is_some_and(|l| l.spans.contains(r)))
            .cloned()
            .collect()
    }
    fn children(&self) -> Result<Vec<(Replica, Vec<Replica>)>> {
        if self.kind != "merge" {
            return Ok(Vec::new());
        }
        let old = self.before.as_ref().context("merge has no parents")?;
        let mut result = Vec::new();
        for child in self
            .after
            .as_ref()
            .context("merge has no replacement")?
            .spans
            .iter()
            .filter(|r| !old.spans.contains(r))
        {
            let mut parents = old
                .spans
                .iter()
                .filter(|r| {
                    r.span.table_id == child.span.table_id
                        && r.span.start >= child.span.start
                        && r.span.end <= child.span.end
                })
                .cloned()
                .collect::<Vec<_>>();
            parents.sort_by(|a, b| a.span.start.cmp(&b.span.start));
            ensure!(
                parents.len() == 2
                    && parents[0].span.start == child.span.start
                    && parents[0].span.end == parents[1].span.start
                    && parents[1].span.end == child.span.end,
                "invalid redo merge geometry"
            );
            result.push((child.clone(), parents));
        }
        ensure!(!result.is_empty(), "redo merge has no replacement");
        Ok(result)
    }
    fn admitted_parents(&self, child: &str) -> Result<Option<&[Parent]>> {
        // Older intents have no snapshot. Their driver must still obtain live
        // witnesses; it cannot invent the lost physical instances.
        if self.parents.is_empty() {
            return Ok(None);
        }
        let children = self.children()?;
        ensure!(
            self.parents.len() == children.len(),
            "redo merge admission snapshot is incomplete"
        );
        for (child, geometry) in children {
            let parents = self
                .parents
                .get(&child.id)
                .context("redo merge admission child absent")?;
            ensure!(
                parents.len() == geometry.len()
                    && parents
                        .iter()
                        .zip(&geometry)
                        .all(|(parent, replica)| parent.replica == *replica && parent.instance > 0),
                "redo merge admission parents changed"
            );
        }
        Ok(Some(
            self.parents
                .get(child)
                .context("redo merge admission child absent")?
                .as_slice(),
        ))
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pending {
    owner: String,
    pub(crate) operations: BTreeMap<i64, Operation>,
}
pub(crate) async fn load(authority: &Authority, feed: &str) -> Result<(Pending, u64)> {
    match authority.assignment(&key(feed)).await? {
        Some((bytes, revision)) => Ok((serde_json::from_slice(&bytes)?, revision)),
        None => Ok((Pending::default(), 0)),
    }
}
pub(crate) async fn waiting(authority: &Authority, feed: &str) -> Result<bool> {
    Ok(!load(authority, feed).await?.0.operations.is_empty())
}
pub(crate) async fn submitted(
    authority: &Authority,
    meta: &Meta,
    table: i64,
    physical: i64,
    kind: &str,
    target: Option<&str>,
) -> Result<bool> {
    let namespace = feed(meta)?;
    let (pending, revision) = load(authority, &namespace).await?;
    let Some(operation) = pending.operations.get(&table) else {
        return Ok(false);
    };
    ensure!(
        pending.owner == super::apply::session_feed(meta)?
            && operation.accepts(physical, kind, target)?,
        "table already has a different pending redo operation"
    );
    authority
        .bind_assignment(&key(&namespace), revision)
        .await?
        .check()
        .await?;
    Ok(true)
}
pub(crate) async fn stage(
    authority: &Authority,
    meta: &Meta,
    next: &Plan,
    revision: u64,
    kind: &str,
) -> Result<()> {
    let namespace = feed(meta)?;
    let (current, actual) = Plan::load(authority, &namespace).await?;
    ensure!(
        actual == revision,
        "redo layout changed before topology admission"
    );
    let (mut pending, pending_revision) = load(authority, &namespace).await?;
    let owner = super::apply::session_feed(meta)?;
    ensure!(
        pending.operations.is_empty() || pending.owner == owner,
        "foreign redo topology generation"
    );
    pending.owner = owner.into();
    let parent = parent(meta)?;
    let (bytes, parent_revision) = authority
        .assignment(parent)
        .await?
        .context("redo maintainer absent")?;
    let work: Value = serde_json::from_slice(&bytes)?;
    ensure!(
        work["run"] == true
            && work["entry"]["state"] == "normal"
            && work["binding"]["cluster_id"].as_u64() == Some(super::apply::source_cluster(meta)?)
            && work["coordinator"] == authority.capture_id
            && work["coordinator_epoch"].as_u64() == Some(authority.coordinator_epoch)
            && owner
                == format!(
                    "{parent}/redo/{}",
                    work["entry"]["generation"]
                        .as_str()
                        .context("redo generation absent")?
                ),
        "redo topology parent changed"
    );
    let mut changed = false;
    for table in current
        .tables
        .keys()
        .chain(next.tables.keys())
        .copied()
        .collect::<std::collections::BTreeSet<_>>()
    {
        let before = current.tables.get(&table).cloned();
        let after = next.tables.get(&table).cloned();
        if before == after {
            continue;
        }
        if let Some(saved) = pending.operations.get(&table) {
            ensure!(
                saved.before == before && saved.after == after && saved.kind == kind,
                "table already has a different pending redo operation"
            );
            continue;
        }
        let mut operation = Operation {
            id: uuid::Uuid::new_v4().to_string(),
            table,
            kind: kind.into(),
            before,
            after,
            parents: BTreeMap::new(),
        };
        operation.children()?;
        operation.parents = driver::merge_ready(authority, &namespace, &operation).await?;
        pending.operations.insert(table, operation);
        changed = true;
    }
    if changed {
        authority
            .bind_assignments(&[
                (parent.into(), parent_revision),
                (layout::key(&namespace), revision),
                (key(&namespace), pending_revision),
            ])
            .await?
            .assign(
                &key(&namespace),
                serde_json::to_vec(&pending)?,
                &authority.capture_id,
            )
            .await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::redo) enum Action {
    Close,
    Merge,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Parent {
    replica: Replica,
    instance: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Command {
    pub work: actors::Work,
    pub action: Action,
    pub operation: String,
    pub origin_parent: u64,
    pub pending_revision: u64,
    pub actor_revision: u64,
    pub instance: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retirement: Option<super::retirement::closing::Proof>,
    parents: Vec<Parent>,
}
impl Command {
    pub(in crate::redo) fn retire(
        target: super::retirement::protocol::Target,
        operation: String,
        proof: super::retirement::closing::Proof,
    ) -> Self {
        Self {
            origin_parent: target.work.parent_epoch,
            work: target.work,
            action: Action::Close,
            operation,
            pending_revision: 0,
            actor_revision: target.revision,
            instance: target.instance,
            parents: Vec::new(),
            retirement: Some(proof),
        }
    }
    pub(in crate::redo) fn parents_empty(&self) -> bool {
        self.parents.is_empty()
    }
    // Failover can replace a pending operation after its writer drained but
    // before the layout changed. Inventory then has no live instance to name.
    // Only a newer canonical intent for the exact assignment can reuse that drain.
    pub(in crate::redo) fn reuses_closed_writer(
        &self,
        previous: &Self,
        done: bool,
        instance: u64,
    ) -> bool {
        done
            && self.action == Action::Close
            && previous.action == Action::Close
            && self.retirement.is_none()
            && previous.retirement.is_none()
            && self.pending_revision > previous.pending_revision
            && self.actor_revision == previous.actor_revision
            && self.work == previous.work
            && (previous.instance == 0 || previous.instance == instance)
            && (self.instance == 0 || self.instance == instance)
    }
    pub(in crate::redo) fn follows_retirement(
        &self,
        previous: &Self,
        done: bool,
        instance: u64,
        published: Option<&Meta>,
    ) -> bool {
        let Some(proof) = &previous.retirement else {
            return false;
        };
        // Publication can reclaim coverage before the independent drain records
        // its receipt. Only the canonical Close for this exact live queue may
        // take over. The drain still holds the queue and must report completion.
        let takeover = self.instance == instance
            && self.actor_revision >= previous.actor_revision
            && published.is_some_and(|meta| {
                meta.id == self.work.archive
                    && meta.capture["owner"] == self.work.owner
                    && meta.capture["cluster_id"] == self.work.source
                    && meta.resolved >= proof.receipt.scope.before
            });
        (done || takeover)
            && self.action == Action::Close
            && self.retirement.is_none()
            && self.work.same_writer(&previous.work)
            && instance > 0
            && previous.instance == instance
            && proof.matches(previous).is_ok()
            && (self.instance == 0 || self.instance == instance)
    }
    pub(in crate::redo) fn key(&self) -> Result<String> {
        Ok(format!(
            "{}/operation/{}/{}/{}/{}",
            key(&self.work.namespace()),
            self.operation,
            match self.action {
                Action::Close => "close",
                Action::Merge => "merge",
            },
            if self.action == Action::Close {
                self.work.capture.as_str()
            } else {
                "child"
            },
            self.work.shape.id()?
        ))
    }
    pub(in crate::redo) fn matches(&self, pending: &Pending) -> Result<()> {
        ensure!(
            self.retirement.is_none(),
            "independent Close has no canonical Pending intent"
        );
        ensure!(
            pending.owner == self.work.owner
                && self.work.kind == actors::Kind::Writer
                && self.work.shape.table > 0,
            "foreign redo control generation"
        );
        let operation = pending
            .operations
            .get(&self.work.shape.table)
            .context("redo operation absent")?;
        ensure!(
            operation.id == self.operation
                && self.origin_parent > 0
                && self.origin_parent <= self.work.parent_epoch,
            "stale redo operation"
        );
        let wanted = Replica {
            id: self.work.shape.replica.clone(),
            capture: self.work.capture.clone(),
            span: self
                .work
                .shape
                .span
                .clone()
                .context("redo control span absent")?,
        };
        match self.action {
            Action::Close => ensure!(
                operation.retiring().contains(&wanted)
                    && self.parents.is_empty()
                    && self.actor_revision > 0,
                "foreign redo close geometry"
            ),
            Action::Merge => {
                let children = operation.children()?;
                let (_, parents) = children
                    .iter()
                    .find(|(child, _)| child == &wanted)
                    .context("redo merge child absent")?;
                ensure!(
                    self.parents.len() == parents.len()
                        && self
                            .parents
                            .iter()
                            .zip(parents)
                            .all(|(a, b)| a.replica == *b && a.instance > 0)
                        && self.actor_revision == 0,
                    "foreign redo merge parents"
                );
                if let Some(admitted) = operation.admitted_parents(&wanted.id)? {
                    ensure!(
                        self.parents.as_slice() == admitted,
                        "redo merge parent instances differ from admission"
                    );
                }
            }
        }
        Ok(())
    }
    pub(in crate::redo) async fn proof(&self, authority: &Authority) -> Result<Authority> {
        if let Some(proof) = &self.retirement {
            return proof.authority(authority, self).await;
        }
        let (pending, pending_revision) = load(authority, &self.work.namespace()).await?;
        ensure!(
            pending_revision == self.pending_revision,
            "redo control intent changed"
        );
        self.matches(&pending)?;
        let mut bindings = vec![
            (self.work.parent.clone(), self.work.parent_epoch),
            (
                layout::key(&self.work.namespace()),
                self.work.layout_revision,
            ),
            (key(&self.work.namespace()), pending_revision),
        ];
        if self.action == Action::Close {
            let role = self.work.role()?;
            let (bytes, revision) = authority
                .assignment(&role)
                .await?
                .context("closing redo assignment absent")?;
            ensure!(
                revision == self.actor_revision
                    && serde_json::from_slice::<actors::Work>(&bytes)? == self.work,
                "closing redo assignment changed"
            );
            bindings.push((role, revision));
        }
        let parent = authority
            .assignment(&self.work.parent)
            .await?
            .context("redo control parent absent")?;
        let root: Value = serde_json::from_slice(&parent.0)?;
        ensure!(
            root["run"] == true
                && root["entry"]["state"] == "normal"
                && root["binding"]["cluster_id"].as_u64() == Some(self.work.source)
                && root["coordinator"] == self.work.coordinator
                && root["coordinator_epoch"].as_u64() == Some(self.work.coordinator_epoch)
                && self.work.owner
                    == format!(
                        "{}/redo/{}",
                        self.work.parent,
                        root["entry"]["generation"]
                            .as_str()
                            .context("redo generation absent")?
                    ),
            "redo control parent changed"
        );
        authority.bind_assignments(&bindings).await
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Envelope {
    pub key: String,
    pub revision: u64,
}
pub(crate) async fn preparing_report(authority: &Authority, value: &Value) -> Result<bool> {
    let Some(key) = value["control_key"].as_str() else {
        return Ok(false);
    };
    let Some((bytes, revision)) = authority.assignment(key).await? else {
        return Ok(false);
    };
    if value["revision"].as_u64() != Some(revision) {
        return Ok(false);
    }
    let command: Command = serde_json::from_slice(&bytes)?;
    ensure!(
        command.action == Action::Merge
            && command.key()? == key
            && value["role"] == command.work.role()?
            && value["instance"].as_u64().is_some_and(|v| v > 0)
            && value["shape"] == json!(command.work.shape)
            && value["capture"] == command.work.capture,
        "foreign redo merge inventory"
    );
    command.proof(authority).await?.check().await?;
    Ok(true)
}

#[cfg(test)]
#[path = "topology/tests.rs"]
mod tests;
