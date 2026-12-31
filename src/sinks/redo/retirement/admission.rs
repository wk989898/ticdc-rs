//! Accept source-observed removal independently of the archive publication task.
//! Admission retains a real Writer instance; it does not authorize its closure.
use super::protocol::{Fact, Observation, Target};
use crate::compat::collections::BTreeSet;
use crate::{
    dispatcher::schema::{self, Descriptor},
    presence::Authority,
    redo::{actors, archive::Meta, managed, topology, Location},
    source::layout::{self, Plan},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::time::Duration;

pub(in crate::redo) const PATH: &str = "/api/rust/redo/dispatchers/retire";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    observed: u64,
    desired: BTreeSet<i64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Command {
    pub fact_key: String,
    pub fact_revision: u64,
    pub target: Target,
    pub uri: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Envelope {
    pub key: String,
    pub revision: u64,
}
impl Command {
    pub fn key(&self) -> Result<String> {
        Ok(format!(
            "{}/remove/{}/{}/{}",
            self.fact_key,
            self.target.work.capture,
            self.target.work.shape.id()?,
            self.target.instance
        ))
    }
    pub fn adopts(&self, next: &Self) -> bool {
        self.fact_key == next.fact_key
            && self.fact_revision == next.fact_revision
            && self.uri == next.uri
            && self.target.same_physical(&next.target)
            && self.target.revision <= next.target.revision
            && self.target.work.parent_epoch <= next.target.work.parent_epoch
    }
    pub async fn proof(&self, root: &Authority) -> Result<(Authority, Fact)> {
        let (bytes, revision) = root
            .assignment(&self.fact_key)
            .await?
            .context("redo DROP fact absent")?;
        let fact: Fact = serde_json::from_slice(&bytes)?;
        ensure!(
            revision == self.fact_revision && fact.key()? == self.fact_key,
            "redo DROP fact changed"
        );
        let location = Location::parse(&self.uri)?;
        ensure!(
            !location.s3,
            "independent redo retirement requires file storage"
        );
        let meta = managed::meta(&location, &fact.owner)
            .await?
            .context("retiring redo archive absent")?;
        self.target.validate(&fact, &meta)?;
        actors::maintainer(root, &meta, self.target.work.parent_epoch).await?;
        // Long-lived removal authority follows the parent and immutable fact.
        // The exact actor/layout revisions are checked only when accepting or
        // rebinding this physical instance, not after unrelated table changes.
        let authority = root
            .bind_assignments(&[
                (self.fact_key.clone(), revision),
                (
                    self.target.work.parent.clone(),
                    self.target.work.parent_epoch,
                ),
            ])
            .await?;
        Ok((authority, fact))
    }
}

async fn fact(
    root: &Authority,
    meta: &Meta,
    descriptor: &Descriptor,
    descriptor_revision: u64,
    session_revision: u64,
) -> Result<Option<(Fact, u64)>> {
    let namespace = actors_namespace(meta)?;
    let cursor_key = format!("{namespace}/schema/cursor");
    let (bytes, cursor_revision) = root
        .assignment(&cursor_key)
        .await?
        .context("source DROP observation cursor absent")?;
    let cursor: Cursor = serde_json::from_slice(&bytes)?;
    ensure!(
        cursor.desired.contains(&descriptor.table_id),
        "source DROP is not pending"
    );
    let Some(fact) = Fact::observe(
        meta,
        &Observation {
            descriptor: descriptor.clone(),
            descriptor_revision,
            session_revision,
            cursor_revision,
            observed: cursor.observed,
        },
    )?
    else {
        return Ok(None);
    };
    let key = fact.key()?;
    if let Some((bytes, revision)) = root.assignment(&key).await? {
        let saved: Fact = serde_json::from_slice(&bytes)?;
        saved.validate(meta)?;
        ensure!(saved.same_drop(&fact), "conflicting historical source DROP");
        return Ok(Some((saved, revision)));
    }
    // Descriptor writes precede the cursor. Binding all three records makes
    // this historical fact durable only after that observation is complete.
    let bound = root
        .bind_assignments(&[
            (schema::session_key(&namespace), session_revision),
            (
                schema::descriptor_key(&namespace, descriptor.table_id),
                descriptor_revision,
            ),
            (cursor_key, cursor_revision),
            (key.clone(), 0),
        ])
        .await?;
    let revision = bound
        .assign(&key, serde_json::to_vec(&fact)?, &root.local_capture_id)
        .await?
        .epoch;
    Ok(Some((fact, revision)))
}
fn actors_namespace(meta: &Meta) -> Result<String> {
    super::super::discovery::feed(meta)
}

pub(crate) async fn prepare(
    root: &Authority,
    location: &Location,
    meta: &Meta,
    descriptor: &Descriptor,
    descriptor_revision: u64,
    session_revision: u64,
) -> Result<()> {
    if location.s3 || meta.capture["snapshot_done"] != true {
        return Ok(());
    }
    let Some((fact, fact_revision)) = fact(
        root,
        meta,
        descriptor,
        descriptor_revision,
        session_revision,
    )
    .await?
    else {
        return Ok(());
    };
    let namespace = actors_namespace(meta)?;
    let (plan, revision) = Plan::load(root, &namespace).await?;
    let Some(layout) = plan.tables.get(&descriptor.table_id) else {
        return Ok(());
    };
    let inventory = topology::inventory(root).await?;
    let client = actors::client(&root.tls)?;
    for replica in &layout.spans {
        let work = actors::Work::new(
            root,
            meta,
            &replica.capture,
            super::super::ranges::Shape {
                table: descriptor.table_id,
                replica: replica.id.clone(),
                span: Some(replica.span.clone()),
            },
            revision,
            "",
            actors::Kind::Writer,
        )
        .await?;
        let role = work.role()?;
        let Some((bytes, actor_revision)) = root.assignment(&role).await? else {
            continue;
        };
        if serde_json::from_slice::<actors::Work>(&bytes)? != work {
            continue;
        }
        if let Some(peer) = inventory.get(&replica.capture) {
            if super::closing::restore(root, location, &fact, &work, actor_revision, peer, &client)
                .await?
            {
                continue;
            }
        }
        let reports = inventory
            .get(&replica.capture)
            .and_then(|value| value["items"].as_array());
        let Some(report) = reports
            .into_iter()
            .flatten()
            .find(|report| report["role"] == role)
        else {
            continue;
        };
        let target = Target {
            work,
            revision: actor_revision,
            instance: report["instance"].as_u64().unwrap_or(0),
        };
        target.validate(&fact, meta)?;
        if !target.matches_report(report)? {
            continue;
        }
        let command = Command {
            fact_key: fact.key()?,
            fact_revision,
            target,
            uri: location.uri.clone(),
        };
        let key = command.key()?;
        let old = root.assignment(&key).await?;
        let bound = root
            .bind_assignments(&[
                (command.fact_key.clone(), fact_revision),
                (layout::key(&namespace), revision),
                (role, actor_revision),
                (key.clone(), old.as_ref().map_or(0, |(_, r)| *r)),
            ])
            .await?;
        let bytes = serde_json::to_vec(&command)?;
        let revision = match old {
            Some((saved, revision)) if saved == bytes => revision,
            _ => bound.assign(&key, bytes, &replica.capture).await?.epoch,
        };
        let response = crate::messaging::command_small(
            client
                .post(root.tls.uri(&command.target.work.address, PATH))
                .timeout(Duration::from_secs(5))
                .json(&Envelope { key, revision }),
            root,
            &replica.capture,
            "redo/retirement/admit",
        )
        .await?;
        ensure!(
            response.status().is_success(),
            "redo Remove admission rejected"
        );
        let accepted: Value = response.json()?;
        ensure!(
            accepted["instance"].as_u64() == Some(command.target.instance)
                && matches!(
                    accepted["state"].as_str(),
                    Some(
                        "waiting_coverage" | "draining_source" | "covered" | "coverage_unavailable"
                    )
                ),
            "redo Remove admission did not retain the target instance"
        );
    }
    Ok(())
}
