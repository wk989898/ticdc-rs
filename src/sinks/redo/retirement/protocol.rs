//! Historical source DROP evidence and the separate physical removal target.
//! Neither type proves that pre-DROP source rows have been durably drained.
use crate::{
    catalog::Catalog,
    codec::Table,
    dispatcher::schema::Descriptor,
    redo::{actors, archive::Meta},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone)]
pub(super) struct Observation {
    pub descriptor: Descriptor,
    pub descriptor_revision: u64,
    pub session_revision: u64,
    pub cursor_revision: u64,
    pub observed: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Fact {
    pub owner: String,
    pub archive: String,
    pub source: u64,
    pub schema: Value,
    pub after: u64,
    pub drop_ts: u64,
    pub descriptor_revision: u64,
    pub session_revision: u64,
    pub cursor_revision: u64,
}
impl Fact {
    pub fn same_drop(&self, next: &Self) -> bool {
        self.owner == next.owner
            && self.archive == next.archive
            && self.source == next.source
            && self.schema == next.schema
            && self.drop_ts == next.drop_ts
    }
    pub(super) fn observe(meta: &Meta, observation: &Observation) -> Result<Option<Self>> {
        let descriptor = &observation.descriptor;
        let source = super::super::apply::source_cluster(meta)?;
        ensure!(
            meta.valid()
                && descriptor.feed == super::super::discovery::feed(meta)?
                && descriptor.source == source
                && !descriptor.present
                && descriptor.observed_ts > meta.resolved
                && observation.observed >= descriptor.observed_ts
                && observation.descriptor_revision > 0
                && observation.session_revision > 0
                && observation.cursor_revision >= observation.descriptor_revision,
            "invalid source DROP observation"
        );
        // A future birth belongs to provisional Create cancellation. It is
        // not an existing canonical Writer from the published archive.
        if descriptor
            .discovered_ts
            .is_some_and(|ts| ts > meta.resolved)
        {
            return Ok(None);
        }
        let catalog: Catalog = serde_json::from_value(meta.capture["catalog"].clone())?;
        let Some(table) = catalog
            .tables()?
            .into_iter()
            .find(|table| table.id == descriptor.table_id && table.present())
        else {
            return Ok(None);
        };
        let observed = Table::from_value(&descriptor.table, "", "")?;
        if observed.id != table.id || observed.fingerprint != table.fingerprint {
            return Ok(None);
        }
        let fact = Self {
            owner: super::super::apply::session_feed(meta)?.into(),
            archive: meta.id.clone(),
            source,
            schema: serde_json::from_str(&table.fingerprint)?,
            after: meta.resolved,
            drop_ts: descriptor.observed_ts,
            descriptor_revision: observation.descriptor_revision,
            session_revision: observation.session_revision,
            cursor_revision: observation.cursor_revision,
        };
        fact.validate(meta)?;
        Ok(Some(fact))
    }
    pub fn validate(&self, meta: &Meta) -> Result<Table> {
        let table = Table::from_value(&self.schema, "", "")?;
        ensure!(
            meta.valid()
                && self.archive == meta.id
                && self.owner == super::super::apply::session_feed(meta)?
                && self.source == super::super::apply::source_cluster(meta)?
                && self.owner.starts_with(&format!("{}:managed:", self.source))
                && meta.base <= self.after
                && self.after <= meta.resolved
                && self.after < self.drop_ts
                && table.present()
                && table.id > 0
                && self.descriptor_revision > 0
                && self.session_revision > 0
                && self.cursor_revision > 0,
            "historical redo DROP belongs to a different archive lifecycle"
        );
        Ok(table)
    }
    pub fn key(&self) -> Result<String> {
        Ok(format!(
            "{}:redo:{}/retirement/fact/{}/{}",
            self.source,
            self.archive,
            Table::from_value(&self.schema, "", "")?.id,
            self.drop_ts
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Target {
    pub work: actors::Work,
    pub revision: u64,
    pub instance: u64,
}
impl Target {
    pub fn validate(&self, fact: &Fact, meta: &Meta) -> Result<()> {
        let table = fact.validate(meta)?;
        let work = &self.work;
        ensure!(
            work.kind == actors::Kind::Writer
                && work.discovery.is_none()
                && work.downstream.is_empty()
                && work.owner == fact.owner
                && work.archive == fact.archive
                && work.source == fact.source
                && work.owner.rsplit_once("/redo/").map(|(parent, _)| parent)
                    == Some(work.parent.as_str())
                && work.shape.table == table.id
                && work.parent_epoch > 0
                && work.coordinator_epoch > 0
                && work.coordinator_epoch <= work.parent_epoch
                && work.layout_revision > 0
                && self.instance > 0
                && self.instance <= self.revision,
            "redo retirement targets a different Writer incarnation"
        );
        uuid::Uuid::parse_str(&work.capture)?;
        work.shape
            .span
            .as_ref()
            .context("retiring Writer has no source range")?
            .validate(&[&table])
    }
    pub fn matches_report(&self, report: &Value) -> Result<bool> {
        Ok(report["kind"] == "writer"
            && report["state"] == "ready"
            && report["discovery"].is_null()
            && report["role"] == self.work.role()?
            && report["revision"].as_u64() == Some(self.revision)
            && report["instance"].as_u64() == Some(self.instance)
            && report["namespace"] == self.work.namespace()
            && report["capture"] == self.work.capture
            && report["parent_epoch"].as_u64() == Some(self.work.parent_epoch)
            && report["layout_revision"].as_u64() == Some(self.work.layout_revision)
            && report["shape"] == serde_json::to_value(&self.work.shape)?)
    }
    pub fn same_physical(&self, next: &Self) -> bool {
        self.instance == next.instance
            && self.work.kind == actors::Kind::Writer
            && next.work.kind == actors::Kind::Writer
            && self.work.discovery.is_none()
            && next.work.discovery.is_none()
            && self.work.downstream.is_empty()
            && next.work.downstream.is_empty()
            && self.work.owner == next.work.owner
            && self.work.archive == next.work.archive
            && self.work.source == next.work.source
            && self.work.parent == next.work.parent
            && self.work.capture == next.work.capture
            && self.work.shape == next.work.shape
    }
}

#[cfg(test)]
#[path = "protocol/tests.rs"]
pub(super) mod tests;
