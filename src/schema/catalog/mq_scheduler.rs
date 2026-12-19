//! MQ Source layout changes belong to the owner of the durable delivery prefix.
//! Measured raw bytes are accepted only after their entire MQ window commits;
//! Source receive frontiers and public inventory counts never authorize progress.
use super::{Catalog, Config, Pd};
use crate::{
    codec::Table,
    pipeline::Pipeline,
    source::{
        adaptive::{self, Status},
        layout::{Plan, Replica},
    },
};
use anyhow::Result;
use prost::Message;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Instant,
};

struct Range {
    table: i64,
    replica: Replica,
}

#[derive(Default)]
pub(super) struct Scheduler {
    adaptive: adaptive::Scheduler,
    checked: Option<Instant>,
    last_commit_checkpoint: Option<u64>,
    revision: u64,
    // These bounds attribute statistics only. Each planning tick reloads the
    // authoritative layout; a cached bound cannot authorize a topology write.
    ranges: BTreeMap<i64, Vec<Range>>,
    bytes: BTreeMap<String, u64>,
}

pub(super) struct Measurement {
    revision: u64,
    bytes: BTreeMap<String, u64>,
}

impl Scheduler {
    pub(super) fn with_default_balance(gate: Option<crate::source::default_balance::Gate>) -> Self {
        Self {
            adaptive: adaptive::Scheduler::with_default_balance(gate),
            ..Default::default()
        }
    }
    fn advanced_since_layout(&self, checkpoint: u64) -> bool {
        self.last_commit_checkpoint.is_none_or(|previous| checkpoint > previous)
    }

    pub(super) async fn measure(
        &self,
        pipeline: &mut Pipeline,
        end: u64,
    ) -> Result<Option<Measurement>> {
        if self.ranges.is_empty() || end <= pipeline.checkpoint {
            return Ok(None);
        }
        let mut result = Measurement {
            revision: self.revision,
            bytes: BTreeMap::new(),
        };
        let mut after = pipeline.checkpoint;
        while let Some(ts) = pipeline.store.next_stamp(after, end).await? {
            let mut cursor = Vec::new();
            loop {
                let rows = pipeline.store.batch(ts, &cursor, None).await?;
                if rows.is_empty() {
                    break;
                }
                cursor.clone_from(&rows.last().unwrap().key);
                for row in rows {
                    self.measure_row(&mut result, &row);
                }
            }
            after = ts;
        }
        Ok(Some(result))
    }

    fn measure_row(&self, measured: &mut Measurement, row: &crate::cdcpb::event::Row) {
        if row.key.len() < 11 || row.key[0] != b't' || &row.key[9..11] != b"_r" {
            return;
        }
        let physical = (u64::from_be_bytes(row.key[1..9].try_into().unwrap()) ^ (1 << 63)) as i64;
        let Some(ranges) = self.ranges.get(&physical) else {
            return;
        };
        let key = crate::codec::comparable(&row.key);
        let index = ranges.partition_point(|range| range.replica.span.end <= key);
        if let Some(range) = ranges
            .get(index)
            .filter(|range| range.replica.span.start <= key && key < range.replica.span.end)
        {
            let size = row.encoded_len() as u64;
            if let Some(bytes) = measured.bytes.get_mut(&range.replica.id) {
                *bytes = bytes.saturating_add(size);
            } else {
                measured.bytes.insert(range.replica.id.clone(), size);
            }
        }
    }

    pub(super) fn accept(&mut self, measured: Option<Measurement>) {
        let Some(measured) = measured.filter(|sample| sample.revision == self.revision) else {
            return;
        };
        for (id, count) in measured.bytes {
            if let Some(total) = self.bytes.get_mut(&id) {
                *total = total.saturating_add(count);
            }
        }
    }

    fn install(&mut self, plan: &Plan, revision: u64, tables: &[Arc<Table>]) -> Result<()> {
        let mut ranges = BTreeMap::<i64, Vec<Range>>::new();
        let mut bytes = BTreeMap::new();
        for table in tables.iter().filter(|table| table.present()) {
            let Some(layout) = plan.layout(table) else {
                continue;
            };
            layout.validate(table)?;
            for replica in &layout.spans {
                bytes.insert(
                    replica.id.clone(),
                    self.bytes.get(&replica.id).copied().unwrap_or(0),
                );
                ranges
                    .entry(replica.span.table_id)
                    .or_default()
                    .push(Range {
                        table: table.id,
                        replica: replica.clone(),
                    });
            }
        }
        for physical in ranges.values_mut() {
            physical.sort_unstable_by(|a, b| a.replica.span.start.cmp(&b.replica.span.start));
        }
        self.ranges = ranges;
        self.bytes = bytes;
        self.revision = revision;
        Ok(())
    }

    pub(super) async fn tick(
        &mut self,
        config: &Config,
        feed: &str,
        catalog: &Catalog,
        checkpoint: u64,
        pd: &mut Pd,
        observed_layout: Option<u64>,
        allow: bool,
    ) -> Result<bool> {
        let Some(spec) = config
            .region_split
            .as_ref()
            .filter(|_| config.mq.is_some() && allow)
        else {
            return Ok(false);
        };
        // A layout change rebuilds the feed-wide ordered Source stream.
        // Never repeatedly invalidate it at the same acknowledged prefix.
        if !self.advanced_since_layout(checkpoint) {
            return Ok(false);
        }
        if self
            .checked
            .is_some_and(|at| at.elapsed() < adaptive::PERIOD)
        {
            return Ok(false);
        }
        self.checked = Some(Instant::now());
        let Some(authority) = config.authority.as_ref() else {
            return Ok(false);
        };
        authority.check().await?;
        let captures = authority.schedulable_captures(config.connect_pd().await?.cluster_id).await?;
        let (plan, revision) = Plan::load(authority, feed).await?;
        if observed_layout != Some(revision) {
            return Ok(false);
        }
        let tables = catalog.shared_tables()?;
        self.install(&plan, revision, &tables)?;
        if self.ranges.is_empty() || captures.is_empty() {
            return Ok(false);
        }
        // Eligibility parses the schema. Check each logical table once and
        // keep the physical range order used by adaptive planning.
        let mut eligible = BTreeSet::new();
        for table in &tables {
            if table.present()
                && plan.layout(table).is_some()
                && crate::source::regions::splittable(table, Some(spec))?
            {
                eligible.insert(table.id);
            }
        }
        let mut statuses = Vec::new();
        for range in self.ranges.values().flatten() {
            if eligible.contains(&range.table) {
                statuses.push(Status {
                    table: range.table,
                    replica: range.replica.id.clone(),
                    // MQ delivery commits a complete global prefix, unlike
                    // SQL's independently acknowledged range lanes.
                    checkpoint,
                    bytes: self.bytes[&range.replica.id],
                    working: captures.iter().any(|(id, _)| id == &range.replica.capture),
                });
            }
        }
        self.adaptive.refresh(pd, &plan, spec).await?;
        let (physical, logical) = pd.tso().await?;
        let Some(next) = self.adaptive.plan(
            spec,
            &plan,
            &statuses,
            &captures,
            (physical as u64) << 18 | logical as u64,
        )?
        else {
            return Ok(false);
        };
        let key = crate::source::layout::key(feed);
        let Some(admission) = authority.try_admit(&key).await? else {
            return Ok(false);
        };
        if Plan::load(&admission.authority, feed).await?.1 != revision
            || admission.authority.schedulable_captures(config.connect_pd().await?.cluster_id).await? != captures
            || crate::dispatcher::topology::waiting(&admission.authority, feed).await?
        {
            return Ok(false);
        }
        for table in &tables {
            if let Some(layout) = next.tables.get(&table.id) {
                layout.validate(table)?;
            }
        }
        let updated = next.commit(&admission.authority, feed, revision).await?;
        self.install(&next, updated, &tables)?;
        self.last_commit_checkpoint = Some(checkpoint);
        log::info!("MQ adaptive Source layout committed feed={feed} checkpoint={checkpoint} previous_revision={revision} revision={updated}");
        Ok(true)
    }
}

#[cfg(test)]
#[path = "mq_scheduler/tests.rs"]
mod tests;
