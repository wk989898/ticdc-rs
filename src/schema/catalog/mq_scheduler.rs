//! MQ Source layout changes belong to the owner of the durable delivery prefix.
//! Measured raw bytes are accepted only after their entire MQ window commits;
//! Source receive frontiers and public inventory counts never authorize progress.
use super::{Catalog, Config, Pd};
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    codec::Table,
    pipeline::Pipeline,
    source::{
        adaptive::{self, Status},
        layout::{Plan, Replica},
    },
};
use anyhow::Result;
#[cfg(test)]
use prost::Message;
use std::{sync::Arc, time::Instant};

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
        self.last_commit_checkpoint
            .is_none_or(|previous| checkpoint > previous)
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
        pipeline
            .store
            .visit_sizes(pipeline.checkpoint, end, |key, size| {
                self.measure_key(&mut result, key, size);
            })?;
        Ok(Some(result))
    }

    #[cfg(test)]
    fn measure_row(&self, measured: &mut Measurement, row: &crate::cdcpb::event::Row) {
        self.measure_key(measured, &row.key, row.encoded_len() as u64);
    }

    fn measure_key(&self, measured: &mut Measurement, key: &[u8], size: u64) {
        let Some(physical) = Table::record_table_id(key) else {
            return;
        };
        let Some(ranges) = self.ranges.get(&physical) else {
            return;
        };
        let key = crate::codec::comparable(key);
        let index = ranges.partition_point(|range| range.replica.span.end <= key);
        if let Some(range) = ranges
            .get(index)
            .filter(|range| range.replica.span.start <= key && key < range.replica.span.end)
        {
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
    ) -> Result<bool> {
        let Some(spec) = config.region_split.as_ref().filter(|_| config.mq.is_some()) else {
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
        let captures = authority
            .schedulable_captures(config.connect_pd().await?.cluster_id)
            .await?;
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
            || admission
                .authority
                .schedulable_captures(config.connect_pd().await?.cluster_id)
                .await?
                != captures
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
mod tests {
    use super::*;
    use crate::source::{layout::Layout, Span};

    #[test]
    fn adaptive_mq_layout_waits_for_new_acknowledged_delivery_prefix() {
        let mut scheduler = Scheduler::default();
        assert!(scheduler.advanced_since_layout(20));
        scheduler.last_commit_checkpoint = Some(20);
        assert!(!scheduler.advanced_since_layout(19));
        assert!(!scheduler.advanced_since_layout(20));
        assert!(scheduler.advanced_since_layout(21));
    }

    fn table() -> Arc<Table> {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        Arc::new(Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap())
    }
    fn row(table: &Table, handle: i64) -> crate::cdcpb::event::Row {
        let mut key = table.prefix.clone();
        key.extend_from_slice(&handle.to_be_bytes());
        crate::cdcpb::event::Row {
            key,
            value: vec![1, 2, 3],
            ..Default::default()
        }
    }
    fn plan(table: &Table) -> Plan {
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&row(table, 10).key);
        Plan {
            tables: BTreeMap::from([(
                table.id,
                Layout {
                    physical: table.physical.clone(),
                    spans: vec![
                        Replica {
                            id: "left".into(),
                            capture: "a".into(),
                            span: Span {
                                table_id: table.physical[0],
                                start,
                                end: middle.clone(),
                            },
                        },
                        Replica {
                            id: "right".into(),
                            capture: "b".into(),
                            span: Span {
                                table_id: table.physical[0],
                                start: middle,
                                end,
                            },
                        },
                    ],
                },
            )]),
            ..Default::default()
        }
    }
    #[test]
    fn mq_default_balance_gate_preserves_a_manual_whole_layout_until_enabled() {
        let table = table();
        let initial = plan(&table);
        let regions = initial.tables[&table.id]
            .spans
            .iter()
            .map(|replica| replica.span.clone())
            .collect::<Vec<_>>();
        let mut whole = initial.clone();
        let layout = whole.tables.get_mut(&table.id).unwrap();
        layout.spans = vec![Replica {
            id: "whole".into(),
            capture: "a".into(),
            span: Span {
                table_id: table.physical[0],
                start: regions[0].start.clone(),
                end: regions.last().unwrap().end.clone(),
            },
        }];
        let spec = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let now = 100_000 << 18;
        let statuses = [Status {
            table: table.id,
            replica: "whole".into(),
            checkpoint: now,
            bytes: 0,
            working: true,
        }];
        let captures = [("a".into(), String::new()), ("b".into(), String::new())];
        let (signal, gate) = crate::source::default_balance::Gate::channel();
        for enabled in [false, true] {
            signal.send_replace(enabled);
            let mut scheduler = Scheduler::with_default_balance(Some(gate.clone()));
            scheduler
                .adaptive
                .regions
                .insert(table.physical[0], regions.clone());
            let next = scheduler
                .adaptive
                .plan(&spec, &whole, &statuses, &captures, now)
                .unwrap();
            assert_eq!(next.is_some(), enabled);
            if let Some(next) = next {
                next.tables[&table.id].validate(&table).unwrap();
                assert!(next.tables[&table.id].spans.len() > 1);
            }
        }
    }

    #[tokio::test]
    async fn measurement_projects_logical_sizes_within_the_pending_window() -> Result<()> {
        let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut pipeline =
            Pipeline::new([], 10, "sizes", &root, Default::default(), Arc::default()).await?;
        let table = table();
        let mut scheduler = Scheduler::default();
        scheduler.install(&plan(&table), 7, std::slice::from_ref(&table))?;
        let mut large = row(&table, 9);
        large.value = vec![7; 128 << 10];
        for ts in [10, 11, 12] {
            large.commit_ts = ts;
            pipeline.store.committed(&large).await?;
        }
        let measured = scheduler.measure(&mut pipeline, 11).await?.unwrap();
        assert_eq!(measured.bytes["left"], large.encoded_len() as u64);
        assert_eq!(scheduler.bytes["left"], 0);
        assert!(!pipeline
            .store
            .stats
            .telemetry
            .snapshot()
            .contains_key("sorter_read"));
        drop(pipeline);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn mq_scheduler_measures_half_open_ranges_only_after_delivery_and_fences_stale_samples() {
        let table = table();
        let mut scheduler = Scheduler::default();
        let plan = plan(&table);
        scheduler
            .install(&plan, 7, std::slice::from_ref(&table))
            .unwrap();
        let left = row(&table, 9);
        let right = row(&table, 10);
        let mut measured = Measurement {
            revision: 7,
            bytes: BTreeMap::new(),
        };
        scheduler.measure_row(&mut measured, &left);
        scheduler.measure_row(&mut measured, &right);
        assert_eq!(scheduler.bytes["left"], 0);
        assert_eq!(scheduler.bytes["right"], 0);
        assert_eq!(measured.bytes["left"], left.encoded_len() as u64);
        assert_eq!(measured.bytes["right"], right.encoded_len() as u64);
        scheduler.accept(Some(measured));
        assert_eq!(scheduler.bytes["left"], left.encoded_len() as u64);
        scheduler
            .install(&plan, 8, std::slice::from_ref(&table))
            .unwrap();
        scheduler.accept(Some(Measurement {
            revision: 7,
            bytes: BTreeMap::from([("left".into(), 1000)]),
        }));
        assert_eq!(scheduler.bytes["left"], left.encoded_len() as u64);
    }
    #[test]
    fn mq_scheduler_ignores_stale_layouts_and_accumulates_each_replica_without_overflow() {
        let table = table();
        let mut scheduler = Scheduler::default();
        let mut plan = plan(&table);
        let mut stale = table.as_ref().clone();
        stale.physical[0] += 1;
        scheduler.install(&plan, 1, &[Arc::new(stale)]).unwrap();
        assert!(scheduler.ranges.is_empty());
        assert!(scheduler.bytes.is_empty());

        plan.tables
            .insert(table.id + 1, plan.tables[&table.id].clone());
        scheduler
            .install(&plan, 2, std::slice::from_ref(&table))
            .unwrap();
        assert_eq!(scheduler.ranges[&table.physical[0]].len(), 2);
        let mut measured = Measurement {
            revision: 2,
            bytes: BTreeMap::from([("right".into(), u64::MAX - 1)]),
        };
        let left = row(&table, 9);
        scheduler.measure_row(&mut measured, &left);
        scheduler.measure_row(&mut measured, &left);
        scheduler.measure_row(&mut measured, &row(&table, 10));
        scheduler.accept(Some(measured));
        assert_eq!(scheduler.bytes["left"], 2 * left.encoded_len() as u64);
        assert_eq!(scheduler.bytes["right"], u64::MAX);
    }

    #[test]
    fn mq_scheduler_rejects_layout_gaps_without_replacing_the_accepted_projection() {
        let table = table();
        let mut scheduler = Scheduler::default();
        let mut plan = plan(&table);
        scheduler
            .install(&plan, 7, std::slice::from_ref(&table))
            .unwrap();
        let accepted = scheduler.bytes.clone();
        plan.tables.get_mut(&table.id).unwrap().spans.remove(0);
        assert!(scheduler
            .install(&plan, 8, std::slice::from_ref(&table))
            .is_err());
        assert_eq!(scheduler.revision, 7);
        assert_eq!(scheduler.ranges[&table.physical[0]].len(), 2);
        assert_eq!(scheduler.bytes, accepted);
        scheduler.accept(Some(Measurement {
            revision: 8,
            bytes: BTreeMap::from([("left".into(), 1000)]),
        }));
        assert_eq!(scheduler.bytes, accepted);
    }
}
