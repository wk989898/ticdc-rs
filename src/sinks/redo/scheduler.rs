//! Bootstrap and reconcile native redo layouts at durable capture/replay
//! boundaries. Source and SQL placements remain independently movable.
use super::{
    actors::{self, Kind, Work},
    archive::Meta,
    ranges::Shape,
};
use crate::{
    catalog::Catalog,
    presence::Authority,
    source::{
        layout::{Layout, Plan, Replica},
        regions::Split,
        Span,
    },
    worker::Config,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Spec {
    pub threshold: usize,
    pub per_span: usize,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub write_threshold: usize,
    #[serde(default = "check_splittable")]
    pub check_splittable: bool,
    #[serde(
        default,
        skip_serializing_if = "crate::source::regions::Tuning::is_default"
    )]
    pub tuning: crate::source::regions::Tuning,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub regions: std::collections::BTreeMap<i64, Vec<Span>>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub weights: std::collections::BTreeMap<i64, Vec<u64>>,
    #[serde(default)]
    pub written_at: u64,
    #[serde(
        default = "default_move_batch_size",
        skip_serializing_if = "is_default_move_batch_size"
    )]
    pub move_batch_size: usize,
}
fn default_move_batch_size() -> usize {
    1024
}
fn is_default_move_batch_size(value: &usize) -> bool {
    *value == default_move_batch_size()
}
fn is_zero(value: &usize) -> bool {
    *value == 0
}
fn check_splittable() -> bool {
    true
}
impl From<&Split> for Spec {
    fn from(s: &Split) -> Self {
        Self {
            threshold: s.threshold,
            per_span: s.per_span,
            write_threshold: s.write_threshold,
            check_splittable: s.check_splittable,
            tuning: s.tuning.clone(),
            regions: Default::default(),
            weights: Default::default(),
            written_at: 0,
            move_batch_size: default_move_batch_size(),
        }
    }
}
impl Spec {
    pub(super) fn for_config(config: &Config) -> Option<Self> {
        let mut spec: Self = config.region_split.as_ref().map(Into::into).or_else(|| {
            config.redo_table_scheduling.then_some(Self {
                threshold: 0,
                per_span: 1,
                write_threshold: 0,
                check_splittable: true,
                tuning: Default::default(),
                regions: Default::default(),
                weights: Default::default(),
                written_at: 0,
                move_batch_size: default_move_batch_size(),
            })
        })?;
        spec.move_batch_size = config.balance_move_batch_size;
        Some(spec)
    }
}

struct Members {
    key: String,
    ids: Vec<String>,
    changed: bool,
}
impl Members {
    async fn load(
        authority: &Authority,
        feed: &str,
        captures: &[(String, String)],
    ) -> Result<Self> {
        let key = format!("{feed}/redo-scheduler-members");
        let ids = captures
            .iter()
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let saved = authority
            .assignment(&key)
            .await?
            .map(|(bytes, _)| serde_json::from_slice::<Vec<String>>(&bytes))
            .transpose()?;
        Ok(Self {
            changed: saved.as_ref() != Some(&ids),
            key,
            ids,
        })
    }
    fn balance(&self, plan: &mut Plan) {
        if !self.changed {
            return;
        }
        // Whole physical ranges belong to the periodic default scheduler.
        // Membership reconciliation must not bypass its stop or batch budget.
        let mut groups = std::collections::BTreeMap::new();
        for (table, layout) in &plan.tables {
            for replica in &layout.spans {
                *groups
                    .entry((*table, replica.span.table_id))
                    .or_insert(0usize) += 1;
            }
        }
        let mut loads = vec![0usize; self.ids.len()];
        for (table, replica) in plan
            .tables
            .iter()
            .flat_map(|(table, layout)| layout.spans.iter().map(move |r| (table, r)))
        {
            if groups[&(*table, replica.span.table_id)] == 1 {
                continue;
            }
            if let Some(i) = self.ids.iter().position(|id| *id == replica.capture) {
                loads[i] += 1;
            }
        }
        for (table, replica) in plan
            .tables
            .iter_mut()
            .flat_map(|(table, layout)| layout.spans.iter_mut().map(move |r| (*table, r)))
        {
            if groups[&(table, replica.span.table_id)] == 1 {
                continue;
            }
            let Some(old) = self.ids.iter().position(|id| *id == replica.capture) else {
                continue;
            };
            let target = (0..self.ids.len()).min_by_key(|i| (loads[*i], *i)).unwrap();
            if loads[old] <= loads[target] + 1 {
                continue;
            }
            loads[old] -= 1;
            loads[target] += 1;
            replica.capture = self.ids[target].clone();
        }
    }
    async fn publish(self, authority: &Authority) -> Result<()> {
        if self.changed {
            authority
                .assign(
                    &self.key,
                    serde_json::to_vec(&self.ids)?,
                    &authority.capture_id,
                )
                .await?;
        }
        Ok(())
    }
}
pub(super) fn default_count(
    tables: &[crate::codec::Table],
    plan: &Plan,
    statuses: &[crate::source::adaptive::Status],
    captures: &[(String, String)],
    limit: usize,
    enabled: bool,
) -> Result<Option<Plan>> {
    if !enabled {
        return Ok(None);
    }
    if tables
        .iter()
        .filter(|t| t.present())
        .any(|t| plan.layout(t).is_none())
    {
        return Ok(None);
    }
    let defaults = std::collections::BTreeMap::new();
    let replicas = crate::span_sink::balance::members(tables, plan, &defaults)?;
    if replicas.iter().any(|(table, r)| {
        !statuses
            .iter()
            .any(|s| s.working && s.table == *table && s.replica == r.id)
    }) {
        return Ok(None);
    }
    crate::span_sink::balance::plan(tables, plan, &defaults, captures, limit)
}
pub(super) async fn source(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    meta: &Meta,
) -> Result<bool> {
    let Some(authority) = &config.authority else {
        return Ok(false);
    };
    if config.region_split.is_none() && !config.redo_table_scheduling {
        return Ok(false);
    }
    if super::topology::waiting(authority, feed).await? {
        return Ok(true);
    }
    let tables = catalog.tables()?;
    let captures = authority
        .schedulable_captures(super::apply::source_cluster(meta)?)
        .await?;
    ensure!(!captures.is_empty(), "redo scheduler has no live capture");
    let members = Members::load(authority, feed, &captures).await?;
    let (mut plan, revision) = Plan::load(authority, feed).await?;
    let original = plan.clone();
    let mut discovered = Vec::new();
    let mut incomplete = false;
    let mut staged = false;
    plan.tables.retain(|id, l| {
        tables
            .iter()
            .any(|t| t.id == *id && t.present() && t.physical == l.physical)
    });
    let mut pd = None;
    let mut load = vec![0; captures.len()];
    for replica in plan.tables.values().flat_map(|l| &l.spans) {
        if let Some(i) = captures.iter().position(|(id, _)| *id == replica.capture) {
            load[i] += 1;
        }
    }
    for table in tables.iter().filter(|t| t.present()) {
        if plan.tables.contains_key(&table.id) {
            continue;
        }
        // Each adopted layout adds an ownership comparison. Commit bounded
        // groups and reconcile again before opening capture subscriptions.
        if discovered.len() == 32 {
            incomplete = true;
            break;
        }
        if let Some((layout, binding)) = super::discovery::planned(authority, meta, table).await? {
            for replica in &layout.spans {
                if let Some(index) = captures
                    .iter()
                    .position(|(capture, _)| *capture == replica.capture)
                {
                    load[index] += 1;
                }
            }
            discovered.push(binding);
            plan.tables.insert(table.id, layout);
            continue;
        }
        let mut spans = Vec::new();
        let split = config.region_split.as_ref();
        let split = if split.is_some() && crate::source::regions::splittable(table, split)? {
            split
        } else {
            None
        };
        for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
            let whole = Span {
                table_id: *id,
                start,
                end,
            };
            let selected = if let Some(spec) = split {
                let pd = match &mut pd {
                    Some(pd) => pd,
                    None => pd.insert(config.source_pd().await?),
                };
                spec.split(pd, &whole).await?
            } else {
                vec![whole]
            };
            for span in selected {
                let i = (0..captures.len()).min_by_key(|i| (load[*i], *i)).unwrap();
                load[i] += 1;
                spans.push(Replica {
                    id: uuid::Uuid::new_v4().to_string(),
                    capture: captures[i].0.clone(),
                    span,
                });
            }
        }
        let layout = Layout {
            physical: table.physical.clone(),
            spans,
        };
        layout.validate(table)?;
        plan.tables.insert(table.id, layout);
    }
    plan.active(&tables.iter().collect::<Vec<_>>(), &captures)?;
    if authority
        .drain_target(super::apply::source_cluster(meta)?)
        .await?
        .target
        .is_none()
    {
        members.balance(&mut plan);
    }
    if plan != original {
        if original.tables.is_empty() {
            log::info!("redo initial source layout ready feed={feed}");
            let _ = crate::failpoints::value("ticdc-rs/redo/BeforeInitialLayoutCommit").await;
        }
        // Region discovery and its test gate do not own API admission. Only
        // the short metadata decision serializes with topology requests.
        // Admission has its own temporary epoch. Source compatibility is
        // scoped to the durable maintainer epoch, not this lease revision.
        let parent_epoch = authority.epoch;
        let admission = authority.admit(&crate::source::layout::key(feed)).await?;
        let authority = if discovered.is_empty() {
            admission.authority.clone()
        } else {
            admission.authority.bind_assignments(&discovered).await?
        };
        let authority = &authority;
        if super::topology::waiting(authority, feed).await? {
            return Ok(true);
        }
        let retiring = original.tables.iter().any(|(table, old)| {
            old.spans.iter().any(|replica| {
                !plan
                    .tables
                    .get(table)
                    .is_some_and(|layout| layout.spans.contains(replica))
            })
        });
        if retiring && super::apply::session_feed(meta).is_ok() {
            super::topology::stage(authority, meta, &plan, revision, "reconcile").await?;
            staged = true;
        } else if config.redo_table_scheduling
            && config.region_split.is_none()
            && plan.strictly_adds(&original)
        {
            plan.commit_redo_create(authority, feed, &original, revision, parent_epoch)
                .await?;
        } else {
            plan.commit(authority, feed, revision).await?;
        }
    }
    members.publish(authority).await?;
    Ok(staged || incomplete)
}
pub(super) async fn replay(meta: &Meta, authority: &Authority, downstream: &str) -> Result<()> {
    let Some(spec) = meta.capture.get("scheduler").filter(|v| !v.is_null()) else {
        return Ok(());
    };
    let spec: Spec = serde_json::from_value(spec.clone())?;
    ensure!(spec.per_span > 0, "invalid redo scheduling spec");
    let owner = super::apply::session_feed(meta)?;
    let namespace = super::ranges::feed(owner, &meta.id);
    let catalog: Catalog = serde_json::from_value(meta.capture["catalog"].clone())?;
    let tables = catalog.tables()?;
    let (source, _) = Plan::load(
        authority,
        &format!("{}:redo:{}", super::apply::source_cluster(meta)?, meta.id),
    )
    .await?;
    let (mut plan, mut revision) = Plan::load(authority, &namespace).await?;
    let original = plan.clone();
    plan.tables.retain(|id, l| {
        tables
            .iter()
            .any(|t| t.present() && t.id == *id && t.physical == l.physical)
    });
    for table in tables.iter().filter(|t| t.present()) {
        if plan.tables.contains_key(&table.id) {
            continue;
        }
        let layout = source
            .tables
            .get(&table.id)
            .filter(|l| l.physical == table.physical)
            .context("redo source layout is still initializing")?
            .clone();
        layout.validate(table)?;
        plan.tables.insert(table.id, layout);
    }
    let captures = authority
        .schedulable_captures(super::apply::source_cluster(meta)?)
        .await?;
    let members = Members::load(authority, &namespace, &captures).await?;
    plan.active(&tables.iter().collect::<Vec<_>>(), &captures)?;
    if authority
        .drain_target(super::apply::source_cluster(meta)?)
        .await?
        .target
        .is_none()
    {
        members.balance(&mut plan);
    }
    if original != plan {
        revision = plan.commit(authority, &namespace, revision).await?;
    }
    members.publish(authority).await?;
    for (table, layout) in &plan.tables {
        for replica in &layout.spans {
            let work = Work::new(
                authority,
                meta,
                &replica.capture,
                Shape {
                    table: *table,
                    replica: replica.id.clone(),
                    span: Some(replica.span.clone()),
                },
                revision,
                downstream,
                Kind::Replay,
            )
            .await?;
            actors::assign(authority, &work).await?;
        }
    }
    Ok(())
}

pub(super) async fn adaptive_replay(
    meta: &Meta,
    authority: &Authority,
    down: &mut sqlx::MySqlConnection,
    downstream: &str,
    checkpoint: u64,
    scheduler: &mut crate::source::adaptive::Scheduler,
) -> Result<()> {
    if !scheduler.due() {
        return Ok(());
    }
    let Some(spec) = meta.capture.get("scheduler").filter(|v| !v.is_null()) else {
        return Ok(());
    };
    let spec: Spec = serde_json::from_value(spec.clone())?;
    ensure!(
        spec.move_batch_size > 0,
        "invalid redo default balance batch"
    );
    let split = Split {
        tuning: spec.tuning,
        threshold: spec.threshold,
        per_span: spec.per_span,
        write_threshold: spec.write_threshold,
        check_splittable: spec.check_splittable,
    };
    scheduler.regions = spec.regions;
    scheduler.weights = spec.weights;
    scheduler.written_at = spec.written_at;
    let owner = super::apply::session_feed(meta)?;
    let feed = super::ranges::feed(owner, &meta.id);
    let (plan, revision) = Plan::load(authority, &feed).await?;
    let drain = authority
        .drain_target(super::apply::source_cluster(meta)?)
        .await?;
    if drain.target.is_some() {
        return Ok(());
    }
    let captures = authority.captures().await?;
    let catalog: Catalog = serde_json::from_value(meta.capture["catalog"].clone())?;
    let tables = catalog.tables()?;
    let allowed = tables
        .iter()
        .filter_map(
            |t| match crate::source::regions::splittable(t, Some(&split)) {
                Ok(true) => Some(Ok(t.id)),
                Ok(false) => None,
                Err(error) => Some(Err(error)),
            },
        )
        .collect::<Result<std::collections::BTreeSet<_>>>()?;
    let client = authority
        .tls
        .http()
        .timeout(std::time::Duration::from_secs(5))
        .build()?;
    let mut statuses = Vec::new();
    for (capture, address) in &captures {
        let value: serde_json::Value = client
            .get(authority.tls.uri(address, "/api/rust/redo/dispatchers"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        ensure!(
            value["capture_id"] == *capture,
            "redo SQL inventory capture changed"
        );
        for item in value["items"].as_array().into_iter().flatten() {
            if item["namespace"] != feed
                || item["kind"] != "replay"
                || item["layout_revision"].as_u64() != Some(revision)
                || item["parent_epoch"].as_u64() != Some(authority.epoch)
            {
                continue;
            }
            let Some(table) = item["shape"]["table"].as_i64() else {
                continue;
            };
            let Some(replica) = item["shape"]["replica"].as_str() else {
                continue;
            };
            statuses.push(crate::source::adaptive::Status {
                table,
                replica: replica.into(),
                checkpoint: checkpoint.max(item["checkpoint"].as_u64().unwrap_or(0)),
                bytes: item["bytes"].as_u64().unwrap_or(0),
                working: true,
            });
        }
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as u64;
    let default_tick = scheduler.default_due();
    let count = default_count(
        &tables,
        &plan,
        &statuses,
        &captures,
        spec.move_batch_size,
        default_tick,
    )?;
    statuses.retain(|s| allowed.contains(&s.table));
    let next = scheduler
        .plan(&split, &plan, &statuses, &captures, now << 18)?
        .or(count);
    if let Some(next) = next {
        for table in catalog.tables()? {
            if let Some(layout) = next.tables.get(&table.id) {
                layout.validate(&table)?;
            }
        }
        let Some(admission) = authority
            .try_admit(&crate::source::layout::key(&feed))
            .await?
        else {
            return Ok(());
        };
        if Plan::load(&admission.authority, &feed).await?.1 != revision {
            return Ok(());
        }
        // once_scheduled owns the archive SQL root lock, and all range phases
        // through this checkpoint have returned. Burn old range assignments
        // before publishing the new geometry; delayed RPCs cannot re-enter.
        super::managed::fence_ranges(down, authority, owner, super::apply::source_cluster(meta)?)
            .await?;
        next.commit(&admission.authority, &feed, revision).await?;
        replay(meta, authority, downstream).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_recovery_and_periodic_default_counts_keep_separate_groups() {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut table =
            crate::codec::Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        table.physical = vec![100, 101, 102, 200];
        let mut layout = Layout {
            physical: table.physical.clone(),
            spans: table
                .physical
                .iter()
                .copied()
                .zip(table.spans())
                .map(|(id, (start, end))| Replica {
                    id: id.to_string(),
                    capture: "a".into(),
                    span: Span {
                        table_id: id,
                        start,
                        end,
                    },
                })
                .collect(),
        };
        let mut right = layout.spans.last().unwrap().clone();
        let mut encoded = right.span.start.as_slice();
        let mut prefix = crate::codec::uncomparable(&mut encoded).unwrap();
        prefix.push(5);
        let middle = crate::codec::comparable(&prefix);
        layout.spans.last_mut().unwrap().span.end = middle.clone();
        right.id = "right".into();
        right.span.start = middle;
        layout.spans.push(right);
        layout.validate(&table).unwrap();
        let original = layout.clone();
        let mut plan = Plan {
            tables: std::collections::BTreeMap::from([(table.id, layout)]),
            ..Default::default()
        };
        let members = Members {
            key: "test".into(),
            ids: vec!["a".into(), "b".into()],
            changed: true,
        };
        members.balance(&mut plan);
        let layout = &plan.tables[&table.id];
        assert!(layout
            .spans
            .iter()
            .filter(|r| r.span.table_id != 200)
            .all(|r| r.capture == "a"));
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == 200 && r.capture == "a")
                .count(),
            1
        );
        let statuses = layout
            .spans
            .iter()
            .map(|r| crate::source::adaptive::Status {
                table: table.id,
                replica: r.id.clone(),
                checkpoint: 1,
                bytes: 0,
                working: true,
            })
            .collect::<Vec<_>>();
        let captures = vec![("a".into(), String::new()), ("b".into(), String::new())];
        let (signal, gate) = crate::source::default_balance::Gate::channel();
        let mut scheduler = crate::source::adaptive::Scheduler::with_default_balance(Some(gate));
        assert!(default_count(
            std::slice::from_ref(&table),
            &plan,
            &statuses,
            &captures,
            1,
            scheduler.default_due()
        )
        .unwrap()
        .is_none());
        signal.send_replace(true);
        let next = default_count(
            std::slice::from_ref(&table),
            &plan,
            &statuses,
            &captures,
            1,
            scheduler.default_due(),
        )
        .unwrap()
        .unwrap();
        assert!(default_count(
            std::slice::from_ref(&table),
            &plan,
            &statuses,
            &captures,
            1,
            scheduler.default_due()
        )
        .unwrap()
        .is_none());
        let layout = &next.tables[&table.id];
        layout.validate(&table).unwrap();
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id != 200 && r.capture == "b")
                .count(),
            1
        );
        for (before, after) in original.spans.iter().zip(&layout.spans) {
            assert_eq!(before.id, after.id);
            assert_eq!(before.span, after.span);
        }
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == 200)
                .cloned()
                .collect::<Vec<_>>(),
            plan.tables[&table.id]
                .spans
                .iter()
                .filter(|r| r.span.table_id == 200)
                .cloned()
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn redo_scheduler_preserves_force_split_and_checks_legacy_archives() {
        let legacy: Spec = serde_json::from_value(serde_json::json!({
            "threshold": 1, "per_span": 1
        }))
        .unwrap();
        assert!(legacy.check_splittable);
        assert_eq!(legacy.write_threshold, 0);
        assert_eq!(legacy.move_batch_size, 1024);
        assert!(serde_json::to_value(&legacy)
            .unwrap()
            .get("move_batch_size")
            .is_none());
        let configured: Spec = serde_json::from_value(
            serde_json::json!({"threshold":1,"per_span":1,"move_batch_size":1}),
        )
        .unwrap();
        assert_eq!(configured.move_batch_size, 1);
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let table =
            crate::codec::Table::from_value_mode(&fixture["tables"]["weak"], "src", "weak", true)
                .unwrap();
        for (check, write) in [
            (false, 0),
            (true, 0),
            (false, 10 * 1024 * 1024),
            (true, 10 * 1024 * 1024),
        ] {
            let source = Split {
                tuning: Default::default(),
                threshold: 1,
                per_span: 1,
                check_splittable: check,
                write_threshold: write,
            };
            let archived = serde_json::to_value(Spec::from(&source)).unwrap();
            assert_eq!(archived.get("write_threshold").is_some(), write > 0);
            let replay: Spec = serde_json::from_value(archived).unwrap();
            assert_eq!(replay.write_threshold, write);
            let restored = Split {
                tuning: replay.tuning,
                threshold: replay.threshold,
                per_span: replay.per_span,
                write_threshold: replay.write_threshold,
                check_splittable: replay.check_splittable,
            };
            assert_eq!(
                crate::source::regions::splittable(&table, Some(&restored)).unwrap(),
                !check
            );
        }
    }

    #[test]
    fn redo_scheduler_archive_retains_custom_tuning_and_reads_legacy_defaults() {
        let split = Split {
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
            tuning: crate::source::regions::Tuning {
                balance_score_threshold: 4,
                min_traffic_percentage: 0.5,
                max_traffic_percentage: 2.,
                region_count_refresh_interval: 7_000_000_000,
                scheduling_task_count_per_node: 3,
            },
        };
        let spec = Spec::from(&split);
        let mut archived = serde_json::to_value(&spec).unwrap();
        let replay: Spec = serde_json::from_value(archived.clone()).unwrap();
        assert_eq!(replay.tuning, split.tuning);
        archived.as_object_mut().unwrap().remove("tuning");
        let legacy: Spec = serde_json::from_value(archived.clone()).unwrap();
        assert!(legacy.tuning.is_default());
        assert_eq!(serde_json::to_value(&legacy).unwrap(), archived);
    }
}
