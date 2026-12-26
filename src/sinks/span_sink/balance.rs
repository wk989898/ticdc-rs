//! Default-group physical span count balancing, owned by a feed maintainer.
use super::*;
use crate::{
    catalog::Catalog,
    dispatcher::Target,
    source::layout::{Layout, Plan, Replica},
    worker::Config,
};
use rand::seq::SliceRandom;
use sqlx::{Connection, Row};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle};

use crate::source::default_balance::{self, Gate, PERIOD};

pub(crate) struct Task {
    task: JoinHandle<()>,
    pub(crate) gate: Gate,
}
impl Drop for Task {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Task {
    pub(crate) fn start(
        config: Config,
        feed: String,
        source: u64,
        mut stop: watch::Receiver<bool>,
    ) -> Option<Self> {
        if !enabled(&config) || !feed.contains(":managed:") {
            return None;
        }
        let authority = config.authority.clone()?;
        let (signal, gate) = Gate::channel();
        let task = tokio::spawn(async move {
            let monitor = async {
                loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    authority.check().await?;
                }
                #[allow(unreachable_code)]
                Ok::<(), anyhow::Error>(())
            };
            let run = async {
                let mut timer =
                    tokio::time::interval_at(tokio::time::Instant::now() + PERIOD, PERIOD);
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    timer.tick().await;
                    signal.send_replace(false);
                    // An interrupted routing change is recovery, not balance.
                    if let Err(error) = crate::dispatcher::finish_move(&config, &feed, source).await
                    {
                        log::warn!("balance routing recovery feed={feed}: {error:#}");
                        continue;
                    }
                    // This future holds neither an API mutex nor SQL/gate
                    // admission. A paused scheduler cannot pause data or moves.
                    if !default_balance::evaluate(&signal, &feed).await {
                        continue;
                    }
                    if let Err(error) = tick(&config, &feed, source).await {
                        log::warn!("default count balance feed={feed}: {error:#}");
                    }
                }
            };
            tokio::select! {biased;
                _ = crate::presence::fenced(&mut stop) => {},
                _ = monitor => {},
                _ = run => {},
            }
        });
        Some(Self { task, gate })
    }
}

fn whole(table: &Table, capture: &str) -> Layout {
    Layout {
        physical: table.physical.clone(),
        spans: table
            .physical
            .iter()
            .zip(table.spans())
            .map(|(id, (start, end))| Replica {
                id: format!("table-{id}"),
                capture: capture.into(),
                span: Span {
                    table_id: *id,
                    start,
                    end,
                },
            })
            .collect(),
    }
}

pub(crate) fn members(
    tables: &[Table],
    plan: &Plan,
    defaults: &BTreeMap<i64, (Target, u64)>,
) -> Result<Vec<(i64, Replica)>> {
    let mut result = Vec::new();
    let mut seen = BTreeSet::new();
    for table in tables.iter().filter(|t| t.present()) {
        ensure!(seen.insert(table.id), "duplicate scheduling table");
        let layout = match plan.layout(table) {
            Some(layout) => layout.clone(),
            None => whole(
                table,
                &defaults
                    .get(&table.id)
                    .context("missing default placement")?
                    .0
                    .capture,
            ),
        };
        layout.validate(table)?;
        // Group identity is physical: a split partition must not exclude its
        // whole sibling partitions from default-group count balancing.
        let bounds = table
            .physical
            .iter()
            .copied()
            .zip(table.spans())
            .collect::<BTreeMap<_, _>>();
        result.extend(
            layout
                .spans
                .into_iter()
                .filter(|r| {
                    bounds
                        .get(&r.span.table_id)
                        .is_some_and(|(start, end)| r.span.start == *start && r.span.end == *end)
                })
                .map(|r| (table.id, r)),
        );
    }
    Ok(result)
}

pub(crate) fn plan(
    tables: &[Table],
    original: &Plan,
    defaults: &BTreeMap<i64, (Target, u64)>,
    captures: &[(String, String)],
    limit: usize,
) -> Result<Option<Plan>> {
    ensure!(limit > 0, "empty default balance batch");
    if captures.len() < 2 {
        return Ok(None);
    }
    let mut counts = BTreeMap::<String, usize>::new();
    for (id, _) in captures {
        ensure!(
            !id.is_empty() && counts.insert(id.clone(), 0).is_none(),
            "invalid balance captures"
        );
    }
    let mut tasks = members(tables, original, defaults)?;
    for (_, replica) in &tasks {
        let Some(count) = counts.get_mut(&replica.capture) else {
            return Ok(None);
        };
        *count += 1;
    }
    let floor = tasks.len() / counts.len();
    let needed: usize = counts.values().map(|n| floor.saturating_sub(*n)).sum();
    if needed == 0 {
        return Ok(None);
    }
    tasks.shuffle(&mut rand::rng());
    let mut next = original.clone();
    for _ in 0..needed.min(limit) {
        let low = counts
            .iter()
            .min_by_key(|(id, n)| (**n, *id))
            .unwrap()
            .0
            .clone();
        let high = counts
            .iter()
            .max_by_key(|(id, n)| (**n, *id))
            .unwrap()
            .0
            .clone();
        let (table_id, replica) = tasks
            .iter_mut()
            .find(|(_, r)| r.capture == high)
            .context("missing balance victim")?;
        let table = tables.iter().find(|t| t.id == *table_id).unwrap();
        if next.layout(table).is_none() {
            next.tables
                .insert(*table_id, whole(table, &defaults[table_id].0.capture));
        }
        let layout = next.tables.get_mut(table_id).unwrap();
        let moved = layout
            .spans
            .iter_mut()
            .find(|r| r.id == replica.id && r.span == replica.span)
            .context("balance geometry changed")?;
        moved.capture = low.clone();
        replica.capture = low.clone();
        *counts.get_mut(&high).unwrap() -= 1;
        *counts.get_mut(&low).unwrap() += 1;
    }
    Ok(Some(next))
}

async fn tick(config: &Config, feed: &str, source: u64) -> Result<()> {
    let parent = config
        .authority
        .as_ref()
        .context("balance has no authority")?;
    if parent.drain_target(source).await?.target.is_some() {
        return Ok(());
    }
    let captures = parent.captures().await?;
    if captures.len() < 2 {
        return Ok(());
    }
    let Some(mut admission) = parent.try_admit(&crate::source::layout::key(feed)).await? else {
        return Ok(());
    };
    let result: Result<Option<(u64, u64)>> = async {
        let authority = &admission.authority;
        let barrier_key = crate::dispatcher::barrier(feed);
        let barrier = authority.assignment(&barrier_key).await?;
        if barrier.as_ref().is_some_and(|(v,_)| v == b"true") { return Ok(None) }
        let catalog_key = catalog_key(feed);
        let Some((hash,catalog_revision)) = authority.assignment(&catalog_key).await? else { return Ok(None) };
        let catalog = if config.native_sql() {
            let Some(state) = crate::catalog::native::read(config, feed).await? else { return Ok(None) };
            if state.pending.is_some() { return Ok(None); }
            state.catalog
        } else {
            let snapshot = tokio::time::timeout(Duration::from_secs(3), async {
                let mut down = crate::sql_sink::connect(&config.downstream).await?;
                let row = sqlx::query("SELECT c.schema_json,COALESCE(s.done,FALSE) AS done,EXISTS(SELECT 1 FROM tidb_cdc.pending_ddl d WHERE d.feed=c.feed) AS pending FROM tidb_cdc.checkpoints c LEFT JOIN tidb_cdc.snapshots s USING(feed) WHERE c.feed=?")
                    .bind(feed).fetch_optional(&mut down).await?;
                down.close().await?;
                Ok::<_,anyhow::Error>(row)
            }).await.context("balance catalog read timed out")??;
            let Some(row) = snapshot else { return Ok(None) };
            if !row.try_get::<bool,_>("done")? || row.try_get::<bool,_>("pending")? { return Ok(None) }
            let catalog: Catalog = serde_json::from_str(&row.try_get::<String,_>("schema_json")?)?;
            catalog
        };
        if Sha256::digest(serde_json::to_vec(&catalog)?).to_vec() != hash { return Ok(None) }
        let tables = catalog.tables()?;
        let ids = tables.iter().filter(|t| t.present()).map(|t| t.id).collect::<Vec<_>>();
        let defaults = crate::dispatcher::targets(authority,feed,&ids,&captures).await?;
        let (original,revision) = Plan::load(authority,feed).await?;
        let mut checked = original.clone();
        let (active,changed) = checked.active(&tables.iter().collect::<Vec<_>>(),&captures)?;
        if changed { return Ok(None) }
        let Some(next) = plan(&tables,&original,&defaults,&captures,config.balance_move_batch_size)? else { return Ok(None) };
        // Do not schedule absent or still-blocked replicas. Only current data
        // assignments at this catalog/layout/maintainer generation participate.
        let replicas = members(&tables,&original,&defaults)?;
        for chunk in replicas.chunks(128) {
            let keys = chunk.iter().map(|(table,r)| format!("{feed}/dispatcher/span/{}",identity(*table,&r.id,&r.span))).collect::<Vec<_>>();
            let records = authority.assignments(&keys).await?;
            for ((table,r),record) in chunk.iter().zip(records) {
                let Some((bytes,_)) = record else { return Ok(None) };
                let work: serde_json::Value = serde_json::from_slice(&bytes)?;
                let route = Route { table:*table, replica:r.id.clone(),span:r.span.clone(),capture:r.capture.clone(),layout_revision:revision,catalog_revision,hint_revision:(!active.contains_key(table)).then_some(defaults[table].1) };
                if work["parent"] != parent.epoch || work["operation"]["kind"] != "span" || !work["operation"]["block"].is_null() || work["operation"]["route"] != serde_json::to_value(route)? { return Ok(None) }
            }
        }
        let bound = authority.bind_assignments(&[(catalog_key.clone(),catalog_revision),(crate::source::layout::key(feed),revision),(barrier_key.clone(),barrier.as_ref().map_or(0,|(_,r)| *r))]).await?;
        let active = bound.assign(&barrier_key,b"true".to_vec(),&authority.capture_id).await?.epoch;
        // Rebind after changing the barrier: retaining its old compare would
        // make our own next mutation permanently stale.
        let bound = authority.bind_assignments(&[(catalog_key,catalog_revision),(barrier_key,active)]).await?;
        let new_revision = next.commit(&bound,feed,revision).await?;
        Ok(Some((new_revision,catalog_revision)))
    }.await;
    // Routing completion takes the same layout admission after draining SQL.
    // Release the committed planner admission before entering that path.
    admission.close().await;
    if let Some((new_revision, catalog_revision)) = result? {
        crate::dispatcher::finish_move(config, feed, source).await?;
        log::info!("default count balance committed feed={feed} layout_revision={new_revision} catalog_revision={catalog_revision}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(owners: &[&str]) -> (Vec<Table>, BTreeMap<i64, (Target, u64)>) {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let tables = (1..=owners.len())
            .map(|id| {
                let mut schema = job["binlog"]["TableInfo"].clone();
                schema["id"] = serde_json::json!(id);
                Table::from_value(&schema, "test", &format!("t{id}")).unwrap()
            })
            .collect::<Vec<_>>();
        let defaults = tables
            .iter()
            .zip(owners)
            .map(|(t, capture)| {
                (
                    t.id,
                    (
                        Target {
                            capture: (*capture).into(),
                            address: format!("addr-{capture}"),
                        },
                        0,
                    ),
                )
            })
            .collect();
        (tables, defaults)
    }
    fn captures(ids: &[&str]) -> Vec<(String, String)> {
        ids.iter()
            .map(|id| ((*id).into(), format!("addr-{id}")))
            .collect()
    }
    fn counts(
        tables: &[Table],
        plan: &Plan,
        defaults: &BTreeMap<i64, (Target, u64)>,
        nodes: &[(String, String)],
    ) -> Vec<usize> {
        let members = members(tables, plan, defaults).unwrap();
        nodes
            .iter()
            .map(|(id, _)| members.iter().filter(|(_, r)| r.capture == *id).count())
            .collect()
    }

    #[test]
    fn native_debug_scheduler_file_bounds_actual_balance_plan() {
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "a", "a", "a"]);
        let nodes = captures(&["a", "b", "c"]);
        for batch in [1, 3] {
            let config = std::env::temp_dir().join(format!(
                "debug-scheduler-batch-{}.toml",
                uuid::Uuid::new_v4()
            ));
            std::fs::write(
                &config,
                format!("[debug.scheduler]\nbalance-move-batch-size = {batch}\n"),
            )
            .unwrap();
            let options =
                crate::server_options::Options::parse(&[format!("--config={}", config.display())])
                    .unwrap()
                    .unwrap();
            std::fs::remove_file(config).unwrap();
            let next = plan(
                &tables,
                &Plan::default(),
                &defaults,
                &nodes,
                options.balance_move_batch_size,
            )
            .unwrap()
            .unwrap();
            assert_eq!(next.tables.len(), batch);
            assert_eq!(counts(&tables, &next, &defaults, &nodes)[0], 7 - batch);
            for table in &tables {
                if let Some(layout) = next.tables.get(&table.id) {
                    layout.validate(table).unwrap();
                    assert_eq!(layout.spans[0].id, format!("table-{}", table.id));
                    assert_eq!(layout.spans[0].span, whole(table, "a").spans[0].span);
                }
            }
        }
    }

    #[test]
    fn count_balance_uses_floor_and_batch_without_repeated_moves() {
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "a", "a", "a"]);
        let nodes = captures(&["a", "b", "c"]);
        let first = plan(&tables, &Plan::default(), &defaults, &nodes, 1)
            .unwrap()
            .unwrap();
        assert_eq!(first.tables.len(), 1);
        assert_eq!(counts(&tables, &first, &defaults, &nodes), [6, 1, 0]);
        let balanced = plan(&tables, &first, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &balanced, &defaults, &nodes), [3, 2, 2]);
        assert!(plan(&tables, &balanced, &defaults, &nodes, 1024)
            .unwrap()
            .is_none());
        for table in &tables {
            if let Some(layout) = balanced.tables.get(&table.id) {
                layout.validate(table).unwrap();
                assert_eq!(layout.spans[0].id, format!("table-{}", table.id));
                assert_eq!(layout.spans[0].span, whole(table, "a").spans[0].span);
            }
        }
        // TiCDC accepts every node at floor, even when the remainder is skewed.
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "b", "b", "c", "c"]);
        assert!(plan(&tables, &Plan::default(), &defaults, &nodes, 1024)
            .unwrap()
            .is_none());
    }

    #[test]
    fn partitions_count_as_physical_tasks_and_keep_exact_coverage() {
        let (mut tables, mut defaults) = fixture(&["a"]);
        tables[0].physical = vec![10, 11, 12, 13];
        let nodes = captures(&["a", "b"]);
        let next = plan(&tables, &Plan::default(), &defaults, &nodes, 1)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [3, 1]);
        let layout = &next.tables[&tables[0].id];
        layout.validate(&tables[0]).unwrap();
        assert_eq!(layout.physical, [10, 11, 12, 13]);
        let before = whole(&tables[0], "a");
        for (old, new) in before.spans.iter().zip(&layout.spans) {
            assert_eq!(old.id, new.id);
            assert_eq!(old.span, new.span);
        }
        // Once explicit, a stale manual hint cannot override a physical owner.
        defaults.get_mut(&tables[0].id).unwrap().0.capture = "missing".into();
        let balanced = plan(&tables, &next, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &balanced, &defaults, &nodes), [2, 2]);
    }

    #[test]
    fn split_groups_are_preserved_and_do_not_contribute_to_default_counts() {
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "a"]);
        let mut layout = whole(&tables[0], "a");
        let mut right = layout.spans[0].clone();
        let middle = crate::codec::comparable(&[tables[0].prefix.clone(), vec![5]].concat());
        layout.spans[0].span.end = middle.clone();
        right.id = "right".into();
        right.span.start = middle;
        layout.spans.push(right);
        layout.validate(&tables[0]).unwrap();
        let original = Plan {
            tables: BTreeMap::from([(tables[0].id, layout.clone())]),
            ..Default::default()
        };
        let nodes = captures(&["a", "b"]);
        let next = plan(&tables, &original, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(next.tables[&tables[0].id], layout);
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [2, 2]);
    }

    #[test]
    fn mixed_partition_groups_balance_only_the_exact_whole_physical_ranges() {
        let (mut tables, defaults) = fixture(&["a"]);
        tables[0].physical = vec![10, 11, 12, 13];
        let mut layout = whole(&tables[0], "a");
        let mut right = layout.spans[0].clone();
        let mut encoded = right.span.start.as_slice();
        let mut prefix = crate::codec::uncomparable(&mut encoded).unwrap();
        prefix.push(5);
        let middle = crate::codec::comparable(&prefix);
        layout.spans[0].span.end = middle.clone();
        right.id = "split-right".into();
        right.span.start = middle;
        layout.spans.push(right);
        layout.validate(&tables[0]).unwrap();
        let split = layout
            .spans
            .iter()
            .filter(|r| r.span.table_id == 10)
            .cloned()
            .collect::<Vec<_>>();
        let original = Plan {
            tables: BTreeMap::from([(tables[0].id, layout)]),
            ..Default::default()
        };
        let nodes = captures(&["a", "b", "c"]);
        assert_eq!(counts(&tables, &original, &defaults, &nodes), [3, 0, 0]);
        let first = plan(&tables, &original, &defaults, &nodes, 1)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &first, &defaults, &nodes), [2, 1, 0]);
        let next = plan(&tables, &first, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [1, 1, 1]);
        let layout = &next.tables[&tables[0].id];
        layout.validate(&tables[0]).unwrap();
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == 10)
                .cloned()
                .collect::<Vec<_>>(),
            split
        );
    }

    #[test]
    fn replaced_partition_ids_discard_old_geometry_before_counting_or_moving() {
        let (mut tables, defaults) = fixture(&["a"]);
        tables[0].physical = vec![10, 11, 12, 13];
        let stale = whole(&tables[0], "b");
        let original = Plan {
            tables: BTreeMap::from([(tables[0].id, stale)]),
            ..Default::default()
        };
        tables[0].physical = vec![20, 21, 22, 23];
        let nodes = captures(&["a", "b"]);
        assert_eq!(counts(&tables, &original, &defaults, &nodes), [4, 0]);
        let next = plan(&tables, &original, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [2, 2]);
        let layout = next.layout(&tables[0]).unwrap();
        layout.validate(&tables[0]).unwrap();
        assert_eq!(layout.physical, [20, 21, 22, 23]);
        assert!(layout
            .spans
            .iter()
            .all(|r| (20..=23).contains(&r.span.table_id)));
    }

    #[test]
    fn absent_owners_wait_for_recovery_and_invalid_inputs_fail() {
        let (tables, defaults) = fixture(&["missing", "a", "a", "a"]);
        let nodes = captures(&["a", "b"]);
        assert!(plan(&tables, &Plan::default(), &defaults, &nodes, 1024)
            .unwrap()
            .is_none());
        assert!(plan(&tables, &Plan::default(), &defaults, &nodes, 0).is_err());
        assert!(plan(
            &tables,
            &Plan::default(),
            &defaults,
            &captures(&["a", "a"]),
            1024
        )
        .is_err());
        assert!(plan(
            &tables,
            &Plan::default(),
            &defaults,
            &captures(&["a", ""]),
            1024
        )
        .is_err());
        assert!(plan(
            &tables,
            &Plan::default(),
            &defaults,
            &captures(&["a"]),
            1024
        )
        .unwrap()
        .is_none());
    }
}
