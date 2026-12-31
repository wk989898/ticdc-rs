//! Range progress is acknowledged in memory. Old SQL boundaries remain readable
//! until the Coordinator checkpoint covers them.
use crate::{codec::Table, source::Span};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::MySqlConnection;
#[cfg(test)]
use sqlx::Row;
#[cfg(test)]
use tokio_stream::StreamExt;
#[derive(Debug)]
pub(crate) struct NotSplittable(pub(crate) String);
impl NotSplittable {
    pub(crate) const CODE: &'static str = "CDC:ErrTableAfterNotSplitable";
}
impl std::fmt::Display for NotSplittable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[{}]DDL will break splitable of {}; only a table with a primary key and no unique key can be split", Self::CODE, self.0)
    }
}
impl std::error::Error for NotSplittable {}

pub(crate) mod balance;
mod queue;
pub(crate) use queue::pump;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Boundary {
    pub span: Span,
    pub ts: u64,
}

impl Boundary {
    fn from_parts(table_id: i64, start: Vec<u8>, end: Vec<u8>, ts: u64) -> Result<Self> {
        ensure!(
            table_id > 0 && start < end && ts <= i64::MAX as u64,
            "invalid durable span checkpoint"
        );
        Ok(Self {
            span: Span {
                table_id,
                start,
                end,
            },
            ts,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Route {
    pub table: i64,
    pub replica: String,
    pub span: Span,
    pub capture: String,
    pub layout_revision: u64,
    #[serde(default)]
    pub catalog_revision: u64,
    pub hint_revision: Option<u64>,
}
impl Route {
    pub(crate) fn id(&self) -> String {
        identity(self.table, &self.replica, &self.span)
    }
}

pub(crate) fn enabled(config: &crate::worker::Config) -> bool {
    config.span_sinks
        && config.mq.is_none()
        && config
            .authority
            .as_ref()
            .is_some_and(|a| a.epoch > a.coordinator_epoch)
}
pub(crate) fn catalog_key(feed: &str) -> String {
    format!("{feed}/sink-span-catalog")
}

pub(crate) async fn check_ddl(
    config: &crate::worker::Config,
    feed: &str,
    before: &crate::catalog::Catalog,
    changes: &[crate::catalog::Change],
) -> Result<()> {
    let Some(split) = config.region_split.as_ref().filter(|s| s.check_splittable) else {
        return Ok(());
    };
    let authority = config
        .authority
        .as_ref()
        .context("split DDL check has no authority")?;
    let (plan, _) = crate::source::layout::Plan::load(authority, feed).await?;
    check_ddl_changes(split, &plan, before, changes)
}

fn check_ddl_changes(
    split: &crate::source::regions::Split,
    plan: &crate::source::layout::Plan,
    before: &crate::catalog::Catalog,
    changes: &[crate::catalog::Change],
) -> Result<()> {
    for change in changes.iter().filter(|c| !c.remove) {
        let Some(member) = before.tables.iter().find(|m| m.key == change.key) else {
            continue;
        };
        // Planning retains the prior member schema until the DDL commits.
        // Check the prospective schema in this exact change instead.
        check_ddl_layout(split, plan, &member.table()?, &change.ddl.table)?;
    }
    Ok(())
}

fn check_ddl_layout(
    split: &crate::source::regions::Split,
    plan: &crate::source::layout::Plan,
    previous: &Table,
    table: &Table,
) -> Result<()> {
    // Whole physical partitions are complete tables. Only an existing
    // range split requires the new schema to retain its eligibility.
    if previous.present()
        && table.present()
        && plan
            .tables
            .get(&previous.id)
            .is_some_and(|layout| layout.spans.len() > previous.physical.len())
        && !crate::source::regions::splittable(table, Some(split))?
    {
        return Err(NotSplittable(table.qualified.clone()).into());
    }
    Ok(())
}

pub(crate) async fn routes(
    config: &crate::worker::Config,
    feed: &str,
    catalog: &crate::catalog::Catalog,
) -> Result<Vec<Route>> {
    let authority = config.authority.as_ref().unwrap();
    crate::dispatcher::topology::merge::cancel_lost(authority, feed).await?;
    let layout_admission = authority.admit(&crate::source::layout::key(feed)).await?;
    if crate::dispatcher::topology::waiting(authority, feed).await? {
        return Err(crate::source::remote::Reconfigure(
            "source topology is waiting for dispatcher closure",
        )
        .into());
    }
    let catalog_hash = Sha256::digest(serde_json::to_vec(catalog)?).to_vec();
    let catalog_key = catalog_key(feed);
    let catalog_revision = match authority.assignment(&catalog_key).await? {
        Some((saved, revision)) if saved == catalog_hash => revision,
        _ => {
            authority
                .assign(&catalog_key, catalog_hash, &authority.capture_id)
                .await?
                .epoch
        }
    };
    let captures = authority
        .schedulable_captures(config.connect_pd().await?.cluster_id)
        .await?;
    ensure!(!captures.is_empty(), "no schedulable sink capture");
    let tables = catalog.tables()?;
    let placements = crate::dispatcher::targets(
        authority,
        feed,
        &tables
            .iter()
            .filter(|t| t.present())
            .map(|t| t.id)
            .collect::<Vec<_>>(),
        &captures,
    )
    .await?;
    let (mut plan, mut revision) = crate::source::layout::Plan::load(authority, feed).await?;
    if let Some(spec) = &config.region_split {
        let mut pd = None;
        let mut initialized = false;
        let mut discovery_bindings = Vec::new();
        for table in tables.iter().filter(|t| t.present()) {
            if plan
                .tables
                .get(&table.id)
                .is_some_and(|p| p.physical == table.physical)
            {
                continue;
            }
            if !crate::source::regions::splittable(table, Some(spec))? {
                continue;
            }
            if let Some((layout, bindings)) =
                crate::dispatcher::schema::planned(authority, feed, table).await?
            {
                plan.tables.insert(table.id, layout);
                discovery_bindings.extend(bindings);
                initialized = true;
                if discovery_bindings.len() >= 32 {
                    let bound = authority.bind_assignments(&discovery_bindings).await?;
                    revision = plan.commit(&bound, feed, revision).await?;
                    discovery_bindings.clear();
                    initialized = false;
                }
                continue;
            }
            let pd = match &mut pd {
                Some(pd) => pd,
                slot @ None => slot.insert(config.connect_pd().await?),
            };
            let (target, _) = &placements[&table.id];
            let mut spans = Vec::new();
            for (physical, (start, end)) in table.physical.iter().zip(table.spans()) {
                let whole = Span {
                    table_id: *physical,
                    start,
                    end,
                };
                for span in spec.split(pd, &whole).await? {
                    spans.push(crate::source::layout::Replica {
                        id: uuid::Uuid::new_v4().to_string(),
                        capture: captures[spans.len() % captures.len()].0.clone(),
                        span,
                    });
                }
            }
            if spans.len() > table.physical.len() {
                // Prefer the prior whole-table owner for the first range.
                spans[0].capture = target.capture.clone();
                let layout = crate::source::layout::Layout {
                    physical: table.physical.clone(),
                    spans,
                };
                layout.validate(table)?;
                plan.tables.insert(table.id, layout);
                initialized = true;
            }
        }
        if initialized {
            let bound = if discovery_bindings.is_empty() {
                authority.clone()
            } else {
                authority.bind_assignments(&discovery_bindings).await?
            };
            revision = plan.commit(&bound, feed, revision).await?;
        }
    }
    let (active, changed) = plan.active(&tables.iter().collect::<Vec<_>>(), &captures)?;
    if changed {
        revision = plan.commit(authority, feed, revision).await?;
    }
    let mut result = Vec::new();
    for table in tables.iter().filter(|t| t.present()) {
        if let Some(layout) = active.get(&table.id) {
            for replica in &layout.spans {
                result.push(Route {
                    table: table.id,
                    replica: replica.id.clone(),
                    span: replica.span.clone(),
                    capture: replica.capture.clone(),
                    layout_revision: revision,
                    catalog_revision,
                    hint_revision: None,
                });
            }
        } else {
            let (target, hint) = &placements[&table.id];
            for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
                result.push(Route {
                    table: table.id,
                    replica: format!("table-{id}"),
                    span: Span {
                        table_id: *id,
                        start,
                        end,
                    },
                    capture: target.capture.clone(),
                    layout_revision: revision,
                    catalog_revision,
                    hint_revision: Some(*hint),
                });
            }
        }
    }
    drop(layout_admission);
    crate::dispatcher::removal::reconcile(config, feed, &result).await?;
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn flush(
    config: &crate::worker::Config,
    feed: &str,
    catalog: &crate::catalog::Catalog,
    jobs: &Table,
    end: u64,
    pipeline: &mut crate::pipeline::Pipeline,
    control: &mut crate::worker::Control,
) -> Result<bool> {
    if !enabled(config) {
        return Ok(false);
    }
    if end == pipeline.checkpoint {
        return Ok(true);
    }
    let routes = routes(config, feed, catalog).await?;
    let memory = (control.sorter.memory_quota_bytes / (routes.len().max(1) as u64)).max(4096);
    let mut tasks = tokio::task::JoinSet::new();
    let catalog = crate::dispatcher::SharedCatalog::from(catalog.clone());
    for route in routes {
        let mut reader = pipeline.reader(memory).await?;
        let mut child = control.fork(config, memory);
        let (config, feed, catalog, jobs) = (
            config.clone(),
            feed.to_owned(),
            catalog.clone(),
            jobs.clone(),
        );
        tasks.spawn(async move {
            let after = reader.checkpoint;
            crate::dispatcher::span(
                &config,
                &feed,
                catalog,
                &jobs,
                end,
                &mut reader,
                route,
                after,
                &mut child,
                None,
            )
            .await
        });
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    Ok(true)
}

impl Boundary {
    pub(crate) fn accepts(&self, row: &crate::cdcpb::event::Row) -> bool {
        row.commit_ts > self.ts || !self.span.contains(&row.key)
    }
}

pub(crate) fn identity(table: i64, replica: &str, span: &Span) -> String {
    // Include the geometry: reusing an ID with different bounds must not
    // inherit a checkpoint for rows the old range never owned.
    let mut hash = Sha256::new();
    hash.update(table.to_be_bytes());
    hash.update(span.table_id.to_be_bytes());
    for part in [
        replica.as_bytes(),
        span.start.as_slice(),
        span.end.as_slice(),
    ] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    format!("{:x}", hash.finalize())
}

pub(crate) async fn boundaries(
    down: &mut MySqlConnection,
    feed: &str,
    root: u64,
) -> Result<Vec<Boundary>> {
    let result = sqlx::query_as::<_,(i64,Vec<u8>,Vec<u8>,u64)>(
        "SELECT table_id,start_key,end_key,ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts>? ORDER BY table_id,start_key,ts"
    ).bind(feed).bind(root).fetch_all(down).await;
    match result {
        Ok(rows) => rows
            .into_iter()
            .map(|(table_id, start, end, ts)| Boundary::from_parts(table_id, start, end, ts))
            .collect(),
        Err(sqlx::Error::Database(error))
            if error
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|e| matches!(e.number(), 1049 | 1146)) =>
        {
            Ok(Vec::new())
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
struct RecoveryRead {
    root: u64,
    catalog: String,
    boundaries: Vec<Boundary>,
}

#[cfg(test)]
impl RecoveryRead {
    async fn read(down: &mut MySqlConnection, feed: &str, checkpoint: u64) -> Result<Self> {
        // One fresh read after acquiring the range lock. The catalog appears
        // once even when many acknowledged ranges overlap the current layout.
        let mut rows = sqlx::query(
            "SELECT ts AS root_ts,schema_json,NULL AS table_id,NULL AS start_key,NULL AS end_key,NULL AS range_ts \
             FROM tidb_cdc.checkpoints WHERE feed=? \
             UNION ALL \
             SELECT NULL,NULL,table_id,start_key,end_key,ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND ts>?",
        )
        .bind(feed)
        .bind(feed)
        .bind(checkpoint)
        .fetch(&mut *down);
        let mut checkpoint_row = None;
        let mut boundaries = Vec::new();
        while let Some(row) = rows.next().await.transpose()? {
            if let Some(root) = row.try_get::<Option<u64>, _>("root_ts")? {
                checkpoint_row = Some((root, row.try_get("schema_json")?));
                continue;
            }
            boundaries.push(Boundary::from_parts(
                row.try_get("table_id")?,
                row.try_get("start_key")?,
                row.try_get("end_key")?,
                row.try_get("range_ts")?,
            )?);
        }
        let (root, catalog) = checkpoint_row.ok_or(sqlx::Error::RowNotFound)?;
        boundaries.sort_unstable_by(|a, b| {
            (&a.span.table_id, &a.span.start, a.ts).cmp(&(&b.span.table_id, &b.span.start, b.ts))
        });
        Ok(Self {
            root,
            catalog,
            boundaries,
        })
    }
}

pub(crate) fn retained_for(boundaries: &[Boundary], tables: &[&Table]) -> Vec<Boundary> {
    boundaries
        .iter()
        .filter(|b| tables.iter().any(|t| t.physical.contains(&b.span.table_id)))
        .cloned()
        .collect()
}

/// Highest acknowledged prefix covering every key in this range. Overlapping
/// old layouts cannot lower a newer prefix, or hide an uncovered gap.
pub(crate) fn delivered_floor(boundaries: &[Boundary], span: &Span, root: u64) -> u64 {
    use crate::compat::collections::BTreeMap;
    let mut events = BTreeMap::<Vec<u8>, Vec<(u64, bool)>>::new();
    events.entry(span.start.clone()).or_default();
    events.entry(span.end.clone()).or_default();
    for b in boundaries.iter().filter(|b| {
        b.ts > root
            && b.span.table_id == span.table_id
            && b.span.start < span.end
            && span.start < b.span.end
    }) {
        events
            .entry(b.span.start.clone().max(span.start.clone()))
            .or_default()
            .push((b.ts, true));
        events
            .entry(b.span.end.clone().min(span.end.clone()))
            .or_default()
            .push((b.ts, false));
    }
    let mut active = BTreeMap::<u64, usize>::new();
    let mut previous = &span.start;
    let mut floor = u64::MAX;
    for (key, changes) in &events {
        if key > previous {
            floor = floor.min(active.last_key_value().map_or(root, |(ts, _)| *ts));
        }
        for (ts, added) in changes {
            if *added {
                *active.entry(*ts).or_default() += 1;
            } else {
                let count = active.get_mut(ts).expect("range end without its start");
                *count -= 1;
                if *count == 0 {
                    active.remove(ts);
                }
            }
        }
        previous = key;
    }
    floor
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires disposable real DML_PREP_TEST_TARGET"]
    async fn locked_recovery_reads_current_root_catalog_and_ranges() -> Result<()> {
        let target = std::env::var("DML_PREP_TEST_TARGET")?;
        let mut writer = crate::sql_sink::connect(&target).await?;
        crate::worker::metadata(&mut writer).await?;
        let mut reader = crate::sql_sink::connect(&target).await?;
        crate::configure_session(&mut reader).await?;
        let feed = format!("span-recovery-{}", uuid::Uuid::new_v4().simple());
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES (?,100,?)")
            .bind(&feed)
            .bind(r#"{"catalog":"初稿"}"#)
            .execute(&mut writer)
            .await?;
        for (name, table, start, end, ts) in [
            (
                "new-layout",
                9_i64,
                vec![0xff_u8],
                vec![0xff_u8, 1],
                100_u64,
            ),
            ("old-b", 7, vec![0xff, 0], vec![0xff, 1], 120),
            ("old-a", 7, vec![0, 0], vec![0xff, 0], 110),
        ] {
            sqlx::query(
                "INSERT INTO tidb_cdc.span_checkpoints(feed,span,table_id,start_key,end_key,ts,schema_hash) VALUES (?,?,?,?,?,?,?)",
            )
            .bind(&feed).bind(name).bind(table).bind(start).bind(end).bind(ts)
            .bind([0_u8;32].as_slice()).execute(&mut writer).await?;
        }
        let mut tx = crate::sql_sink::begin_metadata(&mut reader).await?;
        let locked: u64 = sqlx::query_scalar(
            "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? AND span='new-layout' FOR UPDATE",
        )
        .bind(&feed).fetch_one(&mut *tx).await?;
        assert_eq!(locked, 100);
        let initial = RecoveryRead::read(&mut tx, &feed, 100).await?;
        assert_eq!(initial.root, 100);
        assert_eq!(initial.catalog, r#"{"catalog":"初稿"}"#);
        assert_eq!(initial.boundaries.len(), 2);

        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=125,schema_json=? WHERE feed=?")
            .bind(r#"{"catalog":"更新"}"#)
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        sqlx::query("UPDATE tidb_cdc.span_checkpoints SET ts=130 WHERE feed=? AND span='old-b'")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        let fresh = RecoveryRead::read(&mut tx, &feed, 100).await?;
        assert_eq!(fresh.root, 125);
        assert_eq!(fresh.catalog, r#"{"catalog":"更新"}"#);
        assert_eq!(fresh.boundaries, boundaries(&mut tx, &feed, 100).await?);
        assert_eq!(fresh.boundaries[0].ts, 110);
        assert_eq!(fresh.boundaries[1].span.start, vec![0xff, 0]);
        assert_eq!(fresh.boundaries[1].ts, 130);
        assert!(RecoveryRead::read(&mut tx, &feed, 130)
            .await?
            .boundaries
            .is_empty());

        sqlx::query(
            "UPDATE tidb_cdc.span_checkpoints SET end_key=start_key WHERE feed=? AND span='old-b'",
        )
        .bind(&feed)
        .execute(&mut writer)
        .await?;
        assert_eq!(
            RecoveryRead::read(&mut tx, &feed, 100)
                .await
                .err()
                .unwrap()
                .to_string(),
            "invalid durable span checkpoint"
        );
        sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=? AND span='old-b'")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        assert!(matches!(
            RecoveryRead::read(&mut tx, &feed, 100)
                .await
                .err()
                .and_then(|error| error.downcast::<sqlx::Error>().ok()),
            Some(sqlx::Error::RowNotFound)
        ));
        tx.rollback().await?;
        sqlx::query("DELETE FROM tidb_cdc.span_checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut writer)
            .await?;
        Ok(())
    }

    #[test]
    fn overlapping_acknowledged_layouts_preserve_the_weakest_uncovered_piece() {
        let span = |start, end| Span {
            table_id: 7,
            start: vec![start],
            end: vec![end],
        };
        let whole = span(1, 5);
        let mut pieces = vec![
            Boundary {
                span: whole.clone(),
                ts: 20,
            },
            Boundary {
                span: span(1, 3),
                ts: 60,
            },
            Boundary {
                span: span(3, 5),
                ts: 70,
            },
        ];
        assert_eq!(delivered_floor(&pieces, &whole, 10), 60);
        assert_eq!(delivered_floor(&pieces, &span(3, 5), 10), 70);
        pieces.remove(2);
        assert_eq!(delivered_floor(&pieces, &whole, 10), 20);
        pieces.remove(0);
        assert_eq!(delivered_floor(&pieces, &whole, 10), 10);
        pieces.push(Boundary {
            span: Span {
                table_id: 8,
                ..whole.clone()
            },
            ts: 100,
        });
        assert_eq!(delivered_floor(&pieces, &whole, 10), 10);
        assert_eq!(delivered_floor(&pieces, &span(1, 3), 80), 80);
    }

    fn table() -> Table {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap()
    }

    fn ddl_table() -> Table {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        Table::from_value(&fixture["tables"]["pk"], "test", "t").unwrap()
    }

    fn ddl_layout(table: &Table, split_first: bool) -> crate::source::layout::Plan {
        use crate::source::layout::{Layout, Plan, Replica};
        let mut spans = Vec::new();
        for (i, (physical, (start, end))) in table.physical.iter().zip(table.spans()).enumerate() {
            let ranges = if i == 0 && split_first {
                let middle = crate::codec::comparable(&[table.prefix.clone(), vec![5]].concat());
                vec![(start, middle.clone()), (middle, end)]
            } else {
                vec![(start, end)]
            };
            for (start, end) in ranges {
                spans.push(Replica {
                    id: format!("range-{}", spans.len()),
                    capture: "capture".into(),
                    span: Span {
                        table_id: *physical,
                        start,
                        end,
                    },
                });
            }
        }
        let layout = Layout {
            physical: table.physical.clone(),
            spans,
        };
        layout.validate(table).unwrap();
        Plan {
            tables: [(table.id, layout)].into_iter().collect(),
            ..Default::default()
        }
    }

    fn index_table(table: &Table, unique: bool) -> Table {
        let mut table = table.clone();
        let mut schema: serde_json::Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"] = serde_json::json!([{"is_unique":unique,"is_primary":false}]);
        table.fingerprint = serde_json::to_string(&schema).unwrap();
        table
    }

    #[test]
    fn split_ddl_rejects_unique_keys_and_primary_key_loss_but_keeps_normal_indexes() {
        let table = ddl_table();
        let plan = ddl_layout(&table, true);
        let split = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let normal = index_table(&table, false);
        check_ddl_layout(&split, &plan, &table, &normal).unwrap();
        let unique = index_table(&table, true);
        let error = check_ddl_layout(&split, &plan, &table, &unique).unwrap_err();
        assert!(error.is::<NotSplittable>());
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(error.to_string().contains("ErrTableAfterNotSplitable"));
        let wire = serde_json::to_vec(&crate::dispatcher::failure_value(&error)).unwrap();
        let remote = crate::dispatcher::remote_error(&serde_json::from_slice(&wire).unwrap());
        assert!(crate::retry::terminal(&remote));
        assert_eq!(
            crate::server::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
        let mut no_primary = table.clone();
        no_primary.primary = false;
        assert!(check_ddl_layout(&split, &plan, &table, &no_primary).is_err());
    }

    #[test]
    fn split_ddl_keeps_whole_partitions_and_force_split_eligible() {
        let mut table = ddl_table();
        table.physical.push(table.physical[0] + 1);
        let unique = index_table(&table, true);
        let mut split = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let whole = ddl_layout(&table, false);
        check_ddl_layout(&split, &whole, &table, &unique).unwrap();
        let partial = ddl_layout(&table, true);
        assert!(check_ddl_layout(&split, &partial, &table, &unique).is_err());
        split.check_splittable = false;
        check_ddl_layout(&split, &partial, &table, &unique).unwrap();
    }

    #[test]
    fn split_ddl_uses_this_jobs_prospective_schema_before_catalog_commit() {
        let mut job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "items").unwrap();
        let mut before = crate::catalog::Catalog {
            catalog_version: 1,
            filter: crate::filter::Spec {
                rules: vec!["test.*".into()],
                case_sensitive: false,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 0,
            tables: Vec::new(),
            views: Vec::new(),
        };
        before.add(&table).unwrap();
        let layout = ddl_layout(&table, true);
        let split = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let native: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/index-visibility-jobs.json"
        ))
        .unwrap();
        let mut index = native[0]["binlog"]["TableInfo"]["index_info"][0].clone();
        index["idx_name"] = serde_json::json!({"O":"uk_added","L":"uk_added"});
        index["idx_cols"] =
            serde_json::json!([{"name":{"O":"added","L":"added"},"offset":2,"length":-1}]);
        index["is_unique"] = true.into();
        index["is_invisible"] = false.into();
        job["type"] = 7.into();
        job["query"] = "ALTER TABLE test.items ADD UNIQUE KEY uk_added (added)".into();
        job["binlog"]["TableInfo"]["index_info"] = serde_json::json!([index]);
        job["binlog"]["TableInfo"]["max_idx_id"] = 1.into();
        let mut prepared = before.clone();
        let changes =
            crate::catalog::plan(&mut prepared, &before.filter.compile().unwrap(), &job, 100)
                .unwrap();
        assert_eq!(changes.len(), 1);
        let prior = prepared.tables[0].table().unwrap();
        assert_eq!(prior.fingerprint, table.fingerprint);
        check_ddl_layout(&split, &layout, &table, &prior).unwrap();
        let error = check_ddl_changes(&split, &layout, &before, &changes).unwrap_err();
        assert!(error.is::<NotSplittable>());
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(error.to_string().contains("ErrTableAfterNotSplitable"));
        let wire = serde_json::to_vec(&crate::dispatcher::failure_value(&error)).unwrap();
        let remote = crate::dispatcher::remote_error(&serde_json::from_slice(&wire).unwrap());
        assert!(crate::retry::terminal(&remote));
        assert_eq!(
            crate::server::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
    }

    #[test]
    fn merging_unequal_acknowledged_prefixes_keeps_each_old_ranges_skip_boundary() {
        let table = table();
        let key = |n| [table.prefix.clone(), vec![n]].concat();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&key(5));
        let left = Boundary {
            span: Span {
                table_id: table.physical[0],
                start,
                end: middle.clone(),
            },
            ts: 40,
        };
        let right = Boundary {
            span: Span {
                table_id: table.physical[0],
                start: middle,
                end,
            },
            ts: 25,
        };
        let accepts = |key, ts| {
            let row = crate::cdcpb::event::Row {
                key,
                commit_ts: ts,
                ..Default::default()
            };
            [&left, &right].iter().all(|b| b.accepts(&row))
        };
        assert!(!accepts(key(1), 40));
        assert!(accepts(key(5), 40));
        assert!(!accepts(key(5), 25));
        assert!(accepts(key(1), 41));
        assert_ne!(
            identity(table.id, "reused", &left.span),
            identity(table.id, "reused", &right.span)
        );
        let mut moved = left.clone();
        moved.ts = 100;
        assert_eq!(
            identity(table.id, "same-range", &left.span),
            identity(table.id, "same-range", &moved.span)
        );
    }
}

#[cfg(test)]
mod rfc_tests {
    use super::*;
    #[test]
    fn not_splittable_rfc_survives_transport() {
        assert_eq!(NotSplittable::CODE, "CDC:ErrTableAfterNotSplitable");
        let error = anyhow::Error::new(NotSplittable("`db`.`table`".into()))
            .context("dispatcher DDL failure");
        assert!(format!("{error:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
        assert!(crate::retry::terminal(&error));
        assert_eq!(
            crate::server::running_error_code(&error),
            "CDC:ErrChangefeedUnretryable"
        );
        let value = crate::dispatcher::failure_value(&error);
        assert_eq!(value["fatal"], true);
        assert_eq!(value["code"], "CDC:ErrChangefeedUnretryable");
        let remote = crate::dispatcher::remote_error(&value);
        assert!(crate::retry::terminal(&remote));
        assert_eq!(
            crate::server::running_error_code(&remote),
            "CDC:ErrChangefeedUnretryable"
        );
        assert!(format!("{remote:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
    }
}
