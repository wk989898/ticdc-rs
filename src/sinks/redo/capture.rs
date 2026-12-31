use super::{
    archive::{Meta, Settings, Writer},
    codec::{Extension, Record},
    remote::Location,
};
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    catalog::{self, Catalog},
    codec::{quote, Table},
    ddl,
    filter::Spec,
    source::{Pd, Puller},
    worker::{Config, Control, Stopped},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::MySqlConnection;
use std::{sync::Arc, time::Duration};
use tokio::sync::watch;
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scheduler: Option<super::scheduler::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    collector_batch_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    syncpoint: Option<crate::syncpoint::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_timezone: Option<String>,
    #[serde(default, skip_serializing_if = "crate::redo::Compression::is_none")]
    compression: crate::redo::Compression,
    #[serde(default, skip_serializing_if = "crate::integrity::Spec::is_default")]
    integrity: crate::integrity::Spec,
    #[serde(default, skip_serializing_if = "crate::event_filter::Spec::is_default")]
    event_filter: crate::event_filter::Spec,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    output_raw_change_event: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    bdr_mode: bool,
    cluster_id: u64,
    catalog: Catalog,
    // None is an archive created before database metadata was snapshotted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_databases: Option<Vec<Value>>,
    baseline: u64,
    source_ts: u64,
    snapshot: bool,
    bootstrapped: bool,
    #[serde(default)]
    snapshot_done: bool,
    table: usize,
    partition: usize,
    cursor: Option<String>,
    limit: usize,
    copied: u64,
    #[serde(default)]
    delivery_binding: Option<String>,
    #[serde(default)]
    owner: Option<String>,
    #[serde(default)]
    reservations: BTreeSet<(String, String)>,
}
fn io(error: anyhow::Error) -> anyhow::Error {
    if error.is::<super::distributed::Retry>()
        || error.is::<crate::source::remote::Reconfigure>()
        || error.is::<Stopped>()
    {
        return error;
    }
    ddl::Fatal(format!(
        "redo publication failed; durable resolved watermark retained: {error:#}"
    ))
    .into()
}

async fn source(config: &Config) -> Result<(Pd, Option<MySqlConnection>, Table)> {
    let pd = config.source_pd().await?;
    if config.keyspace.is_none() && !config.snapshot {
        let jobs = crate::preflight::ddl_job_table(pd.clone()).await?;
        return Ok((pd, None, jobs));
    }
    config.check_source_status(&pd).await?;
    let mut up = config.connect_upstream(&pd).await?;
    crate::configure_session(&mut up).await?;
    let address: String = sqlx::query_scalar(
        "SELECT INSTANCE FROM information_schema.cluster_info WHERE TYPE='pd' LIMIT 1",
    )
    .fetch_one(&mut up)
    .await?;
    ensure!(
        Pd::connect_with(&config.tls.uri(&address, ""), config.tls.clone())
            .await?
            .cluster_id
            == pd.cluster_id,
        "PD and UPSTREAM refer to different clusters"
    );
    let http = config.tls.http().timeout(Duration::from_secs(5)).build()?;
    let mut url = reqwest::Url::parse(&config.status)?;
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("invalid STATUS URL"))?
        .clear()
        .extend(["schema", "mysql", "tidb_ddl_job"]);
    let jobs = Table::load(&http, url.as_str(), "mysql", "tidb_ddl_job").await?;
    Ok((pd, Some(up), jobs))
}

// Most incremental streams only need TiKV row images. Establish a verified
// SQL session when a snapshot, virtual key, CHAR audit or DDL proof needs it.
async fn upstream<'a>(
    slot: &'a mut Option<MySqlConnection>,
    control: &Control,
) -> Result<&'a mut MySqlConnection> {
    if slot.is_none() {
        let mut connection = control.connect_upstream().await?;
        crate::configure_session(&mut connection).await?;
        *slot = Some(connection);
    }
    slot.as_mut().context("source session missing")
}
async fn initial(config: &Config, spec: Spec, pd: &mut Pd, owner: Option<String>) -> Result<Meta> {
    let ts = if let Some(ts) = config.start_ts {
        ts
    } else {
        let (physical, logical) = pd.tso().await?;
        (physical as u64) << 18 | logical as u64
    };
    ensure!(ts > 3, "invalid source TSO");
    config.check_baseline(ts)?;
    let mut meta = Meta::new(if config.snapshot { ts - 3 } else { ts }, Value::Null)?;
    let protection = format!("{}:redo:{}", pd.cluster_id, meta.id);
    let snapshot = catalog::snapshot(config, &spec, pd, &protection, ts).await?;
    let result = (|| {
        if config.snapshot {
            let base = ts
                .checked_sub(snapshot.views.len() as u64 + 3)
                .context("snapshot TSO cannot reserve view DDL boundaries")?;
            meta.base = base;
            meta.checkpoint = base;
            meta.resolved = base;
        }
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: config.table_route.clone(),
            filter: spec,
            force_replicate: config.force_replicate,
            next_key: 1,
            tables: Vec::new(),
            views: snapshot.views,
        };
        for schema in snapshot.tables {
            let table = Table::from_value(&schema, "", "")?;
            catalog.add(&table)?;
            catalog.tables.last_mut().unwrap().filtered_data =
                config.bdr_mode || config.event_filter.compile()?.divergent(&table);
        }
        catalog.route_tables()?;
        let mut reservations: BTreeSet<(String, String)> = catalog
            .tables()?
            .into_iter()
            .map(|table| (table.target_db().to_owned(), table.target_name().to_owned()))
            .collect();
        for view in &catalog.views {
            let (db, name) = crate::view_ddl::name(view)?;
            let target = catalog.table_route.compile()?.route(db, name)?;
            reservations.insert((target.schema, target.table));
        }
        let state = State {
            scheduler: super::scheduler::Spec::for_config(config),
            collector_batch_count: config.redo_collector_batch_count,
            syncpoint: config.syncpoint,
            native_timezone: Some(crate::sql_timestamp::sink_zone(&config.downstream)?)
                .filter(|zone| *zone != chrono_tz::UTC)
                .map(|zone| zone.name().into()),
            integrity: config.integrity.clone(),
            event_filter: config.event_filter.clone(),
            output_raw_change_event: config.output_raw_change_event,
            bdr_mode: config.bdr_mode,
            compression: crate::redo::Compression::None,
            cluster_id: pd.cluster_id,
            catalog,
            baseline_databases: Some(snapshot.databases),
            baseline: ts,
            source_ts: ts,
            snapshot: config.snapshot,
            bootstrapped: !config.snapshot,
            snapshot_done: !config.snapshot,
            table: 0,
            partition: 0,
            cursor: None,
            limit: config.batch_size,
            copied: 0,
            delivery_binding: None,
            owner,
            reservations,
        };
        meta.capture = serde_json::to_value(state)?;
        Ok(meta)
    })();
    if result.is_err() {
        if let Err(error) = pd.release(&protection).await {
            log::warn!("release failed redo initialization GC protection: {error:#}");
        }
    }
    result
}
async fn publish(
    writer: &mut Writer,
    state: &State,
    resolved: u64,
    progress: &watch::Receiver<u64>,
) -> Result<()> {
    let checkpoint = writer
        .meta
        .checkpoint
        .max((*progress.borrow()).min(resolved));
    writer
        .commit(serde_json::to_value(state)?, resolved, checkpoint)
        .await
        .map_err(io)
}
async fn bootstrap(
    writer: &mut Writer,
    state: &mut State,
    pd: &mut Pd,
    control: &mut Control,
    progress: &watch::Receiver<u64>,
) -> Result<()> {
    if state.bootstrapped {
        return Ok(());
    }
    writer.begin().await.map_err(io)?;
    let tables = state.catalog.tables()?;
    let databases = if let Some(databases) = &state.baseline_databases {
        let router = state.catalog.table_route.compile()?;
        let mut targets = BTreeMap::new();
        for database in databases {
            let source = database["db_name"]["O"]
                .as_str()
                .context("missing baseline database name")?;
            let charset = database["charset"]
                .as_str()
                .filter(|v| !v.is_empty())
                .context("missing baseline database charset")?;
            let collate = database["collate"]
                .as_str()
                .filter(|v| !v.is_empty())
                .context("missing baseline database collation")?;
            let mut names: BTreeSet<String> = tables
                .iter()
                .filter(|t| t.db == source)
                .map(|t| t.target_db().to_owned())
                .collect();
            for view in &state.catalog.views {
                let (db, name) = crate::view_ddl::name(view)?;
                if db == source {
                    names.insert(router.route(db, name)?.schema);
                }
            }
            if names.is_empty() {
                names.insert(router.route(source, "")?.schema);
            }
            for name in names {
                targets.entry(name.clone()).or_insert_with(|| {
                    format!(
                        "CREATE DATABASE IF NOT EXISTS {} CHARACTER SET {} COLLATE {}",
                        quote(&name),
                        quote(charset),
                        quote(collate)
                    )
                });
            }
        }
        targets.into_iter().collect::<Vec<_>>()
    } else {
        // Legacy archives have no historical database defaults.
        tables
            .iter()
            .map(|t| t.target_db().to_owned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(|db| {
                let query = format!("CREATE DATABASE IF NOT EXISTS {}", quote(&db));
                (db, query)
            })
            .collect()
    };
    for (db, query) in databases {
        control
            .maintain(
                pd,
                &format!("{}:redo:{}", state.cluster_id, writer.meta.id),
                state.source_ts,
            )
            .await?;
        writer
            .append(vec![Record::ddl(
                &db,
                "",
                0,
                state.baseline - state.catalog.views.len() as u64 - 2,
                1,
                &query,
                Extension::default(),
            )?])
            .await
            .map_err(io)?;
    }
    for table in tables {
        if control.stopped() {
            return Err(Stopped.into());
        }
        control
            .maintain(
                pd,
                &format!("{}:redo:{}", state.cluster_id, writer.meta.id),
                state.source_ts,
            )
            .await?;
        writer
            .append(vec![Record::ddl(
                table.target_db(),
                table.target_name(),
                table.id,
                state.baseline - state.catalog.views.len() as u64 - 1,
                3,
                &table.create_sql(0)?,
                Extension {
                    after: vec![serde_json::from_str(&table.fingerprint)?],
                    ..Default::default()
                },
            )?])
            .await
            .map_err(io)?;
    }
    for (i, view) in crate::view_ddl::ordered(&state.catalog.views)?
        .into_iter()
        .enumerate()
    {
        // TiCDC's reader does not preserve order among equal-TSO DDLs.
        // Give each dependent view its own boundary after all base tables.
        let ts = state.baseline - state.catalog.views.len() as u64 + i as u64;
        let ddl = crate::schema_ddl::prepare_routed(view, ts, &state.catalog.table_route)?;
        writer
            .append(vec![Record::ddl(
                ddl.table.target_db(),
                ddl.table.target_name(),
                0,
                ts,
                21,
                &ddl.query,
                Extension {
                    table_route: state.catalog.table_route.clone(),
                    job: Some(view.clone()),
                    sql_mode: ddl.sql_mode,
                    ..Default::default()
                },
            )?])
            .await
            .map_err(io)?;
    }
    state.bootstrapped = true;
    publish(writer, state, writer.meta.resolved, progress).await
}
async fn snapshot(
    writer: &mut Writer,
    state: &mut State,
    up: &mut Option<MySqlConnection>,
    pd: &mut Pd,
    control: &mut Control,
    progress: &watch::Receiver<u64>,
) -> Result<()> {
    if state.snapshot_done {
        return Ok(());
    }
    if state.table >= state.catalog.tables.len() {
        state.snapshot_done = true;
        writer.begin().await.map_err(io)?;
        return publish(writer, state, state.baseline, progress).await;
    }
    let up = upstream(up, control).await?;
    sqlx::query("SET SESSION tidb_snapshot=?")
        .bind(state.baseline.to_string())
        .execute(&mut *up)
        .await?;
    while state.table < state.catalog.tables.len() {
        if control.stopped() {
            return Err(Stopped.into());
        }
        pd.protect(
            &format!("{}:redo:{}", state.cluster_id, writer.meta.id),
            state.source_ts,
        )
        .await?;
        let table = state.catalog.tables[state.table].table()?;
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let definitions = schema["partition"]["definitions"].as_array();
        let partition = definitions.and_then(|p| p.get(state.partition));
        let name = partition.and_then(|p| p["name"]["O"].as_str());
        let physical = partition.and_then(|p| p["id"].as_i64()).unwrap_or(table.id);
        let batch = crate::snapshot::capture_batch(
            up,
            &table,
            name,
            crate::snapshot::Position::Key(state.cursor.as_deref()),
            state.limit,
            control.sorter.batch_bytes(),
        )
        .await?;
        let count = batch.rows.len();
        if !batch.exhausted {
            state.limit = state.limit.min(count.max(1));
        }
        let mut accepted = Vec::new();
        for from in &batch.sources {
            accepted.push(!control.event_filter.snapshot(up, &table, from).await?);
        }
        let copied = accepted.iter().filter(|keep| **keep).count();
        let records = batch
            .rows
            .into_iter()
            .enumerate()
            .filter(|(i, _)| accepted[*i])
            .map(|(i, (sql, wire))| {
                Record::from_values(
                    &table,
                    state.baseline,
                    state.baseline,
                    physical,
                    Some(&sql),
                    None,
                    Some(&wire),
                    None,
                    None,
                )?
                .with_char_values(batch.audits.get(i).cloned())
            })
            .collect::<Result<Vec<_>>>()?;
        writer.begin().await.map_err(io)?;
        writer.append(records).await.map_err(io)?;
        state.copied += copied as u64;
        state.cursor = batch.next;
        if batch.exhausted {
            state.partition += 1;
            state.cursor = None;
            if state.partition >= definitions.map_or(1, Vec::len) {
                state.table += 1;
                state.partition = 0;
                state.limit = state.limit.min(256);
            }
        }
        let resolved = if state.table == state.catalog.tables.len() {
            state.snapshot_done = true;
            state.baseline
        } else {
            writer.meta.resolved
        };
        publish(writer, state, resolved, progress).await?;
        log::info!(
            "redo snapshot copied={} table={} resolved={resolved}",
            state.copied,
            table.qualified
        );
    }
    sqlx::query("SET SESSION tidb_snapshot=0")
        .execute(up)
        .await?;
    Ok(())
}
#[allow(clippy::too_many_arguments)]
async fn dml(
    writer: &mut Writer,
    tables: &[Table],
    checkpoint: u64,
    ts: u64,
    pipeline: &mut crate::pipeline::Pipeline,
    up: &mut Option<MySqlConnection>,
    pd: &mut Pd,
    control: &mut Control,
    jobs: &Table,
) -> Result<()> {
    let started = std::time::Instant::now();
    let mut written = 0;
    let mut has_deferred = false;
    for deferred in [false, true] {
        if deferred && !has_deferred {
            break;
        }
        let mut after = Vec::new();
        loop {
            if control.stopped() {
                return Err(Stopped.into());
            }
            control.maintain(pd, &pipeline.feed, checkpoint).await?;
            let rows = pipeline.store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            let mut records = BTreeMap::<Option<usize>, Vec<Record>>::new();
            for row in rows {
                if row.key.starts_with(&jobs.prefix) {
                    continue;
                }
                let table = tables
                    .iter()
                    .find(|t| t.matches_key(&row.key))
                    .context("redo row is outside captured tables")?;
                let plan = control
                    .event_filter
                    .plan(
                        table,
                        &row,
                        &mut pipeline.store,
                        &control.integrity,
                        &control.upstream,
                        control.output_raw_change_event,
                    )
                    .await?;
                has_deferred |= plan.has_deferred();
                let Some(row) = plan.emitted(&row, deferred) else {
                    continue;
                };
                let old_keys = if row.old_value.is_empty() {
                    None
                } else if table.virtual_key() && !table.integer && !table.common {
                    Some(crate::snapshot::old_key(upstream(up, control).await?, table, &row).await?)
                } else {
                    Some(table.key_values(&row.key, &row.old_value)?)
                };
                if let Some(record) = Record::row(table, &row, old_keys)? {
                    let destination = writer.destination(table.id, &row.key);
                    let values = if table.audit.is_empty() || row.op_type == 2 {
                        None
                    } else {
                        crate::audit::at_row(upstream(up, control).await?, table, &row).await?
                    };
                    let record = record.with_char_values(values)?;
                    if !table.audit.is_empty() {
                        // Audit values can exceed the raw row size. Keep a single
                        // such frame in memory, inside the same unpublished txn.
                        if !records.is_empty() {
                            for (destination, records) in std::mem::take(&mut records) {
                                written += records.len() as u64;
                                writer
                                    .append_capture_rows(ts, records, destination)
                                    .await
                                    .map_err(io)?;
                            }
                        }
                        writer
                            .append_on(vec![record], destination)
                            .await
                            .map_err(io)?;
                        written += 1;
                    } else {
                        records.entry(destination).or_default().push(record);
                    }
                }
            }
            for (destination, records) in records {
                written += records.len() as u64;
                writer
                    .append_capture_rows(ts, records, destination)
                    .await
                    .map_err(io)?;
            }
        }
    }
    control
        .stats
        .telemetry
        .record("redo_append", started.elapsed(), true, written, 0);
    Ok(())
}
async fn ddl(
    writer: &mut Writer,
    state: &mut State,
    ts: u64,
    job: Value,
    up: &mut Option<MySqlConnection>,
    pd: &mut Pd,
    control: &mut Control,
) -> Result<()> {
    let filter = state.catalog.filter.compile()?;
    let mut prepared = state.catalog.clone();
    let mut changes = catalog::plan(&mut prepared, &filter, &job, ts)
        .map_err(|e| e.context(ddl::Fatal(format!("redo DDL at {ts}"))))?;
    let ignored_object = catalog::delivery(
        &mut prepared,
        &mut changes,
        &job,
        &control.event_filter,
        control.bdr_mode,
    )?;
    if changes.iter().any(|change| change.execute)
        || !ignored_object && catalog::object_job(&filter, &job).is_some()
    {
        let old = changes
            .iter()
            .filter_map(|change| {
                state
                    .catalog
                    .tables
                    .iter()
                    .find(|member| member.key == change.key)
            })
            .map(|member| member.table())
            .collect::<Result<Vec<_>>>()?;
        let blocked = ddl::blocked_tables(&job, &old.iter().collect::<Vec<_>>())?;
        writer
            .start_ddl(ts, &job, &state.catalog, &blocked, control, pd)
            .await
            .map_err(io)?;
    }
    if let Some(db) = catalog::object_job(&filter, &job) {
        // A database event does not need a selected table. Keep it on the same
        // transaction frontier as DML, including CREATE/DROP of empty schemas.
        let mut before = changes
            .iter()
            .map(|change| {
                prepared
                    .tables
                    .iter()
                    .find(|member| member.key == change.key)
                    .context("missing database DDL member")
                    .map(|member| member.schema.clone())
            })
            .collect::<Result<Vec<_>>>()?;
        let ddl = crate::schema_ddl::prepare_routed(&job, ts, &prepared.table_route)?;
        if job["type"] == 2 {
            for view in &state.catalog.views {
                let (schema, name) = crate::view_ddl::name(view)?;
                if schema.eq_ignore_ascii_case(db) {
                    before.push(serde_json::json!({"db_name":schema,"table_name":name,"view":view["binlog"]["TableInfo"]["view"]}));
                }
            }
        }
        if crate::view_ddl::is_view(&job) {
            state
                .reservations
                .insert((ddl.table.target_db().into(), ddl.table.target_name().into()));
        }
        if !ignored_object {
            writer
                .append(vec![Record::ddl(
                    ddl.table.target_db(),
                    ddl.table.target_name(),
                    0,
                    ts,
                    job["type"].as_u64().context("missing object DDL kind")?,
                    &ddl.query,
                    Extension {
                        before,
                        sql_mode: ddl.sql_mode,
                        table_route: prepared.table_route.clone(),
                        job: Some(job.clone()),
                        ..Default::default()
                    },
                )?])
                .await
                .map_err(io)?;
        }
        for change in changes {
            prepared
                .tables
                .iter_mut()
                .find(|member| member.key == change.key)
                .unwrap()
                .set(&change.ddl.table)?;
        }
        state.catalog = prepared;
        state.source_ts = ts;
        return Ok(());
    }
    if job["type"] == 42 {
        let before = changes
            .iter()
            .map(|c| {
                prepared
                    .tables
                    .iter()
                    .find(|m| m.key == c.key)
                    .unwrap()
                    .table()
            })
            .collect::<Result<Vec<_>>>()?;
        crate::exchange::Exchange::from_job(&job)?
            .pair(&before)
            .map_err(|e| ddl::Fatal(format!("redo EXCHANGE: {e:#}")))?;
    }
    let execute = changes.iter().filter(|c| c.execute).collect::<Vec<_>>();
    let feed = format!("{}:redo:{}", state.cluster_id, writer.meta.id);
    let mut totals = BTreeMap::new();
    for change in &execute {
        let old = prepared
            .tables
            .iter()
            .find(|m| m.key == change.key)
            .context("missing DDL proof member")?
            .table()?;
        if !prepared
            .tables
            .iter()
            .find(|m| m.key == change.key)
            .unwrap()
            .filtered_data
            && (job["type"] == 42 || crate::ddl_audit::required(&old, &change.ddl.table)?)
        {
            let up = upstream(up, control).await?;
            if totals.is_empty() {
                sqlx::query("SET SESSION tidb_snapshot=?")
                    .bind(ts.to_string())
                    .execute(&mut *up)
                    .await?;
            }
            control.maintain(pd, &feed, state.source_ts).await?;
            let count: u64 = sqlx::query_scalar(&format!(
                "SELECT CAST(COUNT(*) AS UNSIGNED) FROM {}",
                change.ddl.table.qualified
            ))
            .fetch_one(&mut *up)
            .await?;
            totals.insert(change.key, count);
        }
    }
    let databases = execute
        .iter()
        .map(|c| c.ddl.table.target_db().to_owned())
        .collect::<BTreeSet<_>>();
    for db in databases {
        writer
            .append(vec![Record::ddl(
                &db,
                "",
                0,
                ts,
                1,
                &format!("CREATE DATABASE IF NOT EXISTS {}", quote(&db)),
                Extension::default(),
            )?])
            .await
            .map_err(io)?;
    }
    let kind = job["type"].as_u64().context("missing DDL kind")?;
    if matches!(kind, 14 | 42 | 47) && !execute.is_empty() {
        let mut before = Vec::new();
        let mut after = Vec::new();
        let mut initial = Vec::new();
        let mut final_names = Vec::new();
        let mut ddl_totals = Vec::new();
        for change in &execute {
            let old = prepared
                .tables
                .iter()
                .find(|m| m.key == change.key)
                .unwrap()
                .table()?;
            let temporary = format!(
                "{}._ticdc_rs_rename_{}_{}",
                quote(old.target_db()),
                ts,
                change.key
            );
            initial.push(format!("{} TO {temporary}", old.target_qualified()));
            final_names.push(format!(
                "{temporary} TO {}",
                change.ddl.table.target_qualified()
            ));
            before.push(serde_json::from_str(&old.fingerprint)?);
            after.push(serde_json::from_str(&change.ddl.table.fingerprint)?);
            ddl_totals.push(totals.get(&change.key).copied());
        }
        initial.extend(final_names);
        let first = &execute[0].ddl.table;
        writer
            .append(vec![Record::ddl(
                first.target_db(),
                first.target_name(),
                first.id,
                ts,
                kind,
                &if kind == 42 {
                    execute[0].ddl.query.clone()
                } else {
                    format!("RENAME TABLE {}", initial.join(","))
                },
                Extension {
                    before,
                    after,
                    table_route: prepared.table_route.clone(),
                    job: Some(job.clone()),
                    sql_mode: execute[0].ddl.sql_mode,
                    ddl_totals: ddl_totals.iter().any(Option::is_some).then_some(ddl_totals),
                    ..Default::default()
                },
            )?])
            .await
            .map_err(io)?;
    } else {
        for change in execute {
            let before = prepared
                .tables
                .iter()
                .find(|m| m.key == change.key)
                .unwrap()
                .schema
                .clone();
            let table = &change.ddl.table;
            writer
                .append(vec![Record::ddl(
                    table.target_db(),
                    table.target_name(),
                    table.id,
                    ts,
                    change.ddl.job["type"].as_u64().unwrap(),
                    &change.ddl.query,
                    Extension {
                        before: vec![before],
                        after: vec![serde_json::from_str(&table.fingerprint)?],
                        sql_mode: change.ddl.sql_mode,
                        table_route: prepared.table_route.clone(),
                        job: Some(change.ddl.job.clone()),
                        ddl_totals: totals.get(&change.key).map(|n| vec![Some(*n)]),
                        ..Default::default()
                    },
                )?])
                .await
                .map_err(io)?;
        }
    }
    for change in changes.iter().filter(|c| totals.contains_key(&c.key)) {
        let mut scan =
            crate::ddl_audit::Scan::new(&change.ddl.table, control.sorter.batch_bytes())?;
        let mut seen = 0u64;
        loop {
            if control.stopped() {
                return Err(Stopped.into());
            }
            control.maintain(pd, &feed, state.source_ts).await?;
            let Some(chunk) = scan.next(upstream(up, control).await?).await? else {
                break;
            };
            seen = seen
                .checked_add(chunk.rows.len() as u64)
                .context("DDL proof count overflow")?;
            if let Some(total) = chunk.total {
                ensure!(
                    total == totals[&change.key] && seen == total,
                    "DDL proof source row count changed"
                );
            }
            writer
                .append(vec![Record::ddl_proof(&change.ddl.table, ts, chunk)?])
                .await
                .map_err(io)?;
        }
    }
    if !totals.is_empty() {
        let up = upstream(up, control).await?;
        sqlx::query("SET SESSION tidb_snapshot=0")
            .execute(&mut *up)
            .await?;
    }
    for change in changes {
        if change.execute {
            state.reservations.insert((
                change.ddl.table.target_db().into(),
                change.ddl.table.target_name().into(),
            ));
        }
        if change.remove {
            prepared.tables.retain(|m| m.key != change.key);
        } else {
            prepared
                .tables
                .iter_mut()
                .find(|m| m.key == change.key)
                .unwrap()
                .set(&change.ddl.table)?;
        }
    }
    state.catalog = prepared;
    state.source_ts = ts;
    Ok(())
}
pub struct Capture {
    config: Config,
    location: Location,
    pd: Pd,
    up: Option<MySqlConnection>,
    jobs: Table,
    writer: Writer,
    state: State,
}
pub async fn run(
    config: Config,
    spec: Spec,
    settings: Settings,
    control: Control,
    no_apply: bool,
) -> Result<()> {
    Capture::open(config, spec, settings, no_apply)
        .await?
        .run(control, no_apply, None)
        .await
}
impl Capture {
    pub async fn open(
        config: Config,
        spec: Spec,
        settings: Settings,
        no_apply: bool,
    ) -> Result<Self> {
        let Settings {
            location,
            quota,
            owner,
            retention,
            native_gc,
            compression,
            flush_concurrency,
        } = settings;
        let root = &location.root;
        spec.compile()?;
        let (mut pd, up, jobs) = source(&config).await?;
        let existing = if location.s3 {
            location
                .client()
                .await?
                .root()
                .await?
                .and_then(|root| root.meta)
        } else if root.join("archive.sqlite").is_file() {
            let mut reader = super::archive::Reader::open(root).await?;
            reader.meta().await.ok()
        } else {
            None
        };
        let initial = if existing.is_none() {
            Some(initial(&config, spec.clone(), &mut pd, owner.clone()).await?)
        } else {
            None
        };
        let initializing_gc = initial
            .as_ref()
            .map(|meta| format!("{}:redo:{}", pd.cluster_id, meta.id));
        let mut writer = match Writer::open_location(&location, initial, quota).await {
            Ok(writer) => writer,
            Err(error) => {
                if let Some(owner) = initializing_gc {
                    if let Err(release) = pd.release(&owner).await {
                        log::warn!(
                            "release failed redo archive initialization GC protection: {release:#}"
                        );
                    }
                }
                return Err(error);
            }
        };
        if let Some(owner) = initializing_gc
            .filter(|owner| *owner != format!("{}:redo:{}", pd.cluster_id, writer.meta.id))
        {
            // Another initializer may have published this archive first.
            pd.release(&owner).await?;
        }
        writer.retention_seconds = retention;
        writer.native_gc = native_gc;
        writer.spool_quota = config.redo_spool_quota;
        writer.compression = compression;
        writer.flush_concurrency = flush_concurrency;
        let mut state: State = serde_json::from_value(writer.meta.capture.clone())?;
        if let Some(owner) = &state.owner {
            pd.attribute_gc_metrics(
                format!("{}:redo:{}", state.cluster_id, writer.meta.id),
                owner.clone(),
            );
        }
        ensure!(
            state.syncpoint == config.syncpoint,
            "redo syncpoint configuration cannot change while continuing an archive"
        );
        ensure!(
            state
                .native_timezone
                .as_deref()
                .map(crate::sql_timestamp::zone)
                .transpose()?
                .unwrap_or(chrono_tz::UTC)
                == crate::sql_timestamp::sink_zone(&config.downstream)?,
            "redo native time zone cannot change while continuing an existing archive"
        );
        state.integrity = config.integrity.clone();
        state.event_filter = config.event_filter.clone();
        state.output_raw_change_event = config.output_raw_change_event;
        state.bdr_mode = config.bdr_mode;
        state.compression = compression;
        state.scheduler = super::scheduler::Spec::for_config(&config);
        state.collector_batch_count = config.redo_collector_batch_count;
        ensure!(
            state.cluster_id == pd.cluster_id
                && state.catalog.filter == spec
                && state.catalog.force_replicate == config.force_replicate
                && state.catalog.table_route == config.table_route
                && state.snapshot == config.snapshot
                && state.owner == owner,
            "redo source cluster/filter/snapshot/force binding changed"
        );
        if !no_apply {
            let mut target = reqwest::Url::parse(&config.downstream)?;
            let _ = target.set_password(None);
            let target = target.to_string();
            ensure!(writer.meta.checkpoint == writer.meta.base || state.delivery_binding.as_ref() == Some(&target),
            "redo delivery binding changed after checkpoint advancement; use --no-apply and standalone redo apply to restore another target");
            state.delivery_binding = Some(target);
            writer.begin().await.map_err(io)?;
            writer
                .commit(
                    serde_json::to_value(&state)?,
                    writer.meta.resolved,
                    writer.meta.checkpoint,
                )
                .await
                .map_err(io)?;
        }

        pd.protect(
            &format!("{}:redo:{}", state.cluster_id, writer.meta.id),
            state.source_ts,
        )
        .await?;
        if config.authority.is_some() {
            if let Some((parent, _)) = state
                .owner
                .as_deref()
                .and_then(|owner| owner.rsplit_once("/redo/"))
            {
                for prefix in crate::gc_scope::temporary_prefixes(parent) {
                    if let Err(error) = pd.release_prefix(&prefix).await {
                        log::warn!("redo temporary GC cleanup: {error:#}");
                    }
                }
            }
        }
        Ok(Self {
            config,
            location,
            pd,
            up,
            jobs,
            writer,
            state,
        })
    }
    pub async fn run(
        self,
        mut control: Control,
        no_apply: bool,
        observer: Option<Arc<super::managed::Delivery>>,
    ) -> Result<()> {
        let Self {
            config,
            location,
            mut pd,
            mut up,
            mut jobs,
            mut writer,
            mut state,
        } = self;
        control.configure(&config);
        control.configure_redo_collector(state.collector_batch_count)?;
        control.bind_source(&pd)?;
        let _default_balance = config
            .authority
            .as_ref()
            .filter(|_| state.scheduler.is_some())
            .map(|authority| {
                crate::source::default_balance::Task::start(
                    authority.clone(),
                    control.stop_receiver(),
                    format!("{}:redo:{}", state.cluster_id, writer.meta.id),
                )
            });
        control.default_balance = _default_balance.as_ref().map(|task| task.gate.clone());
        let filter = state.catalog.filter.compile()?;
        if let Some(observer) = &observer {
            observer.bind(&writer.meta.id, writer.meta.checkpoint);
        }
        let (progress_tx, progress) = watch::channel(writer.meta.checkpoint);
        let mut progress_tx = (!no_apply).then_some(progress_tx);
        let mut delivery = tokio::task::JoinSet::new();
        let mut finished = false;
        let mut adaptive = crate::source::adaptive::Scheduler::with_default_balance(
            control.default_balance.clone(),
        );
        let mut adaptive_at = std::time::Instant::now();
        let mut source_resume: Option<Box<crate::source::Resume>> = None;
        let mut delivery_window = config
            .redo_flush_interval
            .map(|interval| crate::storage::Window::new(interval, config.sorter.batch_bytes()));
        loop {
            let result = async {
                let feed = format!("{}:redo:{}", state.cluster_id, writer.meta.id);
                if let Some(authority)=&config.authority {
                    while super::topology::waiting(authority,&feed).await? {
                        control.maintain(&mut pd,&feed,state.source_ts).await?;
                        tokio::select!{_=control.cancelled()=>return Err(Stopped.into()),_=tokio::time::sleep(Duration::from_millis(250))=>{}}
                    }
                }
                // An operator can commit a layout while the initial Region
                // scan is in flight. Retry that CAS conflict at the published
                // boundary, just like a later source reconfiguration. Keep
                // SQL delivery behind successful source initialization.
                if super::scheduler::source(&config, &feed, &state.catalog,&writer.meta).await? {return Ok(());}
                if let Some(progress_tx) = progress_tx.take() {
                    let location = writer.delivery_location(&location);
                    let downstream = config.downstream.clone();
                    let stop = control.stop_receiver();
                    let batch = config.sorter.batch_bytes();
                    let disk_bytes = config.sorter.replay_budget();
                    let preserve_transactions = config.txn_order_tables.is_some();
                    let managed = state.owner.is_some();
                    let authority = config.authority.clone();
                    let observer = observer.clone();
                    let target_ts = config.target_ts;
                    delivery.spawn(async move {
                        super::apply::follow_monitored(
                            &location,
                            &downstream,
                            super::apply::Options {
                                bytes: batch,
                                start: None,
                                preserve_transactions,
                                disk_bytes,
                            },
                            stop,
                            Some(progress_tx),
                            observer,
                            managed,
                            target_ts,
                            authority,
                        )
                        .await
                    });
                }
                pd.protect(&feed, state.source_ts).await?;
                bootstrap(&mut writer, &mut state, &mut pd, &mut control, &progress).await?;
                snapshot(
                    &mut writer,
                    &mut state,
                    &mut up,
                    &mut pd,
                    &mut control,
                    &progress,
                )
                .await?;
                control.check_finished(state.source_ts)?;
                let mut tables = state.catalog.tables()?;
                if super::scheduler::source(&config, &feed, &state.catalog,&writer.meta).await? {return Ok(());}
                let mut refs = tables.iter().filter(|t| t.present()).collect::<Vec<_>>();
                refs.push(&jobs);
                let mut database_names =
                    crate::database_names::Names::at(pd.clone(), state.source_ts).await?;
                let mut puller = Puller::connect_cached(
                    &mut pd,
                    &refs,
                    state.source_ts,
                    true,
                    &feed,
                    &mut control,
                    source_resume.take().map(|resume| *resume),
                )
                .await?;
                writer.routing = match (&config.authority, state.owner.as_deref()) {
                    (Some(authority), Some(owner)) => Some(
                        super::distributed::Routing::load(authority, &feed, &location, owner)
                            .await?,
                    ),
                    _ => None,
                };
                let mut maintenance = std::time::Instant::now();
                if config.redo_flush_interval.is_some() {
                    puller.swap_delivery_window(&mut delivery_window);
                }
                let mut retain_create = false;
                let result = async {
                    'stream: loop {
                        let sink_checkpoint = *progress.borrow();
                        control.publish_checkpoint(sink_checkpoint);
                        control.check_finished(state.source_ts)?;
                        control.maintain(&mut pd, &feed, state.source_ts).await?;
                        if adaptive_at.elapsed() >= crate::source::adaptive::PERIOD {
                            adaptive_at = std::time::Instant::now();
                            if let (Some(authority), Some(routing)) =
                                (&config.authority, &writer.routing)
                            {
                                routing.check().await?;
                                let mut statuses = routing.statuses(writer.meta.resolved);
                                let captures = authority.captures().await?;
                                let (plan, revision) =
                                    crate::source::layout::Plan::load(authority, &feed).await?;
                                let default_tick = adaptive.default_due();
                                let count = super::scheduler::default_count(
                                    &tables,
                                    &plan,
                                    &statuses,
                                    &captures,
                                    config.balance_move_batch_size,
                                    default_tick,
                                )?;
                                let mut next = None;
                                if let Some(spec) = config.region_split.as_ref() {
                                    let allowed = tables
                                        .iter()
                                        .filter_map(|t| {
                                            match crate::source::regions::splittable(
                                                t,
                                                config.region_split.as_ref(),
                                            ) {
                                                Ok(true) => Some(Ok(t.id)),
                                                Ok(false) => None,
                                                Err(error) => Some(Err(error)),
                                            }
                                        })
                                        .collect::<Result<BTreeSet<_>>>()?;
                                    statuses.retain(|s| allowed.contains(&s.table));
                                    adaptive.refresh(&mut pd, &plan, spec).await?;
                                    if let Some(spec) = state.scheduler.as_mut() {
                                        spec.regions = adaptive.regions.clone();
                                        spec.weights = adaptive.weights.clone();
                                        spec.written_at = adaptive.written_at;
                                    }
                                    let (physical, logical) = pd.tso().await?;
                                    next = adaptive.plan(
                                        spec,
                                        &plan,
                                        &statuses,
                                        &captures,
                                        (physical as u64) << 18 | logical as u64,
                                    )?;
                                }
                                let next = next.or(count);
                                if let Some(next) = next {
                                    adaptive.record_tick();
                                    for table in &tables {
                                        if let Some(layout) = next.tables.get(&table.id) {
                                            layout.validate(table)?;
                                        }
                                    }
                                    let Some(admission) = authority
                                        .try_admit(&crate::source::layout::key(&feed))
                                        .await?
                                    else {
                                        continue 'stream;
                                    };
                                    if crate::source::layout::Plan::load(&admission.authority, &feed)
                                        .await?
                                        .1
                                        != revision
                                    {
                                        continue 'stream;
                                    }
                                    super::topology::stage(&admission.authority,&writer.meta,&next,revision,"adaptive").await?;
                                    return Err(crate::source::remote::Reconfigure(
                                        "adaptive redo source layout changed",
                                    )
                                    .into());
                                }
                            }
                        }
                        if maintenance.elapsed() >= Duration::from_secs(10) {
                            let checkpoint = (*progress.borrow()).min(writer.meta.resolved);
                            writer.checkpoint(checkpoint).await.map_err(io)?;
                            maintenance = std::time::Instant::now();
                        }
                        let Some(resolved) = puller.next(&mut control).await? else {
                            return Ok::<_, anyhow::Error>(());
                        };
                        if resolved == puller.pipeline.checkpoint {
                            continue;
                        }
                        // Only committed publications retire sorter records and
                        // advance the GC protection point. Share the archive
                        // commit across a bounded DML prefix. A DDL always begins
                        // a separate publication.
                        let mut pending = None;
                        let mut pending_count = 0;
                        let mut pending_since = std::time::Instant::now();
                        loop {
                            let next = if let Some(after) = pending {
                                puller.pipeline.store.next_stamp(after, resolved).await?
                            } else {
                                puller.pipeline.store.first(resolved).await?
                            };
                            let Some(ts) = next else { break };

                            let mut after = Vec::new();
                            let mut change = None;
                            loop {
                                let rows = puller
                                    .pipeline
                                    .store
                                    .batch(ts, &after, Some(&jobs.prefix))
                                    .await?;
                                if rows.is_empty() {
                                    break;
                                }
                                after = rows.last().unwrap().key.clone();
                                for row in rows {
                                    if let Some(job) = ddl::read_job(&row, &jobs)? {
                                        let job = database_names.catalog_job(job, &pd, &filter).await?;
                                        if catalog::object_job(&filter, &job).is_none()
                                            && !catalog::relevant_job(
                                                &state.catalog,
                                                &filter,
                                                &job,
                                                ts,
                                            )?
                                        {
                                            continue;
                                        }
                                        ensure!(
                                            change.is_none(),
                                            "multiple redo DDL jobs share a commit timestamp"
                                        );
                                        change = Some(job);
                                    }
                                }
                            }
                            if let Some(job) = change {
                                let create = matches!(job["type"].as_u64(), Some(3 | 60));
                                if let Some(last) = pending.take() {
                                    state.source_ts = last;
                                    publish(&mut writer, &state, last, &progress).await?;
                                    puller.pipeline.acknowledge(last).await?;
                                    pending_count = 0;
                                }
                                writer.begin().await.map_err(io)?;
                                dml(
                                    &mut writer,
                                    &tables,
                                    state.source_ts,
                                    ts,
                                    &mut puller.pipeline,
                                    &mut up,
                                    &mut pd,
                                    &mut control,
                                    &jobs,
                                )
                                .await?;
                                ddl(
                                    &mut writer,
                                    &mut state,
                                    ts,
                                    job,
                                    &mut up,
                                    &mut pd,
                                    &mut control,
                                )
                                .await?;
                                writer.finish_ddl(&mut control, &mut pd).await.map_err(io)?;
                                publish(&mut writer, &state, ts, &progress).await?;
                                puller.pipeline.acknowledge(ts).await?;
                                // Publish the real DDL and its source state before
                                // retaining or extending any local subscription.
                                let updated = state.catalog.tables()?;
                                let same_spans = crate::source::same_subscriptions(&tables, &updated);
                                if same_spans {
                                    tables = updated;
                                    continue;
                                }
                                if create && config.redo_table_scheduling && config.region_split.is_none() {
                                    // The published CREATE is durable. The scheduler
                                    // commits only new physical domains; reuse live
                                    // old source paths if its exact additive marker
                                    // and previous geometry still match.
                                    let staged = super::scheduler::source(&config,&feed,&state.catalog,&writer.meta).await?;
                                    if !staged {
                                        let mut refs=updated.iter().filter(|t|t.present()).collect::<Vec<_>>();
                                        refs.push(&jobs);
                                        if puller.extend_redo_create(&refs,ts,&mut control).await? {
                                            tables=updated;
                                            writer.routing=match (&config.authority,state.owner.as_deref()) {
                                                (Some(authority),Some(owner))=>Some(super::distributed::Routing::load(authority,&feed,&location,owner).await?),
                                                _=>None,
                                            };
                                            if puller.pipeline.frontier()<resolved {continue 'stream;}
                                            continue;
                                        }
                                    }
                                    retain_create=true;
                                    return Ok(());
                                }
                                if !puller.can_extend()
                                    || config.region_split.is_some()
                                    || config.redo_table_scheduling
                                {
                                    return Ok(());
                                }
                                let upcoming = if puller.can_prefetch() {
                                    catalog::lookahead::creates(
                                        &state.catalog,
                                        &database_names,
                                        &filter,
                                        &jobs,
                                        &mut puller.pipeline.store,
                                        ts,
                                        resolved,
                                    )
                                    .await?
                                } else {
                                    Vec::new()
                                };
                                let mut refs =
                                    updated.iter().filter(|t| t.present()).collect::<Vec<_>>();
                                refs.push(&jobs);
                                if puller.extend(&refs, ts, &upcoming, &mut control).await? {
                                    tables = updated;
                                    if puller.pipeline.frontier() < resolved {
                                        continue 'stream;
                                    }
                                    continue;
                                }
                                return Ok(());
                            }
                            if pending.is_none() {
                                writer.begin().await.map_err(io)?;
                                pending_since = std::time::Instant::now();
                            }
                            dml(
                                &mut writer,
                                &tables,
                                state.source_ts,
                                ts,
                                &mut puller.pipeline,
                                &mut up,
                                &mut pd,
                                &mut control,
                                &jobs,
                            )
                            .await?;
                            pending = Some(ts);
                            pending_count += 1;
                            // Independent managed writer destinations share
                            // the bounded publication. More whole commits per
                            // window amortize range receipts and native files;
                            // keep the same byte bound and explicit flush limit.
                            let (commit_limit, interval) = if writer.routing.is_some() {
                                (128, config.redo_flush_interval.unwrap_or(Duration::from_secs(1)).min(Duration::from_secs(1)))
                            } else {
                                (32, Duration::from_millis(250))
                            };
                            if pending_count >= commit_limit
                                || writer.publication_bytes() >= writer.spool_quota.unwrap_or(u64::MAX).min(4 << 20)
                                || pending_since.elapsed() >= interval
                            {
                                state.source_ts = ts;
                                publish(&mut writer, &state, ts, &progress).await?;
                                puller.pipeline.acknowledge(ts).await?;
                                pending = None;
                                pending_count = 0;
                            }
                        }
                        if pending.is_some() || resolved > state.source_ts {
                            if pending.is_none() {
                                writer.begin().await.map_err(io)?;
                            }
                            state.source_ts = resolved;
                            publish(&mut writer, &state, resolved, &progress).await?;
                            puller.pipeline.acknowledge(resolved).await?;
                        }
                    }
                }
                .await;
                if config.redo_flush_interval.is_some() {
                    // Retain the flush deadline across source topology changes.
                    puller.swap_delivery_window(&mut delivery_window);
                }
                if retain_create && result.is_ok() && !control.stopped() {
                    let mut previous = tables.iter().filter(|t| t.present()).collect::<Vec<_>>();
                    previous.push(&jobs);
                    let updated = state.catalog.tables()?;
                    let mut current = updated.iter().filter(|t| t.present()).collect::<Vec<_>>();
                    current.push(&jobs);
                    source_resume = crate::source::Resume::retain_created(puller, &previous, &current, &control).map(Box::new);
                } else if result
                    .as_ref()
                    .is_err_and(|error| error.is::<crate::source::remote::Reconfigure>())
                    && !control.stopped()
                {
                    // Only the raw input survives. The outer retry restores the published archive.
                    let mut refs = tables.iter().filter(|table| table.present()).collect::<Vec<_>>();
                    refs.push(&jobs);
                    source_resume =
                        crate::source::Resume::retain(puller, &refs, &control).map(Box::new);
                }
                result
            }
            .await;
            match result {
                Ok(()) if control.stopped() => break,
                Ok(()) => {}
                Err(e) if e.is::<Stopped>() => break,
                Err(e) if e.is::<crate::worker::Finished>() => {
                    finished = true;
                    break;
                }
                Err(e) if crate::retry::terminal(&e) => return Err(e),
                Err(e) => {
                    log::warn!(
                        "redo capture retry from published resolved {}: {e:#}",
                        writer.meta.resolved
                    );
                    writer.abort().await.map_err(io)?;
                    writer.routing = None;
                    state = serde_json::from_value(writer.meta.capture.clone())?;
                    state.collector_batch_count = config.redo_collector_batch_count;
                    control.configure_redo_collector(state.collector_batch_count)?;
                    control.publish_checkpoint((*progress.borrow()).min(writer.meta.resolved));
                    let attempt = control.retry_delay(e).await?;
                    let feed = format!("{}:redo:{}", state.cluster_id, writer.meta.id);
                    if !control
                        .retry_wait(attempt, &mut pd, &feed, state.source_ts)
                        .await?
                    {
                        break;
                    }
                    let connected = loop {
                        match source(&config).await {
                            Ok(connected) => break connected,
                            Err(error) => {
                                if crate::retry::terminal(&error) {
                                    return Err(error);
                                }
                                log::warn!("redo source reconnect: {error:#}");
                                control.publish_checkpoint(
                                    (*progress.borrow()).min(writer.meta.resolved),
                                );
                                let attempt = control.retry_delay(error).await?;
                                if !control
                                    .retry_wait(attempt, &mut pd, &feed, state.source_ts)
                                    .await?
                                {
                                    return Ok(());
                                }
                            }
                        }
                    };
                    pd = connected.0;
                    up = connected.1;
                    jobs = connected.2;
                    ensure!(
                        pd.cluster_id == state.cluster_id,
                        "redo source cluster identity changed"
                    );
                }
            }
        }
        writer.abort().await.map_err(io)?;
        // Shutdown only records SQL delivery of an already published prefix.
        // A concurrent source move cannot invalidate that delivery checkpoint.
        writer.routing = None;
        let mut lease = tokio::time::interval(Duration::from_secs(10));
        while !delivery.is_empty() {
            tokio::select! {
                result=delivery.join_next()=>{if let Some(result)=result {result??;}},
                _=lease.tick()=>{pd.protect(&format!("{}:redo:{}",state.cluster_id,writer.meta.id),writer.meta.capture["source_ts"].as_u64().context("missing redo GC watermark")?).await?;}
            }
        }
        let checkpoint = (*progress.borrow()).min(writer.meta.resolved);
        writer.checkpoint(checkpoint).await.map_err(io)?;
        writer.close().await.map_err(io)?;
        if finished {
            return Err(crate::worker::Finished.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod mixed_tests {
    use super::*;
    use crate::redo::{apply, archive};
    use serde_json::json;
    use sqlx::{Connection, Executor};

    #[test]
    fn redo_collector_metadata_preserves_legacy_state_and_round_trips_zero_update_and_removal() {
        let catalog = Catalog {
            catalog_version: 1,
            filter: Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        let legacy = json!({"cluster_id":7,"catalog":catalog,"baseline":10,"source_ts":20,
            "snapshot":false,"bootstrapped":true,"snapshot_done":true,"table":0,"partition":0,
            "cursor":null,"limit":256,"copied":0,"delivery_binding":null,"owner":null,"reservations":[]});
        let mut state: State = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(state.collector_batch_count, None);
        assert_eq!(serde_json::to_value(&state).unwrap(), legacy);
        for count in [0, 3, 8192] {
            state.collector_batch_count = Some(count);
            let encoded = serde_json::to_value(&state).unwrap();
            let mut expected = legacy.clone();
            expected["collector_batch_count"] = json!(count);
            assert_eq!(encoded, expected);
            let restored: State = serde_json::from_value(encoded.clone()).unwrap();
            assert_eq!(restored.collector_batch_count, Some(count));
            // The independent drain reads the same published metadata field.
            assert_eq!(
                crate::source::collector_batch::Spec::redo_count(&encoded["collector_batch_count"])
                    .unwrap(),
                Some(count)
            );
        }
        state.collector_batch_count = None;
        assert_eq!(serde_json::to_value(&state).unwrap(), legacy);
        let mut invalid = legacy;
        invalid["collector_batch_count"] = json!(-1);
        assert!(serde_json::from_value::<State>(invalid.clone()).is_err());
        invalid["collector_batch_count"] = json!(8193);
        assert!(crate::source::collector_batch::Spec::redo_count(
            &invalid["collector_batch_count"]
        )
        .is_err());
    }
    #[tokio::test]
    #[ignore = "requires disposable MySQL and PD/STATUS through MIXED_TEST_* variables"]
    async fn mixed_tso_publication_and_replay_keep_old_rows_before_ddl_through_failure() {
        let target = std::env::var("MIXED_TEST_TARGET").unwrap();
        let mut down = MySqlConnection::connect(&target).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        let mut pd = Pd::connect(&std::env::var("MIXED_TEST_PD").unwrap())
            .await
            .unwrap();
        let (physical, logical) = pd.tso().await.unwrap();
        let ts = ((physical as u64) << 18) | logical as u64;
        let token = uuid::Uuid::new_v4().simple().to_string();
        let db = format!("redo_mixed_{token}");
        let mut job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        job["type"] = json!(12);
        job["schema_name"] = json!(db);
        job["query"] = json!(format!(
            "ALTER TABLE {}.items CHANGE COLUMN v renamed LONGTEXT NULL",
            quote(&db)
        ));
        job["binlog"]["TableInfo"]["cols"]
            .as_array_mut()
            .unwrap()
            .truncate(2);
        let before = Table::from_value(&job["binlog"]["TableInfo"], &db, "items").unwrap();
        job["binlog"]["TableInfo"]["cols"][1]["name"] = json!({"O":"renamed","L":"renamed"});
        down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        down.execute(before.create_sql(0).unwrap().as_str())
            .await
            .unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            table_route: Default::default(),
            filter: Spec {
                rules: vec![format!("{db}.*")],
                case_sensitive: true,
            },
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: Vec::new(),
        };
        catalog.add(&before).unwrap();
        let mut state = State {
            scheduler: None,
            collector_batch_count: None,
            syncpoint: None,
            native_timezone: None,
            integrity: Default::default(),
            event_filter: Default::default(),
            output_raw_change_event: false,
            bdr_mode: false,
            compression: crate::redo::Compression::None,
            cluster_id: pd.cluster_id,
            catalog,
            baseline_databases: None,
            baseline: ts - 1,
            source_ts: ts - 1,
            snapshot: false,
            bootstrapped: true,
            snapshot_done: true,
            table: 0,
            partition: 0,
            cursor: None,
            limit: 256,
            copied: 0,
            delivery_binding: None,
            owner: None,
            reservations: Default::default(),
        };
        let root = std::env::temp_dir().join(format!("redo-mixed-{token}"));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(ts - 1, serde_json::to_value(&state).unwrap()).unwrap()),
            64 << 20,
        )
        .await
        .unwrap();
        let id = writer.meta.id.clone();
        let pipeline_dir = root.join("sorter");
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            ts - 1,
            &token,
            &pipeline_dir,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
        let mut key = before.prefix.clone();
        key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
        let mut value = vec![128, 0, 1, 0, 0, 0, 2, 6, 0];
        value.extend_from_slice(b"before");
        pipeline
            .store
            .committed(&crate::cdcpb::event::Row {
                r#type: crate::cdcpb::event::LogType::Committed as i32,
                op_type: 1,
                key,
                value,
                start_ts: ts - 2,
                commit_ts: ts,
                ..Default::default()
            })
            .await
            .unwrap();
        let (_stop, mut control) = Control::new("mysql://root@127.0.0.1:1".into());
        let jobs = Table::load(
            &reqwest::Client::new(),
            &format!(
                "{}/schema/mysql/tidb_ddl_job",
                std::env::var("MIXED_TEST_STATUS").unwrap()
            ),
            "mysql",
            "tidb_ddl_job",
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        let mut connection = Some(down);
        dml(
            &mut writer,
            &state.catalog.tables().unwrap(),
            state.source_ts,
            ts,
            &mut pipeline,
            &mut connection,
            &mut pd,
            &mut control,
            &jobs,
        )
        .await
        .unwrap();
        ddl(
            &mut writer,
            &mut state,
            ts,
            job,
            &mut connection,
            &mut pd,
            &mut control,
        )
        .await
        .unwrap();
        let mut down = connection.unwrap();
        let (_progress, progress) = watch::channel(ts - 1);
        publish(&mut writer, &state, ts, &progress).await.unwrap();
        drop(writer);
        drop(pipeline);
        let mut reader = archive::Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(ts - 1, ts).await.unwrap(), Some(ts));
        assert_eq!(reader.mixed_boundary(ts).await.unwrap(), Some(1));
        let records = reader.batch(ts, 0, 1 << 20).await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|(_, r)| r.kind().unwrap())
                .collect::<Vec<_>>(),
            vec![1, 2, 2]
        );
        let seq = records.last().unwrap().0;
        reader.close().await.unwrap();
        let location = Location::parse(&format!("file://{}", root.display())).unwrap();
        let (_cancel, cancel) = watch::channel(false);
        let options = apply::Options {
            bytes: 1 << 20,
            start: None,
            preserve_transactions: false,
            disk_bytes: 10 << 30,
        };
        apply::once(
            &location,
            &target,
            options,
            Some(ts - 1),
            cancel.clone(),
            None,
            None,
        )
        .await
        .unwrap();
        let trigger = format!("redo_fault_{token}");
        down.execute(format!("CREATE TRIGGER tidb_cdc.{} BEFORE UPDATE ON tidb_cdc.redo_pending FOR EACH ROW BEGIN IF NEW.id='{}' AND NEW.ts={} AND NEW.seq={} AND NEW.done=1 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='owned redo mixed TSO fault'; END IF; END",quote(&trigger),id,ts,seq).as_str()).await.unwrap();
        let error = apply::once(
            &location,
            &target,
            options,
            None,
            cancel.clone(),
            None,
            None,
        )
        .await
        .err()
        .unwrap();
        assert!(
            format!("{error:#}").contains("owned redo mixed TSO fault"),
            "{error:#}"
        );
        let value: String = sqlx::query_scalar(&format!(
            "SELECT CAST(renamed AS CHAR) FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(value, "before");
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=?")
            .bind(&id)
            .fetch_one(&mut down)
            .await
            .unwrap();
        assert_eq!(cp, ts - 1);
        down.execute(format!("DROP TRIGGER tidb_cdc.{}", quote(&trigger)).as_str())
            .await
            .unwrap();
        down.execute(format!("UPDATE {db}.items SET renamed='repaired' WHERE id=1").as_str())
            .await
            .unwrap();
        // Switching from central replay to ranges must adopt the already
        // committed DML prefix, including when later DDL changed its schema.
        let mut ranged = archive::Reader::open(&root).await.unwrap();
        let mut meta = ranged.meta().await.unwrap();
        meta.capture["owner"] = json!(format!("{}:managed:mixed-ranges:{token}", pd.cluster_id));
        let namespace = super::super::ranges::feed(meta.capture["owner"].as_str().unwrap(), &id);
        sqlx::query("INSERT INTO tidb_cdc.redo_range_progress VALUES(?,'enabled',0,X'',X'',?,?)")
            .bind(&namespace)
            .bind(ts - 1)
            .bind(ts - 1)
            .execute(&mut down)
            .await
            .unwrap();
        assert!(super::super::ranges::rows(
            &mut ranged,
            &mut down,
            &meta,
            ts - 1,
            ts,
            Some(1),
            options,
            &cancel,
            None,
            &target,
            &mut std::collections::HashSet::new(),
        )
        .await
        .unwrap());
        let value: String = sqlx::query_scalar(&format!(
            "SELECT CAST(renamed AS CHAR) FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(value, "repaired");
        ranged.close().await.unwrap();
        sqlx::query("DELETE FROM tidb_cdc.redo_range_progress WHERE feed=?")
            .bind(&namespace)
            .execute(&mut down)
            .await
            .unwrap();
        assert_eq!(
            apply::once(&location, &target, options, None, cancel, None, None)
                .await
                .unwrap(),
            ts
        );
        let value: String = sqlx::query_scalar(&format!(
            "SELECT CAST(renamed AS CHAR) FROM {db}.items WHERE id=1"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(value, "repaired");
        down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await
            .unwrap();
        if let Ok(path) = std::env::var("MIXED_TEST_ARCHIVE_PROOF") {
            std::fs::write(
                path,
                serde_json::to_vec_pretty(
                    &json!({"archive_id":id,"ts":ts,"kinds":[1,2,2],"retained_archive":root}),
                )
                .unwrap(),
            )
            .unwrap();
        } else {
            std::fs::remove_dir_all(root).unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ddl_publication_cancellation_retains_its_lifecycle_signal() {
        assert!(io(Stopped.into()).is::<Stopped>());
        assert!(
            io(super::super::distributed::Retry("source layout changed".into()).into())
                .is::<super::super::distributed::Retry>()
        );
        let changed = anyhow::Error::new(crate::source::remote::Reconfigure("redo layout changed"))
            .context("unpublished redo prefix");
        assert!(io(changed).is::<crate::source::remote::Reconfigure>());
        assert!(io(anyhow::anyhow!("segment could not be persisted")).is::<ddl::Fatal>());
    }

    #[test]
    fn redo_io_context_fatal_error_keeps_the_operation_path_and_os_cause() {
        let error = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound))
            .context("publish staged redo segment /private/archive/unpublished.pending");
        let error = io(error);
        assert!(error.is::<ddl::Fatal>());
        let text = error.to_string();
        assert!(
            text.contains("publish staged redo segment /private/archive/unpublished.pending"),
            "{text}"
        );
        assert!(text.contains("entity not found"), "{text}");
    }
}
