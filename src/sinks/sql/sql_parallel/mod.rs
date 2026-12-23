//! Independent source commits use durable SQL receipts. The coordinator alone
//! publishes a contiguous checkpoint, after every earlier dependency completes.
use crate::{
    catalog::Catalog,
    codec::Table,
    pipeline::Pipeline,
    source::{Pd, Puller},
    worker::{Config, Control, Stopped},
};
use anyhow::{Context, Result};
use sha2::Digest;
use sqlx::MySqlConnection;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};
use tokio::task::JoinSet;

type Flush = Result<(Vec<u64>, u32)>;
type Completed = std::result::Result<Flush, tokio::task::JoinError>;

/// A completed writer releases dependent cache entries at a source-frame
/// boundary, without waiting for the next source heartbeat.
pub(crate) async fn receive(
    puller: &mut Puller,
    control: &mut Control,
    tasks: &mut JoinSet<Flush>,
    completed: &mut Option<Completed>,
    backlog: bool,
) -> Result<Option<u64>> {
    puller
        .next_or_wake(control, async {
            if backlog {
                // Yield once so a ready source frame or housekeeping tick
                // can run before we resume planning the resolved backlog.
                tokio::task::yield_now().await;
            } else if let Some(result) = tasks.join_next().await {
                *completed = Some(result);
            } else {
                std::future::pending::<()>().await;
            }
        })
        .await
}

pub(crate) fn enabled(config: &Config) -> bool {
    !config.span_sinks
        && !config.ordered_transactions
        && config.mq.is_none()
        && config.authority.is_some()
        && crate::sql_transport::Spec::parse(&config.downstream)
            .is_ok_and(|s| s.workers != Some(1) || config.syncpoint.is_some())
}

#[allow(clippy::too_many_arguments)]
async fn local(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    tables: &[Arc<Table>],
    hash: [u8; 32],
    jobs: &Table,
    commits: &[u64],
    pipeline: &mut Pipeline,
    writer: u32,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<()> {
    let pool = control
        .sql_transport
        .pool()
        .context("parallel SQL pool not initialized")?;
    let (mut down, permit) = pool.take().await?.into_parts();
    let role = format!("{}/parallel/{writer}", crate::dispatcher::slot(feed));
    let mut admission = config
        .authority
        .as_ref()
        .context("parallel writer requires ownership")?
        .admit(&role)
        .await?;
    control.authority = Some(admission.authority.clone());
    control.sql_writer.role = Some(role.clone());
    control.sql_writer.scope = Some(format!(
        "{role}:{}",
        config.authority.as_ref().unwrap().epoch
    ));
    let result = async {
        crate::sql_session::claim(
            &mut down,
            control.authority.as_ref(),
            &role,
            Some(pd.cluster_id),
        )
        .await?;
        let refs = tables.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let checkpoint = pipeline.checkpoint;
        let mut batch = crate::sql_writer::Rows {
            feed,
            checkpoint: commits[0] - 1,
            end: *commits.last().unwrap(),
            tables: &refs,
            jobs,
            pipeline,
            catalog: Some(catalog),
            snapshot: config.snapshot,
            catalog_check: crate::sql_writer::CatalogCheck::Full,
            children: Some(commits),
        };
        let result = crate::sql_writer::transact(
            &mut down,
            &mut batch,
            crate::sql_writer::Session {
                feed,
                checkpoint,
                end: commits.last().copied(),
                child_hash: Some(hash),
            },
            control,
            pd,
        )
        .await;
        match result {
            Ok(_) => {
                control.sql_transport.close(&mut down).await?;
                crate::sql_session::release(&mut down, &role).await?;
                pool.put(down, permit).await?;
                Ok(())
            }
            Err(error) => {
                down.abort();
                Err(error)
            }
        }
    }
    .await;
    admission.close().await;
    result
}
#[cfg(test)]
mod heads_test;
mod schedule;
use schedule::Graph;
#[cfg(test)]
#[path = "receipts_test.rs"]
mod receipt_tests;

pub(crate) struct Progress<'a> {
    pub feed: &'a str,
    pub catalog: &'a Catalog,
    pub end: u64,
    pub active_spans: Option<&'a BTreeSet<String>>,
}
#[async_trait::async_trait]
impl crate::sql_writer::Batch for Progress<'_> {
    async fn prepare(&mut self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        let tables = self.catalog.tables()?;
        crate::ddl_job::refresh(
            down,
            self.feed,
            u64::MAX,
            None,
            &tables.iter().collect::<Vec<_>>(),
            control,
        )
        .await
    }

    async fn has_dml(
        &mut self,
        _: &mut MySqlConnection,
        _: &mut Control,
        _: &mut Pd,
    ) -> Result<bool> {
        Ok(false)
    }
    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        _: &mut Control,
        _: &mut Pd,
    ) -> Result<u64> {
        crate::catalog::progress_retaining(
            tx,
            self.feed,
            self.catalog,
            self.end,
            self.active_spans,
        )
        .await?;
        retire_receipts(tx, self.feed, self.end).await?;
        Ok(0)
    }
}
// Native startup can omit source commits already covered by table markers.
// They have no graph nodes, but their receipts belong to the published prefix.
async fn retire_receipts(down: &mut MySqlConnection, feed: &str, through: u64) -> Result<()> {
    let mut after = 0;
    loop {
        // Consistent reads and exact-key deletes avoid locking a later child's
        // receipt or the gap in which that still-running child will insert.
        let stamps: Vec<u64> = sqlx::query_scalar(
            "SELECT ts FROM tidb_cdc.dml_commits WHERE feed=? AND ts>? AND ts<=? AND done=1 ORDER BY ts LIMIT 128",
        )
        .bind(feed).bind(after).bind(through).fetch_all(&mut *down).await?;
        let Some(last) = stamps.last().copied() else {
            return Ok(());
        };
        // Drive unique primary-key probes from a bounded derived key table.
        // IN lists can become range scans in MySQL and lock an unselected key
        // between stamps. STRAIGHT_JOIN keeps the key list first; FORCE INDEX
        // keeps each receipt lookup on its complete unique primary key.
        let mut delete =
            sqlx::QueryBuilder::<sqlx::MySql>::new("DELETE FROM tidb_cdc.dml_commits USING (");
        let mut separator = "";
        for ts in stamps {
            delete
                .push(separator)
                .push("SELECT CAST(")
                .push_bind(ts)
                .push(" AS UNSIGNED) AS ts");
            separator = " UNION ALL ";
        }
        delete.push(") AS receipt_keys STRAIGHT_JOIN tidb_cdc.dml_commits FORCE INDEX (PRIMARY) ON tidb_cdc.dml_commits.feed=")
            .push_bind(feed)
            .push(" AND tidb_cdc.dml_commits.ts=receipt_keys.ts WHERE tidb_cdc.dml_commits.done=1")
            .build()
            .execute(&mut *down)
            .await?;
        after = last;
    }
}

#[allow(clippy::too_many_arguments)]
async fn publish(
    down: &mut MySqlConnection,
    feed: &str,
    catalog: &Catalog,
    pipeline: &mut Pipeline,
    graph: &mut Graph,
    through: u64,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<()> {
    if through <= pipeline.checkpoint {
        return Ok(());
    }
    let receipts = graph
        .nodes
        .range(..=through)
        .map(|(ts, n)| {
            assert!(n.done);
            *ts
        })
        .collect::<Vec<_>>();
    crate::syncpoint::before_checkpoint(control, pd, feed, pipeline.checkpoint, through).await?;
    let mut batch = Progress {
        feed,
        catalog,
        end: through,
        active_spans: None,
    };
    crate::sql_writer::transact(
        down,
        &mut batch,
        crate::sql_writer::Session {
            feed,
            checkpoint: pipeline.checkpoint,
            end: Some(through),
            child_hash: None,
        },
        control,
        pd,
    )
    .await?;
    pipeline.acknowledge(through).await?;
    control.publish_checkpoint(through);
    for ts in receipts {
        graph.nodes.remove(&ts);
    }
    control.recovery.prune(through);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn dependencies(
    pipeline: &mut Pipeline,
    ts: u64,
    tables: &[Arc<Table>],
    physical: &HashMap<i64, usize>,
    keys: &[crate::sql_causality::Keys],
    jobs: &Table,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<Option<(i64, usize, BTreeSet<u64>)>> {
    let mut after = Vec::new();
    let mut dependencies = BTreeSet::new();
    let mut primary = None;
    let mut count = 0usize;
    loop {
        if control.stopped() {
            return Err(Stopped.into());
        }
        control
            .maintain(pd, &pipeline.feed, pipeline.checkpoint)
            .await?;
        let rows = pipeline.store.batch(ts, &after, None).await?;
        if rows.is_empty() {
            break;
        }
        after = rows.last().unwrap().key.clone();
        let mut hashes = BTreeSet::new();
        let mut routed = Vec::with_capacity(rows.len());
        for row in &rows {
            if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(&row) {
                continue;
            }
            let &i = Table::record_table_id(&row.key)
                .and_then(|id| physical.get(&id))
                .context("parallel row outside catalog")?;
            routed.push((i, row));
        }
        let page = routed
            .iter()
            .map(|&(i, row)| (tables[i].as_ref(), row))
            .collect::<Vec<_>>();
        let plans = control
            .event_filter
            .plan_page(
                &page,
                &mut pipeline.store,
                &control.integrity,
                &control.upstream,
                control.output_raw_change_event,
            )
            .await?;
        for ((i, row), plan) in routed.into_iter().zip(plans) {
            if plan.is_empty() {
                continue;
            }
            count = count.saturating_add(plan.count() as usize);
            primary.get_or_insert(tables[i].id);
            hashes.extend(keys[i].row(&tables[i], row)?);
        }
        // The exact native hashes live in the disk sorter, rather than an
        // unbounded in-memory set for an oversized source transaction.
        let previous = pipeline
            .store
            .replace_heads(hashes.into_iter().map(u64::to_be_bytes), ts)
            .await?;
        for previous in previous {
            if previous != ts && previous > pipeline.checkpoint {
                dependencies.insert(previous);
            }
        }
    }
    Ok(primary.map(|p| (p, count, dependencies)))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn pump(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    filter: &crate::filter::Filter,
    names: &mut crate::database_names::Names,
    puller: &mut Puller,
    down: &mut MySqlConnection,
    pd: &mut Pd,
    control: &mut Control,
) -> Result<Option<u64>> {
    let workers = control.sql_transport.workers(down).await?;
    control.control_pool().await?;
    if workers <= 1 && config.syncpoint.is_none() {
        return puller.next(control).await;
    }
    control.sql_transport.coordinator();
    let catalog = Arc::new(catalog.clone());
    let tables: Arc<[Arc<Table>]> = catalog.shared_tables()?.into();
    let physical = Table::record_table_index(tables.iter().map(Arc::as_ref));
    let local_hash = config
        .authority
        .as_ref()
        .filter(|a| a.epoch == a.coordinator_epoch)
        .map(|_| serde_json::to_vec(catalog.as_ref()).map(|bytes| sha2::Sha256::digest(bytes).into()))
        .transpose()?;
    let keys = tables
        .iter()
        .map(|t| {
            let ordered = config
                .txn_order_tables
                .as_ref()
                .is_some_and(|rules| rules.matches(&t.db, &t.name));
            crate::sql_causality::Keys::new(t, t.id as u64).map(|keys| keys.order_table(ordered))
        })
        .collect::<Result<Vec<_>>>()?;
    // Every entry is discarded when this pump returns. Outstanding SQL receipts
    // survive errors and are independently reconciled when source rows replay.
    puller.pipeline.store.reset_heads().await?;
    let mut graph = Graph::new(workers, control.sql_batch.max_rows);
    let mut tasks = JoinSet::<Result<(Vec<u64>, u32)>>::new();
    let mut completed = None;
    let mut targets = BTreeMap::<i64, String>::new();
    let mut used = BTreeSet::new();
    let mut scanned = puller.pipeline.checkpoint;
    let mut resolved = scanned;
    let mut barrier = None;
    let mut client = None;
    let max_pending = (control.sorter.memory_quota_bytes / 1024)
        .max(workers as u64)
        .min(65536) as usize;
    // The pending limit bounds memory; it must not delay the first writers
    // until that entire window has been prepared. Schedule after enough work
    // for one sink batch per writer, while retaining all dependency heads.
    let scan_batch = workers
        .saturating_mul(control.sql_batch.max_rows.max(1))
        .min(max_pending);
    let memory = (control.sorter.memory_quota_bytes / workers as u64).max(4096);
    let run = async {
        loop {
            while let Some(result) = completed.take().or_else(|| tasks.try_join_next()) {
                let (commits, writer) = result??;
                if let Some(last) = commits.last() {
                    control.stats.last_synced_ts.fetch_max(*last, std::sync::atomic::Ordering::Relaxed);
                }
                graph.finish(&commits, writer);
                for ts in commits {
                    puller.pipeline.store.remove_heads(ts).await?;
                }
            }
            graph.assign()?;
            for flush in graph.flushes(memory) {
                used.insert(flush.writer);
                let mut input = puller.pipeline.reader(memory).await?;
                input.store.select(flush.commits.clone());
                let mut child = control.fork(config, memory);
                let client = if config.authority.as_ref().is_some_and(|a| a.epoch != a.coordinator_epoch) {
                    if client.is_none() {
                        client = Some(crate::dispatcher::http_client(&config.tls)?);
                    }
                    client.clone()
                } else {
                    None
                };
                let (config, catalog, jobs, feed) = (config.clone(), catalog.clone(), jobs.clone(), feed.to_owned());
                let tables = tables.clone();
                let mut source = pd.clone();
                tasks.spawn(async move {
                    if let Some(hash) = local_hash {
                        local(&config, &feed, &catalog, &tables, hash, &jobs, &flush.commits, &mut input, flush.writer, &mut child, &mut source).await?;
                    } else {
                        crate::dispatcher::parallel(&config, &feed, &catalog, &jobs, &flush.commits, &flush.target, flush.cache, &mut input, flush.primary, flush.writer, &mut child, client.as_ref().context("parallel dispatcher HTTP client absent")?).await?;
                    }
                    Ok((flush.commits, flush.writer))
                });
            }
            let through = graph.through(scanned);
            publish(down, feed, &catalog, &mut puller.pipeline, &mut graph, through, control, pd).await?;
            if barrier.is_some() && graph.nodes.is_empty() { return Ok(Some(resolved)); }
            if control.stopped() { return Err(Stopped.into()); }
            control.maintain(pd, feed, puller.pipeline.checkpoint).await?;
            // Never cancel an in-progress sorter frame while waiting for SQL.
            if barrier.is_none() && graph.nodes.len() < max_pending {
                let Some(next) = receive(puller, control, &mut tasks, &mut completed, scanned < resolved).await? else { return Err(Stopped.into()); };
                resolved = next;
                let mut prepared = 0;
                while graph.nodes.len() < max_pending && prepared < scan_batch {
                    let Some(ts) = puller.pipeline.store.next_stamp(scanned, resolved).await? else { scanned = resolved; break; };
                    let mut after = Vec::new();
                    let mut ddl = false;
                    loop {
                        let rows = puller.pipeline.store.batch(ts, &after, Some(&jobs.prefix)).await?;
                        if rows.is_empty() { break; }
                        after = rows.last().unwrap().key.clone();
                        for row in rows {
                            if let Some(job) = crate::ddl::read_job(&row, jobs)? {
                                let job = names.job(job)?;
                                ddl |= crate::catalog::relevant_job(&catalog, filter, &job, ts)? || crate::catalog::object_job(filter, &job).is_some();
                            }
                        }
                    }
                    if ddl { barrier = Some(ts); scanned = ts - 1; break; }
                    if let Some((primary, rows, deps)) = dependencies(&mut puller.pipeline, ts, &tables, &physical, &keys, jobs, control, pd).await? {
                        if let std::collections::btree_map::Entry::Vacant(entry) = targets.entry(primary) {
                            let authority = config.authority.as_ref().unwrap();
                            let target = if authority.epoch == authority.coordinator_epoch {
                                authority.capture_id.clone()
                            } else {
                                crate::dispatcher::schedulable_target(authority, pd.cluster_id, feed, primary).await?.0.capture
                            };
                            entry.insert(target);
                        }
                        graph.add(ts, primary, targets[&primary].clone(), rows, deps)?;
                    }
                    scanned = ts;
                    prepared += 1;
                }
            } else if tasks.is_empty() {
                tokio::task::yield_now().await;
            } else {
                tokio::select! {
                    _ = control.cancelled() => return Err(Stopped.into()),
                    result = tasks.join_next() => completed = result,
                    // Keep lease and GC checks running while a writer is slow.
                    _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {}
                }
            }
            control.check_finished(puller.pipeline.checkpoint)?;
        }
    }.await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    if run.is_err() {
        crate::dispatcher::fence_parallel(
            config,
            feed,
            pd.cluster_id,
            &used.into_iter().collect::<Vec<_>>(),
        )
        .await?;
    }
    run
}
