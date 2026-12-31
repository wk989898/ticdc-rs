//! The dependency graph publishes only contiguous post-COMMIT acknowledgements.
use crate::compat::collections::{BTreeMap, BTreeSet};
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
use std::{collections::HashMap, sync::Arc};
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
        if config.native_sql() {
            crate::catalog::native::claim_lane(
                &mut down,
                &admission.authority,
                feed,
                &role,
                config.sql_source(pd.cluster_id),
            )
            .await?;
        } else {
            crate::sql_session::claim(
                &mut down,
                control.authority.as_ref(),
                &role,
                config.sql_source(pd.cluster_id),
            )
            .await?;
        }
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
            catalog_check: crate::sql_writer::CatalogCheck::PostFlush {
                check_catalog: true,
            },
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
                if config.native_sql() {
                    crate::catalog::native::release_lane(&mut down, feed, &role).await?;
                } else {
                    crate::sql_session::release(&mut down, &role).await?;
                }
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
mod schedule;
use schedule::Graph;

#[cfg(test)]
pub(crate) struct Progress<'a> {
    pub feed: &'a str,
    pub catalog: &'a Catalog,
    pub end: u64,
    pub active_spans: Option<&'a BTreeSet<String>>,
}
#[cfg(test)]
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
pub(crate) async fn retire_receipts(
    down: &mut MySqlConnection,
    feed: &str,
    through: u64,
) -> Result<()> {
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
    crate::catalog::before_ack(
        down,
        pd,
        feed,
        catalog,
        pipeline.checkpoint,
        through,
        control,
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
    keys: &[(crate::sql_causality::Keys, bool)],
    jobs: &Table,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<Option<(i64, usize, bool, BTreeSet<u64>)>> {
    let mut after = Vec::new();
    let mut dependencies = BTreeSet::new();
    let mut primary = None;
    let mut separate = false;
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
            if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(row) {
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
            // A single commit may touch both regular and ordered tables.
            separate |= keys[i].1;
            hashes.extend(keys[i].0.row(&tables[i], row)?);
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
    Ok(primary.map(|p| (p, count, separate, dependencies)))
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
        .map(|_| {
            serde_json::to_vec(catalog.as_ref()).map(|bytes| sha2::Sha256::digest(bytes).into())
        })
        .transpose()?;
    let keys = tables
        .iter()
        .map(|t| {
            let ordered = config
                .txn_order_tables
                .as_ref()
                .is_some_and(|rules| rules.matches(&t.db, &t.name));
            crate::sql_causality::Keys::new(t, t.id as u64)
                .map(|keys| (keys.order_table(ordered), ordered))
        })
        .collect::<Result<Vec<_>>>()?;
    // On failure the next pump replays from the last confirmed contiguous prefix.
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
                    control
                        .stats
                        .last_synced_ts
                        .fetch_max(*last, std::sync::atomic::Ordering::Relaxed);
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
                let client = if config
                    .authority
                    .as_ref()
                    .is_some_and(|a| a.epoch != a.coordinator_epoch)
                {
                    if client.is_none() {
                        client = Some(crate::dispatcher::http_client(&config.tls)?);
                    }
                    client.clone()
                } else {
                    None
                };
                let (config, catalog, jobs, feed) = (
                    config.clone(),
                    catalog.clone(),
                    jobs.clone(),
                    feed.to_owned(),
                );
                let tables = tables.clone();
                let mut source = pd.clone();
                tasks.spawn(async move {
                    if let Some(hash) = local_hash {
                        local(
                            &config,
                            &feed,
                            &catalog,
                            &tables,
                            hash,
                            &jobs,
                            &flush.commits,
                            &mut input,
                            flush.writer,
                            &mut child,
                            &mut source,
                        )
                        .await?;
                    } else {
                        crate::dispatcher::parallel(
                            &config,
                            &feed,
                            &catalog,
                            &jobs,
                            &flush.commits,
                            &flush.target,
                            flush.cache,
                            &mut input,
                            flush.primary,
                            flush.writer,
                            &mut child,
                            client
                                .as_ref()
                                .context("parallel dispatcher HTTP client absent")?,
                        )
                        .await?;
                    }
                    Ok((flush.commits, flush.writer))
                });
            }
            let through = graph.through(scanned);
            publish(
                down,
                feed,
                &catalog,
                &mut puller.pipeline,
                &mut graph,
                through,
                control,
                pd,
            )
            .await?;
            if barrier.is_some() && graph.nodes.is_empty() {
                return Ok(Some(resolved));
            }
            if control.stopped() {
                return Err(Stopped.into());
            }
            control
                .maintain_catalog(pd, feed, puller.pipeline.checkpoint, down)
                .await?;
            // Never cancel an in-progress sorter frame while waiting for SQL.
            if barrier.is_none() && graph.nodes.len() < max_pending {
                let Some(next) = receive(
                    puller,
                    control,
                    &mut tasks,
                    &mut completed,
                    scanned < resolved,
                )
                .await?
                else {
                    return Err(Stopped.into());
                };
                resolved = next;
                let mut prepared = 0;
                while graph.nodes.len() < max_pending && prepared < scan_batch {
                    let Some(ts) = puller.pipeline.store.next_stamp(scanned, resolved).await?
                    else {
                        scanned = resolved;
                        break;
                    };
                    let mut after = Vec::new();
                    let mut ddl = false;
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
                            if let Some(job) = crate::ddl::read_job(&row, jobs)? {
                                let job = names.job(job)?;
                                ddl |= crate::catalog::relevant_job(&catalog, filter, &job, ts)?
                                    || crate::catalog::object_job(filter, &job).is_some();
                            }
                        }
                    }
                    if ddl {
                        barrier = Some(ts);
                        scanned = ts - 1;
                        break;
                    }
                    if let Some((primary, rows, separate, deps)) = dependencies(
                        &mut puller.pipeline,
                        ts,
                        &tables,
                        &physical,
                        &keys,
                        jobs,
                        control,
                        pd,
                    )
                    .await?
                    {
                        if let crate::compat::collections::btree_map::Entry::Vacant(entry) =
                            targets.entry(primary)
                        {
                            let authority = config.authority.as_ref().unwrap();
                            let target = if authority.epoch == authority.coordinator_epoch {
                                authority.capture_id.clone()
                            } else {
                                crate::dispatcher::schedulable_target(
                                    authority,
                                    pd.cluster_id,
                                    feed,
                                    primary,
                                )
                                .await?
                                .0
                                .capture
                            };
                            entry.insert(target);
                        }
                        graph.add(ts, primary, targets[&primary].clone(), rows, separate, deps)?;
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
    }
    .await;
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

#[cfg(test)]
mod heads_test {
    use crate::compat::collections::BTreeMap;
    use crate::sorter::{Spec, Store};
    use sqlx::{Connection, SqliteConnection};
    use std::path::PathBuf;

    async fn store() -> (PathBuf, Store) {
        let root =
            std::env::temp_dir().join(format!("lsm-parallel-heads-{}", uuid::Uuid::new_v4()));
        let store = Store::open(&root, "heads", Spec::default(), Default::default())
            .await
            .unwrap();
        (root, store)
    }

    async fn memory() -> SqliteConnection {
        SqliteConnection::connect("sqlite::memory:").await.unwrap()
    }

    async fn old_replace(db: &mut SqliteConnection, key: &[u8], ts: u64) -> Option<u64> {
        let previous: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT ts FROM parallel_heads WHERE h=?")
                .bind(key)
                .fetch_optional(&mut *db)
                .await
                .unwrap();
        sqlx::query(
        "INSERT INTO parallel_heads(h,ts) VALUES(?,?) ON CONFLICT(h) DO UPDATE SET ts=excluded.ts",
    )
    .bind(key)
    .bind(crate::sorter::stamp(ts))
    .execute(db)
    .await
    .unwrap();
        previous.map(|bytes| crate::sorter::timestamp(&bytes).unwrap())
    }

    #[tokio::test]
    async fn atomic_predecessors_match_two_statement_sql_and_independent_model_through_cleanup() {
        let (root, mut db) = store().await;
        let mut old = memory().await;
        sqlx::query(
            "CREATE TABLE parallel_heads(h BLOB PRIMARY KEY,ts BLOB NOT NULL) WITHOUT ROWID",
        )
        .execute(&mut old)
        .await
        .unwrap();
        let mut model = BTreeMap::new();
        let mut random = 0x12345678u64;
        for index in 0..1200u64 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            let key = (random % 47).to_be_bytes();
            let ts = 10 + index / 3;
            let expected = model.insert(key, ts);
            let previous = db.replace_head(&key, ts).await.unwrap();
            assert_eq!(previous, expected);
            assert_eq!(previous, old_replace(&mut old, &key, ts).await);
            let checkpoint = ts.saturating_sub(9);
            assert_eq!(
                previous.filter(|p| *p != ts && *p > checkpoint),
                expected.filter(|p| *p != ts && *p > checkpoint)
            );
            if index % 19 == 0 {
                let done = ts.saturating_sub(4);
                db.remove_heads(done).await.unwrap();
                sqlx::query("DELETE FROM parallel_heads WHERE ts=?")
                    .bind(crate::sorter::stamp(done))
                    .execute(&mut old)
                    .await
                    .unwrap();
                model.retain(|_, value| *value != done);
            }
        }
        for (key, ts) in model {
            assert_eq!(db.replace_head(&key, ts).await.unwrap(), Some(ts));
        }
        drop(db);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn resetting_parallel_heads_keeps_pending_source_events() {
        let (root, mut store) = store().await;
        let row = crate::cdcpb::event::Row {
            key: b"row".to_vec(),
            value: b"retained".to_vec(),
            commit_ts: 20,
            ..Default::default()
        };
        store.committed(&row).await.unwrap();
        assert_eq!(store.replace_head(b"old", 20).await.unwrap(), None);
        for _ in 0..2 {
            store.reset_heads().await.unwrap();
            assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row.clone()]);
            assert_eq!(store.replace_head(b"old", u64::MAX).await.unwrap(), None);
            assert_eq!(
                store.replace_head(b"old", u64::MAX).await.unwrap(),
                Some(u64::MAX)
            );
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod receipt_tests {
    use super::*;
    use sqlx::{Connection, Executor};

    #[tokio::test]
    #[ignore = "requires RECEIPT_TEST_TARGET with TiDB or MySQL"]
    async fn real_orphan_retirement_is_atomic_bounded_and_nonblocking() -> Result<()> {
        let uri = std::env::var("RECEIPT_TEST_TARGET")?;
        let mut down = MySqlConnection::connect(&uri).await?;
        down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .await?;
        down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.dml_commits (feed VARBINARY(512), ts BIGINT UNSIGNED, schema_hash BINARY(32) NOT NULL, done BOOLEAN NOT NULL, PRIMARY KEY(feed,ts)) ENGINE=InnoDB").await?;
        let feed = format!("receipt-test-{}-'\\雪", std::process::id());
        let other = format!("{feed}-other");
        // Adjacent real-sized TSOs must remain exact in the derived key table.
        let base = 470_273_535_000_000_000u64;
        let mut seed = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "INSERT INTO tidb_cdc.dml_commits(feed,ts,schema_hash,done) ",
        );
        seed.push_values((1..=300u64).filter(|ts| *ts != 150), |mut row, ts| {
            row.push_bind(&feed)
                .push_bind(base + ts)
                .push_bind([0u8; 32].as_slice())
                .push("1");
        });
        seed.build().execute(&mut down).await?;
        for (name, ts, done) in [
            (&feed, base + 301, false),
            (&feed, base + 400, true),
            (&other, 1, true),
        ] {
            sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,?,?,?)")
                .bind(name)
                .bind(ts)
                .bind([0u8; 32].as_slice())
                .bind(done)
                .execute(&mut down)
                .await?;
        }
        let mut child = MySqlConnection::connect(&uri).await?;
        let mut pending = child.begin().await?;
        // An uncommitted key inside the selected timestamp span must also remain
        // untouched. A range DELETE can wait here even though its predicate skips it.
        sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,?,?,0)")
            .bind(&feed)
            .bind(base + 150)
            .bind([0u8; 32].as_slice())
            .execute(&mut *pending)
            .await?;
        sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,?,?,0)")
            .bind(&feed)
            .bind(base + 500)
            .bind([0u8; 32].as_slice())
            .execute(&mut *pending)
            .await?;
        let mut root = down.begin().await?;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            retire_receipts(&mut root, &feed, base + 300),
        )
        .await??;
        let rows: Vec<u64> =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.dml_commits WHERE feed=? ORDER BY ts")
                .bind(&feed)
                .fetch_all(&mut *root)
                .await?;
        assert_eq!(rows, [base + 301, base + 400]);
        root.rollback().await?;
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await?;
        assert_eq!(count, 301);
        let mut root = down.begin().await?;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            retire_receipts(&mut root, &feed, base + 300),
        )
        .await??;
        root.commit().await?;
        pending.commit().await?;
        let rows: Vec<(u64, bool)> =
            sqlx::query_as("SELECT ts,done FROM tidb_cdc.dml_commits WHERE feed=? ORDER BY ts")
                .bind(&feed)
                .fetch_all(&mut down)
                .await?;
        assert_eq!(
            rows,
            [
                (base + 150, false),
                (base + 301, false),
                (base + 400, true),
                (base + 500, false)
            ]
        );
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed=?")
                .bind(&other)
                .fetch_one(&mut down)
                .await?;
        assert_eq!(count, 1);
        sqlx::query("DELETE FROM tidb_cdc.dml_commits WHERE feed IN (?,?)")
            .bind(&feed)
            .bind(&other)
            .execute(&mut down)
            .await?;
        Ok(())
    }
}
