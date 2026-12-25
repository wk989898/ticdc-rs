//! One dispatcher owns a contiguous, digest-verified range. Run its independent
//! InnoDB transactions on separate fenced sockets. Only the owner of the next
//! source TSO can send COMMIT. Only completed ranges are acknowledged.
use super::*;
use crate::{sql_batch::ordered_validation::Window, worker::Config};
use futures_util::future::try_join_all;
use sqlx::Executor;
use std::collections::{BTreeSet, HashMap};
use tokio::sync::watch;

struct Step {
    ts: u64,
    // Zero denotes no dependency within this range.
    depends: usize,
    tables: BTreeSet<usize>,
    rows: usize,
    page: Option<sql_batch::PlannedPage>,
    committed: watch::Sender<bool>,
}

pub(crate) struct Schedule {
    writer: u32,
    steps: Vec<Step>,
    last: HashMap<[u8; 19], usize>,
    limit: usize,
    lanes: usize,
    permit: Option<watch::Receiver<bool>>,
    committing: std::sync::atomic::AtomicBool,
}

impl Schedule {
    pub(crate) fn new(writer: u32, memory: u64, dispatchers: u32) -> Self {
        Self {
            writer,
            // Only a single dispatcher owns the entire window and pool.
            // Multi-range requests retain their existing per-range cap.
            lanes: if dispatchers == 1 { 16 } else { 4 },
            permit: None,
            committing: Default::default(),
            steps: Vec::new(),
            last: HashMap::new(),
            // Charge at most 1/16 of the receiver budget at 128 bytes/key.
            limit: (memory / 2048).min(65536) as usize,
        }
    }

    pub(crate) fn observe(&mut self, ts: u64, table: usize, key: &[u8]) {
        if self.limit == 0 {
            return;
        }
        // An integer handle is encoded after the 11-byte physical prefix.
        // A primary key move contributes both the delete and the insert.
        let Ok(key) = <[u8; 19]>::try_from(key) else {
            self.limit = 0;
            return;
        };
        if self.steps.last().is_none_or(|step| step.ts != ts) {
            self.steps.push(Step {
                ts,
                depends: 0,
                tables: BTreeSet::new(),
                rows: 0,
                page: None,
                committed: watch::channel(false).0,
            });
        }
        let index = self.steps.len();
        let previous = self.last.insert(key, index).unwrap_or(0);
        if previous == index || self.last.len() > self.limit {
            self.limit = 0;
            return;
        }
        let step = self.steps.last_mut().unwrap();
        step.rows += 1;
        step.depends = step.depends.max(previous);
        step.tables.insert(table);
        if step.tables.len() > 8 {
            self.limit = 0;
        }
    }

    pub(crate) fn stage(
        &mut self,
        lanes: usize,
        tables: &BTreeSet<i64>,
        physical: &HashMap<i64, usize>,
        permit: watch::Receiver<bool>,
    ) -> Result<()> {
        let ids = tables
            .iter()
            .map(|id| {
                physical
                    .get(id)
                    .copied()
                    .context("unknown transaction window table")
            })
            .collect::<Result<BTreeSet<_>>>()?;
        ensure!(
            self.steps.iter().all(|s| s.tables.is_subset(&ids)),
            "incomplete transaction window table set"
        );
        // The first transaction on each connection may execute before the
        // preceding range commits. Pin all window definitions during that
        // overlap, including tables only touched by an earlier range.
        for step in self.steps.iter_mut().take(lanes) {
            step.tables.clone_from(&ids);
        }
        self.lanes = lanes;
        self.permit = Some(permit);
        Ok(())
    }

    fn confirmed_prefix(&self, start: u64) -> u64 {
        self.steps
            .iter()
            .take_while(|step| *step.committed.borrow())
            .last()
            .map_or(start, |step| step.ts)
    }

    async fn authorize(&self) -> Result<()> {
        if let Some(mut permit) = self.permit.clone() {
            permit
                .wait_for(|released| *released)
                .await
                .context("transaction dispatcher lost its commit permit")?;
        }
        Ok(())
    }

    pub(crate) fn width(&self, capacity: u64, memory: u64) -> usize {
        // Keep one spare socket for statement preparation on cache misses.
        (capacity.saturating_sub(1) as usize)
            .min(self.lanes)
            .min(self.steps.len())
            .min((memory >> 20) as usize)
    }

    fn parallel(&self) -> bool {
        self.limit != 0 && self.steps.iter().enumerate().any(|(i, s)| s.depends < i)
    }
}

// Use the physical key as the complete conflict key only for a single
// clustered integer primary key. In particular a hidden row ID, collation,
// partition move or secondary unique constraint must never be guessed at.
fn eligible(t: &Table, control: &Control) -> Result<bool> {
    if !t.integer
        || !t.primary
        || t.common
        || t.keys.len() != 1
        || !matches!(t.columns[t.keys[0].0].tp, 1 | 2 | 3 | 8 | 9)
        || t.physical != [t.id]
        || t.partition.is_some()
        || t.target_qualified() != t.qualified
        || t.db.eq_ignore_ascii_case("tidb_cdc")
        || t.global_unique
        || t.virtual_unique
        || !t.audit.is_empty()
        || control.deferred_tables.contains(&t.qualified)
        || control.event_filter.can_ignore_ddl(t)
        || t.columns.iter().any(|c| c.generated() || c.flag & 512 != 0)
    {
        return Ok(false);
    }
    let schema: serde_json::Value = serde_json::from_str(&t.fingerprint)?;
    Ok(schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .all(|i| i["is_primary"] == true)
        && schema["fk_info"].as_array().is_none_or(Vec::is_empty))
}

// INFORMATION_SCHEMA hides triggers from accounts lacking TRIGGER. Require
// positive evidence on each socket, and reject partial revokes.
async fn can_inspect(down: &mut MySqlConnection) -> Result<bool> {
    use sqlx::Row;
    let grants = down
        .fetch_all("SHOW GRANTS")
        .await?
        .into_iter()
        .map(|row| row.try_get::<String, _>(0))
        .collect::<sqlx::Result<Vec<_>>>()?;
    Ok(grants.iter().any(|g| {
        g.strip_prefix("GRANT ")
            .and_then(|s| s.split_once(" ON *.* TO "))
            .is_some_and(|(list, _)| {
                list.split(", ")
                    .any(|p| matches!(p, "TRIGGER" | "ALL PRIVILEGES"))
            })
    }) && !grants.iter().any(|g| g.starts_with("REVOKE ")))
}

async fn triggers(
    down: &mut MySqlConnection,
    tables: &[&Table],
    ids: &BTreeSet<usize>,
) -> Result<bool> {
    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "SELECT COUNT(*) FROM information_schema.triggers WHERE (event_object_schema,event_object_table) IN");
    query.push_tuples(ids, |mut pair, &i| {
        pair.push_bind(tables[i].target_db())
            .push_bind(tables[i].target_name());
    });

    Ok(query.build_query_scalar::<i64>().fetch_one(down).await? != 0)
}

struct Lane {
    control: Control,
    pd: Pd,
    reader: crate::pipeline::Pipeline,
}

// Owned by this range only. Sharing the table Arcs avoids cloning a catalog
// (including every column and index definition) for each SQL connection.
struct Range {
    plan: Arc<Schedule>,
    window: Window,
    tables: Arc<Vec<Arc<Table>>>,
    physical: HashMap<i64, usize>,
    jobs: Table,
    feed: String,
    checkpoint: u64,
    width: usize,
    owner: watch::Receiver<()>,
}

impl Schedule {
    // Wait only on the actual conflicting step or immediate predecessor.
    // Late subscribers also see its completion, even after its lane exits.
    async fn wait(&self, prefix: usize) -> Result<()> {
        if prefix > 0 {
            self.steps[prefix - 1]
                .committed
                .subscribe()
                .wait_for(|done| *done)
                .await?;
        }
        Ok(())
    }

    async fn prepare(
        &mut self,
        batch: &mut Rows<'_>,
        physical: &HashMap<i64, usize>,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<()> {
        let mut remaining = (control.sorter.memory_quota_bytes / 8).min(8 << 20) as usize;
        let pipeline = &mut batch.pipeline;
        for step in &mut self.steps {
            let mut after = Vec::new();
            let mut pending = step.rows;
            while pending != 0 {
                if control.stopped() {
                    return Err(Stopped.into());
                }
                control
                    .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                    .await?;
                let rows = pipeline.store.batch(step.ts, &after, None).await?;
                ensure!(
                    !rows.is_empty() && rows.len() <= pending,
                    "incomplete transaction page"
                );
                let mut routed = Vec::with_capacity(rows.len());
                for row in &rows {
                    let index = Table::record_table_id(&row.key)
                        .and_then(|id| physical.get(&id))
                        .context("unknown scheduled table")?;
                    ensure!(
                        row.commit_ts == step.ts
                            && step.tables.contains(index)
                            && !row.key.starts_with(&batch.jobs.prefix)
                            && control.recovery.accepts(row),
                        "inconsistent scheduled row"
                    );
                    routed.push((batch.tables[*index], row));
                }
                // Persist even skipped rows before any speculative DML so the
                // original serial reconciliation can reuse the exact decisions.
                let plans = control
                    .event_filter
                    .plan_page(
                        &routed,
                        &mut pipeline.store,
                        &control.integrity,
                        &control.upstream,
                        control.output_raw_change_event,
                    )
                    .await?;
                pending -= rows.len();
                if pending != 0 {
                    after.clone_from(&rows.last().unwrap().key);
                } else if after.is_empty() {
                    let bytes = rows.capacity() * std::mem::size_of::<cdcpb::event::Row>()
                        + plans.capacity() * std::mem::size_of::<crate::delivery::Plan>()
                        + rows
                            .iter()
                            .map(|row| {
                                row.key.capacity()
                                    + row.value.capacity()
                                    + row.old_value.capacity()
                                    + 64
                            })
                            .sum::<usize>();
                    if bytes <= remaining {
                        remaining -= bytes;
                        step.page = Some(sql_batch::PlannedPage { rows, plans });
                    }
                }
            }
        }
        Ok(())
    }
}

impl Rows<'_> {
    pub(crate) async fn transact_scheduled(
        mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
        config: &Config,
        plan: Schedule,
        tables: Arc<Vec<Arc<Table>>>,
    ) -> Result<()> {
        let mut plan = Arc::new(plan);
        if self
            .try_scheduled(down, control, pd, config, &mut plan, tables)
            .await?
        {
            return Ok(());
        }
        // Serial validation and retries must never
        // bypass the predecessor, even if speculative execution failed.
        plan.authorize().await?;
        self.transact_ordered(down, control, pd).await
    }

    async fn try_scheduled(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
        config: &Config,
        plan: &mut Arc<Schedule>,
        tables: Arc<Vec<Arc<Table>>>,
    ) -> Result<bool> {
        let pool = control
            .sql_transport
            .pool()
            .context("missing transaction pool")?;
        let width = plan.width(pool.capacity(), config.sorter.memory_quota_bytes);
        if !self.post_flush_progress()
            || !plan.parallel()
            || width < 2
            || !control.allow_missing_targets
            || control.checkpoint_override
            || control.bdr_mode
            || config.syncpoint.is_some()
            || !control.recovery.positions.is_empty()
            || !down.server_version_text().starts_with("8.")
            || sql_batch::tidb(down, control).await
            || !control.sql_transport.needs_range_size()
            || cfg!(feature = "failpoints")
                && (crate::failpoints::configured(MYSQL_RANDOM_ERROR).await
                    || crate::failpoints::configured(MYSQL_DUPLICATE_ERROR).await)
        {
            return Ok(false);
        }
        Arc::get_mut(plan).unwrap().last = HashMap::new();
        let ids: BTreeSet<_> = plan
            .steps
            .iter()
            .flat_map(|s| s.tables.iter().copied())
            .collect();
        for &i in &ids {
            if !eligible(self.tables[i], control)? {
                return Ok(false);
            }
        }
        ensure!(
            self.children.is_none() && plan.steps.last().unwrap().ts == self.end,
            "invalid ordered range"
        );
        control.sql_writer.child = true;
        let Some(window) = self.preflight(down, &ids).await? else {
            return Ok(false);
        };
        let physical = Table::record_table_index(self.tables.iter().copied());
        Arc::get_mut(plan)
            .unwrap()
            .prepare(self, &physical, control, pd)
            .await?;
        let (_owner, owner) = watch::channel(());
        let range = Arc::new(Range {
            plan: plan.clone(),
            window,
            tables,
            physical,
            jobs: self.jobs.clone(),
            feed: self.feed.to_owned(),
            checkpoint: self.checkpoint,
            width,
            owner,
        });
        let result = self.run_lanes(down, control, pd, config, range).await;
        match result {
            Ok(synced) => {
                control.synced_ts = synced;
                Ok(true)
            }
            Err(error) => {
                // All auxiliary workers have stopped. Never reuse a cancelled
                // connection, even if its COMMIT reply alone was lost.
                down.abort();
                if error.is::<Stopped>() || crate::sql_timeout::terminal(&error) {
                    return Err(error);
                }
                // All lanes stopped. Skip only COMMITs whose replies arrived.
                // An in-flight COMMIT needs the outer dispatcher's socket fence.
                if plan.committing.load(std::sync::atomic::Ordering::Acquire) {
                    return Err(error);
                }
                self.checkpoint = plan.confirmed_prefix(self.checkpoint);
                log::warn!(
                    "retry ordered DML from confirmed prefix feed={} error={error:#}",
                    self.feed
                );
                plan.authorize().await?;
                reconnect(down, control, pd, self.feed).await?;
                Ok(false)
            }
        }
    }

    async fn preflight(
        &mut self,
        down: &mut MySqlConnection,
        ids: &BTreeSet<usize>,
    ) -> Result<Option<Window>> {
        if !can_inspect(down).await? {
            return Ok(None);
        }
        // DDL cannot pass this range until its acknowledgement. Check the
        // request catalog once and pin the target definitions in every DML.
        self.check_dispatch_catalog(down).await?;
        if crate::ddl_job::has_pending(down, self.feed).await? {
            return Ok(None);
        }
        let mut tx = down.begin().await?;
        let mut window = Window::default();
        let unsafe_target = sqlx::query_scalar::<_, i64>(
            "SELECT @@lower_case_table_names <> 0 OR @@partial_revokes OR \
             @@binlog_format='STATEMENT' OR EXISTS(SELECT 1 FROM information_schema.triggers \
             WHERE event_object_schema='tidb_cdc')",
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(anyhow::Error::from);
        let mut ok = match unsafe_target {
            Ok(value) => value == 0,
            // Some MySQL 8 servers lack one of the capability variables.
            Err(error) if number(&error) == Some(1193) => false,
            Err(error) => return Err(error),
        };
        for &i in ids {
            if !ok {
                break;
            }
            let t = self.tables[i];
            // Schema errors belong to their own source transaction. Let the
            // serial path commit a valid prefix before reporting them.
            ok = window.register(&mut tx, i, t).await.unwrap_or(false)
                && sqlx::query_scalar::<_, i64>(
                    "SELECT COUNT(*) FROM information_schema.columns \
                     WHERE table_schema=? AND table_name=? AND extra LIKE '%auto_increment%'",
                )
                .bind(t.target_db())
                .bind(t.target_name())
                .fetch_one(&mut *tx)
                .await?
                    == 0;
        }
        if ok {
            ok = !triggers(&mut tx, self.tables, ids).await?;
        }
        tx.rollback().await?;
        window.ddl_checked = ok;
        Ok(ok.then_some(window))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_lanes(
        &mut self,
        down: &mut MySqlConnection,
        control: &Control,
        pd: &Pd,
        config: &Config,
        range: Arc<Range>,
    ) -> Result<u64> {
        let width = range.width;
        let pool = control.sql_transport.pool().unwrap();
        let authority = control
            .authority
            .as_ref()
            .context("missing SQL authority")?;
        let memory = config.sorter.memory_quota_bytes / width as u64;
        let mut lanes = Vec::new();
        for index in 0..width {
            let mut child = control.fork(config, memory);
            child.bind_source(pd)?;
            child.sql_writer.child = true;
            child.sql_writer.scope = control.sql_writer.scope.clone();
            child.sql_writer.role = Some(crate::dispatcher::transaction_role(
                self.feed,
                range.plan.writer,
                index as u32,
            ));
            child.sql_tidb = Some(false);
            lanes.push(Lane {
                reader: self.pipeline.reader(memory).await?,
                pd: pd.clone(),
                control: child,
            });
        }
        let sockets = try_join_all(lanes.iter().skip(1).map(|lane| {
            let role = lane.control.sql_writer.role.as_ref().unwrap().clone();
            let pool = pool.clone();
            async move {
                let (mut conn, permit, held) = pool.take_role(Some(&role)).await?.into_role_parts();
                crate::sql_session::claim_retained(
                    &mut conn,
                    authority,
                    &role,
                    pd.cluster_id,
                    held,
                )
                .await?;
                ensure!(can_inspect(&mut conn).await?, "cannot inspect SQL triggers");
                Ok::<_, anyhow::Error>((conn, permit, role))
            }
        }))
        .await?;
        let mut lanes = lanes.into_iter();
        let primary = range.run_lane(0, lanes.next().unwrap(), down);
        let mut tasks = tokio::task::JoinSet::new();
        for (index, (lane, (mut conn, permit, role))) in lanes.zip(sockets).enumerate() {
            let range = range.clone();
            tasks.spawn(async move {
                let synced = range.run_lane(index + 1, lane, &mut conn).await?;
                Ok::<_, anyhow::Error>((synced, conn, permit, role))
            });
        }
        // Keep the borrowed primary inline. On any failure abort and drain
        // every owned socket before reconnecting or retrying the suffix.
        let other = async {
            let mut synced = 0;
            let mut sockets = Vec::new();
            while let Some(result) = tasks.join_next().await {
                let (ts, conn, permit, role) = result??;
                synced = synced.max(ts);
                sockets.push((conn, permit, role));
            }
            Ok::<_, anyhow::Error>((synced, sockets))
        };
        let (first, (rest, sockets)) = match tokio::try_join!(primary, other) {
            Ok(result) => result,
            Err(error) => {
                tasks.shutdown().await;
                return Err(error);
            }
        };
        try_join_all(sockets.into_iter().map(|(mut conn, permit, role)| {
            let pool = pool.clone();
            async move {
                let held = crate::sql_session::retain(&mut conn, authority, &role).await?;
                pool.put_role(conn, permit, Some(held)).await?;
                Ok::<_, anyhow::Error>(())
            }
        }))
        .await?;
        Ok(first.max(rest))
    }
}

impl Range {
    async fn run_lane(
        &self,
        index: usize,
        mut lane: Lane,
        conn: &mut MySqlConnection,
    ) -> Result<u64> {
        let tables = self.tables.iter().map(Arc::as_ref).collect::<Vec<_>>();
        let mut synced = 0;
        lane.control.sql_transport.initialize(conn).await?;
        for i in (index..self.plan.steps.len()).step_by(self.width) {
            self.plan.wait(self.plan.steps[i].depends).await?;
            let started = Instant::now();
            let result = self.execute_step(conn, &mut lane, &tables, i).await;
            crate::ticdc_metrics::sink::record_sql(
                &lane.control,
                &self.feed,
                started.elapsed(),
                &result,
                true,
            );
            lane.control.stats.telemetry.record(
                "sql_write",
                started.elapsed(),
                result.is_ok(),
                result.as_ref().copied().unwrap_or(0),
                0,
            );
            result?;

            synced = synced.max(lane.control.synced_ts);
            lane.control
                .stats
                .last_synced_ts
                .fetch_max(synced, std::sync::atomic::Ordering::Relaxed);
            lane.control.sql_transport.finish_attempt(conn).await?;
        }
        lane.control.sql_transport.close(conn).await?;
        Ok(synced)
    }

    async fn execute_step(
        &self,
        conn: &mut MySqlConnection,
        lane: &mut Lane,
        tables: &[&Table],
        index: usize,
    ) -> Result<u64> {
        let Lane {
            control,
            pd,
            reader,
        } = lane;
        let step = &self.plan.steps[index];
        let checkpoint = if index == 0 {
            self.checkpoint
        } else {
            self.plan.steps[index - 1].ts
        };
        control.maintain(pd, &self.feed, checkpoint).await?;
        control.sql_transport.start_batch();
        control.sql_writer.begin(&self.feed);
        control.synced_ts = 0;
        control.sink_batch_bytes = 0;
        let authority = control
            .authority
            .as_ref()
            .context("missing SQL authority")?;
        let packet = control.sql_transport.max_packet().unwrap_or(0);
        // Pin schemas while checking ownership. Neither operation writes data.
        let pin = async {
            let mut tx = conn.begin().await?;
            let locked = self
                .window
                .cached_tables(
                    &mut tx,
                    tables,
                    &self.physical,
                    step.tables.iter().map(|&i| tables[i].id),
                    packet,
                )
                .await?;
            ensure!(
                locked.len() == step.tables.len()
                    && !triggers(&mut tx, tables, &step.tables).await?,
                "ordered DML target changed"
            );
            Ok::<_, anyhow::Error>(tx)
        };
        let (_, mut tx) = tokio::try_join!(authority.check(), pin)?;
        // All raw rows, including filtered rows, have just been validated
        // under transactional metadata locks. This child owns only this range.
        control.allow_missing_targets = false;
        let count = sql_batch::stream_planned(
            &mut tx,
            tables,
            &self.jobs,
            reader,
            step.ts,
            control,
            pd,
            None,
            true,
            &self.physical,
            step.page.as_ref(),
        )
        .await?;
        control.sql_transport.flush(&mut tx).await?;
        if index == 0 {
            self.plan.authorize().await?;
        }
        self.plan.wait(index).await?;
        check_commit(control).await?;
        // Dropping the dispatcher also drops the JoinSet and this sender.
        self.owner
            .has_changed()
            .context("ordered dispatcher cancelled")?;
        self.plan
            .committing
            .store(true, std::sync::atomic::Ordering::Release);
        tx.commit().await?;
        self.plan
            .committing
            .store(false, std::sync::atomic::Ordering::Release);
        step.committed.send_replace(true);
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn commit_notifications_wake_only_the_required_prefix() -> Result<()> {
        use futures_util::FutureExt;
        let mut plan = Schedule::new(0, 1 << 20, 1);
        for i in 1..=3 {
            plan.observe(i, 0, &[i as u8; 19]);
        }
        plan.wait(0).await?;
        let mut waiting = Box::pin(plan.wait(2));
        assert!(waiting.as_mut().now_or_never().is_none());
        plan.steps[0].committed.send_replace(true);
        assert!(waiting.as_mut().now_or_never().is_none());
        plan.steps[1].committed.send_replace(true);
        waiting.await?;
        plan.wait(1).await?;
        Ok(())
    }

    #[test]
    fn retry_skips_only_a_contiguous_acknowledged_prefix() {
        let mut plan = Schedule::new(0, 1 << 20, 1);
        for i in 1..=3 {
            plan.observe(i * 10, 0, &[i as u8; 19]);
        }
        assert_eq!(plan.confirmed_prefix(5), 5);
        plan.steps[0].committed.send_replace(true);
        plan.steps[2].committed.send_replace(true);
        assert_eq!(plan.confirmed_prefix(5), 10);
        plan.steps[1].committed.send_replace(true);
        assert_eq!(plan.confirmed_prefix(5), 30);
    }

    #[test]
    fn multi_table_steps_wait_for_latest_key_and_both_sides_of_a_move() {
        let mut schedule = Schedule::new(0, 1 << 20, 4);
        let a = [1; 19];
        let b = [2; 19];
        let c = [3; 19];
        schedule.observe(10, 0, &a);
        schedule.observe(20, 1, &b);
        schedule.observe(30, 0, &a);
        schedule.observe(30, 0, &c);
        schedule.observe(30, 1, &b);
        schedule.observe(40, 0, &c);
        schedule.observe(50, 0, &a);
        assert!(schedule.parallel());
        assert_eq!(
            schedule.steps.iter().map(|s| s.depends).collect::<Vec<_>>(),
            [0, 0, 2, 3, 3]
        );
        assert_eq!(schedule.steps[2].tables, BTreeSet::from([0, 1]));
    }

    #[test]
    fn hot_key_or_incomplete_conflict_index_uses_serial_path() {
        let mut plan = Schedule::new(1, 4096, 4);
        plan.observe(1, 0, &[0; 19]);
        plan.observe(2, 0, &[0; 19]);
        assert!(!plan.parallel());
        plan.observe(3, 0, &[1; 19]);
        assert!(plan.parallel());
        plan.observe(4, 0, &[2; 19]);
        assert!(!plan.parallel());
        let mut plan = Schedule::new(0, 1 << 20, 4);
        plan.observe(1, 0, &[0; 19]);
        plan.observe(2, 0, &[1; 19]);
        plan.observe(3, 1, &[2; 20]);
        assert!(!plan.parallel());
    }

    #[test]
    fn single_dispatcher_can_use_sixteen_workers_within_pool_and_memory_limits() {
        let memory = 64 << 20;
        let mut plan = Schedule::new(0, memory, 1);
        for i in 1..=32 {
            plan.observe(i, 0, &[i as u8; 19]);
            assert_eq!(plan.width(17, memory), (i as usize).min(16));
        }
        assert_eq!(plan.width(9, memory), 8);
        assert_eq!(plan.width(2, memory), 1);
        assert_eq!(plan.width(33, memory), 16);
        assert_eq!(plan.width(17, 5 << 20), 5);
        plan.observe(33, 0, &[16; 19]);
        assert_eq!(plan.steps[32].depends, 16);
        let mut multi = Schedule::new(0, memory, 4);
        multi.steps = plan.steps;
        assert_eq!(multi.width(17, memory), 4);
    }

    #[test]
    fn ordered_sql_lanes_are_distinct_and_recoverable() {
        let single = (0..16)
            .map(|lane| crate::dispatcher::transaction_role("test", 0, lane))
            .collect::<BTreeSet<_>>();
        assert_eq!(single.len(), 16);
        for lane in 0..16 {
            assert!(single.contains(&format!("test/dispatcher/parallel/{}", lane * 4)));
        }
        let keys = (0..4)
            .flat_map(|writer| {
                (0..4).map(move |lane| crate::dispatcher::transaction_role("test", writer, lane))
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(keys.len(), 16);
        for key in keys {
            let writer = key.strip_prefix("test/dispatcher/parallel/").unwrap();
            assert!(writer.parse::<u32>().unwrap() < 16);
        }
    }

    #[tokio::test]
    async fn staged_dml_pins_all_window_tables_and_requires_the_predecessor() -> Result<()> {
        let mut schedule = Schedule::new(0, 1 << 20, 4);
        for i in 1..=3 {
            schedule.observe(i, 0, &[i as u8; 19]);
        }
        let physical = HashMap::from([(20, 0), (30, 1)]);
        let (release, wait) = watch::channel(false);
        for invalid in [[20, 40], [30, 30]] {
            assert!(schedule
                .stage(2, &invalid.into(), &physical, wait.clone())
                .is_err());
        }
        schedule.stage(2, &[20, 30].into(), &physical, wait)?;
        assert_eq!(schedule.steps[0].tables, [0, 1].into());
        assert_eq!(schedule.steps[1].tables, [0, 1].into());
        assert_eq!(schedule.steps[2].tables, [0].into());
        assert!(futures_util::FutureExt::now_or_never(schedule.authorize()).is_none());
        drop(release);
        assert!(schedule.authorize().await.is_err());
        let (release, wait) = watch::channel(false);
        schedule.stage(2, &[20, 30].into(), &physical, wait)?;
        release.send_replace(true);
        drop(release);
        schedule.authorize().await
    }
}
