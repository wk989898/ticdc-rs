//! One ordered delivery lane per range over the retained source sorter.
//! A slow lane holds the global prefix, while other lanes keep advancing.
use super::{Route, *};
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    source::{adaptive, layout, regions, Pd, Puller},
    worker::{Config, Control, Stopped},
};
use std::{
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use tokio::task::JoinSet;

// Reuse transport within this fixed-layout pump. Every request still
// performs its own assignment and authority checks.
fn transport_for(
    saved: &mut Option<reqwest::Client>,
    tls: &crate::tls::Transport,
) -> Result<reqwest::Client> {
    if saved.is_none() {
        *saved = Some(crate::dispatcher::http_client(tls)?);
    }
    Ok(saved.as_ref().unwrap().clone())
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Flight {
    end: u64,
    progress: Option<u64>,
}
struct Lane {
    route: Route,
    acknowledged: u64,
    persisted: u64,
    in_flight: Option<Flight>,
    bytes: u64,
    replay: Replay,
}

// Adjust only full automatic windows. Empty heartbeats, small online
// deliveries and the initial visibility batch are not throughput samples.
#[derive(Default)]
struct Replay {
    shift: u32,
}

impl Replay {
    fn limits(&self, memory: u64) -> crate::sorter::WindowLimits {
        crate::sorter::WindowLimits {
            rows: (Queue::REPLAY_ROWS >> self.shift).min((memory / 8192).max(8192)),
            bytes: (Queue::REPLAY_BYTES >> self.shift).min((memory / 64).max(1 << 20)),
            ..Default::default()
        }
    }

    fn observe(&mut self, elapsed: Duration) {
        if elapsed >= Duration::from_secs(2) {
            self.shift = (self.shift + 1).min(2);
        } else if elapsed < Duration::from_millis(750) {
            self.shift = self.shift.saturating_sub(1);
        }
    }
}
#[derive(Debug, PartialEq, Eq)]
enum DeliveryWindow {
    Full,
    Fixed(crate::sorter::WindowLimits),
    Replay(crate::sorter::WindowLimits),
}

struct ReadyLane {
    index: usize,
    after: u64,
    end: u64,
    route: Route,
}

struct Queue {
    lanes: Vec<Lane>,
    cursor: usize,
    next_progress: u64,
    last_ack: Option<Instant>,
    limits: crate::sorter::WindowLimits,
}
impl Queue {
    // An unbounded tail can exhaust the local insert cache and turn
    // off multi-statement writes for the entire remaining backlog.
    const REPLAY_ROWS: u64 = 131_072;
    const REPLAY_BYTES: u64 = 16 << 20;

    fn new(routes: Vec<Route>, checkpoint: u64) -> Self {
        Self {
            lanes: routes
                .into_iter()
                .map(|route| Lane {
                    route,
                    acknowledged: checkpoint,
                    persisted: checkpoint,
                    in_flight: None,
                    bytes: 0,
                    replay: Replay::default(),
                })
                .collect(),
            cursor: 0,
            next_progress: 0,
            last_ack: None,
            limits: Default::default(),
        }
    }
    // Pending totals include other spans and unresolved rows. Use them
    // only to skip unnecessary scans. The sorter applies both limits to
    // the actual resolved span, always keeping a commit TSO intact.
    fn delivery_limits(
        &self,
        index: usize,
        pending_rows: u64,
        pending_bytes: u64,
        memory: u64,
    ) -> DeliveryWindow {
        if self.limits != Default::default() {
            return DeliveryWindow::Fixed(self.limits);
        }
        let target = self.lanes[index].replay.limits(memory);
        // Get the first rows visible quickly on a single busy span.
        // Empty progress acknowledgements do not consume this first batch.
        if self.lanes.len() == 1
            && self.lanes[index].bytes == 0
            && (pending_rows >= 65_536 || pending_bytes >= 32 << 20)
        {
            return DeliveryWindow::Fixed(crate::sorter::WindowLimits {
                rows: 4096,
                bytes: target.bytes.min(8 << 20),
                ..Default::default()
            });
        }
        if pending_rows > target.rows || pending_bytes > target.bytes {
            DeliveryWindow::Replay(target)
        } else {
            DeliveryWindow::Full
        }
    }

    fn through(&self, scanned: u64) -> u64 {
        self.lanes
            .iter()
            .map(|lane| lane.acknowledged)
            .min()
            .unwrap_or(scanned)
            .min(scanned)
    }
    fn ready(&mut self, ends: &[u64], workers: usize) -> Vec<ReadyLane> {
        assert_eq!(ends.len(), self.lanes.len());
        if let [lane] = self.lanes.as_mut_slice() {
            let end = ends[0];
            if workers == 0 || lane.in_flight.is_some() || lane.acknowledged >= end {
                return Vec::new();
            }
            lane.in_flight = Some(Flight {
                end,
                progress: None,
            });
            return vec![ReadyLane {
                index: 0,
                after: lane.persisted,
                end,
                route: lane.route.clone(),
            }];
        }
        let mut busy = BTreeMap::<String, usize>::new();
        for lane in self.lanes.iter().filter(|lane| {
            lane.in_flight
                .is_some_and(|flight| flight.progress.is_none())
        }) {
            *busy.entry(lane.route.capture.clone()).or_default() += 1;
        }
        let mut ready = Vec::new();
        for offset in 0..self.lanes.len() {
            let index = (self.cursor + offset) % self.lanes.len();
            let lane = &mut self.lanes[index];
            let end = ends[index];
            if lane.in_flight.is_some() || lane.acknowledged >= end {
                continue;
            }
            let slots = busy.entry(lane.route.capture.clone()).or_default();
            if *slots >= workers {
                continue;
            }
            *slots += 1;
            lane.in_flight = Some(Flight {
                end,
                progress: None,
            });
            ready.push(ReadyLane {
                index,
                after: lane.persisted,
                end,
                route: lane.route.clone(),
            });
        }
        if let Some(last) = ready.last() {
            self.cursor = (last.index + 1) % self.lanes.len();
        }
        ready
    }
    // Empty members use one RPC slot per cohort and never borrow a SQL
    // writer. Keep their own bounded budget while retaining every lane.
    fn progress(&mut self, members: &[ReadyLane], workers: usize) -> Result<bool> {
        ensure!(
            !members.is_empty() && members.len() <= crate::dispatcher::MAX_PROGRESS_BATCH,
            "invalid queued progress batch"
        );
        let capture = self.lanes[members[0].index].route.capture.clone();
        for ReadyLane { index, end, .. } in members {
            let lane = &self.lanes[*index];
            ensure!(
                lane.route.capture == capture
                    && lane.in_flight
                        == Some(Flight {
                            end: *end,
                            progress: None
                        }),
                "progress batch is outside its queued admission"
            );
        }
        let busy = self
            .lanes
            .iter()
            .filter(|lane| lane.route.capture == capture)
            .filter_map(|lane| lane.in_flight.and_then(|flight| flight.progress))
            .collect::<BTreeSet<_>>()
            .len();
        if busy >= workers {
            for ReadyLane { index, .. } in members {
                self.lanes[*index].in_flight = None;
            }
            return Ok(false);
        }
        let batch = self.next_progress;
        self.next_progress += 1;
        for ReadyLane { index, end, .. } in members {
            self.lanes[*index].in_flight = Some(Flight {
                end: *end,
                progress: Some(batch),
            });
        }
        Ok(true)
    }
    fn defer_empty(&mut self, now: Instant) -> bool {
        let [lane] = self.lanes.as_mut_slice() else {
            return false;
        };
        if self
            .last_ack
            .is_none_or(|at| now.duration_since(at) >= Duration::from_millis(200))
        {
            return false;
        }
        lane.in_flight = None;
        true
    }
    fn finish(&mut self, index: usize, end: u64, bytes: u64) -> Result<()> {
        let lane = &mut self.lanes[index];
        ensure!(
            lane.in_flight.is_some_and(|flight| flight.end == end) && end > lane.acknowledged,
            "sink range acknowledgement is outside its ordered queue"
        );
        self.last_ack = Some(Instant::now());
        lane.acknowledged = end;
        // Empty resolved requests do not persist a SQL span checkpoint. A
        // later data request must still start at the last durable prefix,
        // especially while another range holds the global checkpoint back.
        if bytes != 0 {
            lane.persisted = end;
        }
        lane.bytes = lane.bytes.saturating_add(bytes);
        lane.in_flight = None;
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn ddl_barrier(
    puller: &mut Puller,
    after: u64,
    resolved: u64,
    catalog: &crate::catalog::Catalog,
    jobs: &Table,
    filter: &crate::filter::Filter,
    names: &mut crate::database_names::Names,
) -> Result<Option<u64>> {
    let mut scanned = after;
    loop {
        let stamps = puller
            .pipeline
            .store
            .prefix_stamps(scanned, resolved, &jobs.prefix)
            .await?;
        if stamps.is_empty() {
            return Ok(None);
        }
        for ts in stamps {
            let mut after_key = Vec::new();
            let mut relevant = false;
            loop {
                let rows = puller
                    .pipeline
                    .store
                    .batch(ts, &after_key, Some(&jobs.prefix))
                    .await?;
                if rows.is_empty() {
                    break;
                }
                after_key = rows.last().unwrap().key.clone();
                for row in rows {
                    if let Some(job) = crate::ddl::read_job(&row, jobs)? {
                        let job = names.job(job)?;
                        relevant |= crate::catalog::relevant_job(catalog, filter, &job, ts)?
                            || crate::catalog::object_job(filter, &job).is_some();
                    }
                }
            }
            if relevant {
                return Ok(Some(ts));
            }
            scanned = ts;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn publish(
    down: &mut MySqlConnection,
    pd: &mut Pd,
    feed: &str,
    catalog: &crate::catalog::Catalog,
    through: u64,
    puller: &mut Puller,
    control: &mut Control,
) -> Result<()> {
    let checkpoint = puller.pipeline.checkpoint;
    if through <= checkpoint {
        return Ok(());
    }
    crate::catalog::before_ack(down, pd, feed, catalog, checkpoint, through, control).await?;
    puller.pipeline.acknowledge(through).await?;
    control.publish_checkpoint(through);
    control.recovery.prune(through);
    Ok(())
}

struct Completion {
    index: usize,
    end: u64,
    bytes: u64,
    elapsed: Option<Duration>,
}

impl Queue {
    async fn acknowledge(&mut self, completed: Vec<Completion>, puller: &mut Puller) -> Result<()> {
        for Completion {
            index,
            end,
            bytes,
            elapsed,
        } in completed
        {
            self.finish(index, end, bytes)?;
            let lane = &mut self.lanes[index];
            if let Some(elapsed) = elapsed.filter(|_| bytes != 0) {
                lane.replay.observe(elapsed);
            }
            puller.acknowledge_span(&lane.route.span, end).await?;
        }
        Ok(())
    }
}

// The catalog and delivery configuration are immutable for the lifetime of
// this pump. Each admitted task still owns its own reader and control state.
struct Delivery {
    config: Config,
    feed: String,
    catalog: crate::dispatcher::SharedCatalog,
    jobs: Table,
    assignments: Arc<crate::dispatcher::SpanAssignments>,
    memory: u64,
    workers: usize,
}

impl Delivery {
    async fn admit(
        self: &Arc<Self>,
        ends: &[u64],
        puller: &mut Puller,
        control: &Control,
        transport: &mut Option<reqwest::Client>,
        tasks: &mut JoinSet<Result<Vec<Completion>>>,
        queue: &mut Queue,
        coalesce_idle: bool,
    ) -> Result<bool> {
        let ready = queue.ready(ends, self.workers);
        let config = &self.config;
        let memory = self.memory;
        let mut progress = false;
        let mut empty = BTreeMap::<String, Vec<_>>::new();
        for ReadyLane {
            index,
            after,
            end,
            route,
        } in ready
        {
            let after = after.max(puller.pipeline.checkpoint);
            let store = &mut puller.pipeline.store;
            let rows = store.stats.pending_rows.load(Ordering::Relaxed);
            let bytes = store.stats.pending_bytes.load(Ordering::Relaxed);
            let mut policy = queue.delivery_limits(index, rows, bytes, memory);
            if queue.lanes.len() > 1 {
                if let DeliveryWindow::Replay(target) = policy {
                    let (rows, bytes) = store.span_pending_upper_bound(&route.span, after, end);
                    if rows <= target.rows && bytes <= target.bytes {
                        policy = DeliveryWindow::Full;
                    }
                }
            }
            let window = match policy {
                DeliveryWindow::Full => store
                    .span_has_rows(Some(after), end, &route.span)
                    .await?
                    .then_some(end),
                DeliveryWindow::Fixed(limits) | DeliveryWindow::Replay(limits) => {
                    store.window_end(after + 1, end, Some(&route.span), limits)?
                }
            };
            let sample =
                matches!(policy, DeliveryWindow::Replay(_)) && window.is_some_and(|cut| cut < end);
            let Some(end) = window else {
                // A full empty-progress RPC can otherwise occupy the sole
                // writer just as a large commit becomes available. The next
                // source frame (or idle tick) retries from the same prefix.
                // Never advance an unacknowledged position, delay a data
                // window, or defer the first delivery or a drain.
                if coalesce_idle && config.native_sql() && queue.defer_empty(Instant::now()) {
                    continue;
                }
                empty
                    .entry(route.capture.clone())
                    .or_default()
                    .push(ReadyLane {
                        index,
                        after,
                        end,
                        route,
                    });
                continue;
            };
            let lane = &mut queue.lanes[index];
            ensure!(end > lane.acknowledged, "SQL window did not advance");
            lane.in_flight.as_mut().context("missing SQL flight")?.end = end;
            let delivery = puller.sink_delivery(&route.span, after, end).await?;
            let client = transport_for(transport, &config.tls)?;
            let mut input = puller.pipeline.reader(memory).await?;
            let mut child = control.fork(config, memory);
            child.span_assignments = Some(self.assignments.clone());
            let context = Arc::clone(self);
            tasks.spawn(async move {
                let _delivery = delivery;
                let started = sample.then(Instant::now);
                let bytes = crate::dispatcher::span(
                    &context.config,
                    &context.feed,
                    context.catalog.clone(),
                    &context.jobs,
                    end,
                    &mut input,
                    route,
                    after,
                    &mut child,
                    Some(&client),
                )
                .await?;
                Ok(vec![Completion {
                    index,
                    end,
                    bytes,
                    elapsed: started.map(|start| start.elapsed()),
                }])
            });
        }
        for group in empty.into_values() {
            let mut pending = group.into_iter();
            loop {
                let chunk = pending
                    .by_ref()
                    .take(crate::dispatcher::MAX_PROGRESS_BATCH)
                    .collect::<Vec<_>>();
                if chunk.is_empty() {
                    break;
                }
                if !queue.progress(&chunk, self.workers)? {
                    continue;
                }
                progress = true;
                let client = transport_for(transport, &config.tls)?;
                let mut input = puller.pipeline.reader(memory).await?;
                let child = control.fork(config, memory);
                let context = Arc::clone(self);
                let catalog = crate::dispatcher::progress_catalog(
                    &self.catalog,
                    chunk.iter().map(|lane| lane.route.table),
                )?;
                tasks.spawn(async move {
                    let mut ranges = Vec::new();
                    let mut completed = Vec::new();
                    for ReadyLane {
                        index,
                        after,
                        end,
                        route,
                    } in chunk
                    {
                        ranges.push((route, after, end));
                        completed.push(Completion {
                            index,
                            end,
                            bytes: 0,
                            elapsed: None,
                        });
                    }
                    crate::dispatcher::empty_spans(
                        &context.config,
                        &context.feed,
                        &catalog,
                        &context.jobs,
                        &mut input,
                        ranges,
                        &child,
                        &client,
                    )
                    .await?;
                    Ok(completed)
                });
            }
        }
        Ok(progress)
    }
}

// Only the lane counters and the authoritative plan change between ticks.
// Retain lane order for both the fallback layouts and the scheduler samples.
struct SchedulingTables {
    tables: Vec<Arc<Table>>,
    by_table: std::collections::HashMap<i64, Vec<usize>>,
    eligible: Vec<usize>,
}

impl SchedulingTables {
    fn new(tables: Vec<Arc<Table>>, lanes: &[Lane], spec: &regions::Split) -> Result<Self> {
        let mut by_table = std::collections::HashMap::<_, Vec<_>>::new();
        let mut splittable = std::collections::HashSet::new();
        for table in tables.iter().filter(|table| table.present()) {
            by_table.entry(table.id).or_default();
            if regions::splittable(table, Some(spec))? {
                splittable.insert(table.id);
            }
        }
        let mut eligible = Vec::new();
        for (index, lane) in lanes.iter().enumerate() {
            let id = lane.route.table;
            by_table
                .get_mut(&id)
                .context("scheduled span has no catalog table")?
                .push(index);
            if splittable.contains(&id) {
                eligible.push(index);
            }
        }
        Ok(Self {
            tables,
            by_table,
            eligible,
        })
    }

    fn sample(&self, plan: &mut layout::Plan, lanes: &[Lane]) -> Vec<adaptive::Status> {
        for table in self.tables.iter().filter(|table| table.present()) {
            plan.tables
                .entry(table.id)
                .or_insert_with(|| layout::Layout {
                    physical: table.physical.clone(),
                    spans: self.by_table[&table.id]
                        .iter()
                        .map(|&index| {
                            let route = &lanes[index].route;
                            layout::Replica {
                                id: route.replica.clone(),
                                capture: route.capture.clone(),
                                span: route.span.clone(),
                            }
                        })
                        .collect(),
                });
        }
        self.eligible
            .iter()
            .map(|&index| {
                let lane = &lanes[index];
                adaptive::Status {
                    table: lane.route.table,
                    replica: lane.route.replica.clone(),
                    checkpoint: lane.acknowledged,
                    bytes: lane.bytes,
                    working: true,
                }
            })
            .collect()
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn pump(
    config: &Config,
    feed: &str,
    catalog: &crate::catalog::Catalog,
    jobs: &Table,
    filter: &crate::filter::Filter,
    names: &mut crate::database_names::Names,
    puller: &mut Puller,
    down: &mut MySqlConnection,
    pd: &mut Pd,
    control: &mut Control,
) -> Result<Option<u64>> {
    let workers = control.sql_transport.workers(down).await?.max(1);
    control.sql_transport.coordinator();
    control.control_pool().await?;
    let mut queue = Queue::new(
        routes(config, feed, catalog).await?,
        puller.pipeline.checkpoint,
    );
    queue.limits =
        crate::sql_batch::commit_limits(&crate::compat::uri::Uri::parse(&config.downstream)?)?;
    let memory = (control.sorter.memory_quota_bytes / queue.lanes.len().max(1) as u64).max(4096);
    let delivery = Arc::new(Delivery {
        config: config.clone(),
        feed: feed.to_owned(),
        catalog: catalog.clone().into(),
        jobs: jobs.clone(),
        assignments: Arc::default(),
        memory,
        workers,
    });
    let mut scheduling = None;
    let mut tasks = JoinSet::<Result<Vec<Completion>>>::new();
    let mut adaptive =
        crate::source::adaptive::Scheduler::with_default_balance(control.default_balance.clone());
    let mut adaptive_at = std::time::Instant::now();
    let mut scanned = puller.pipeline.checkpoint;
    let mut barrier = None;
    let mut completed = None;
    let mut rpc_transport = None;
    let mut received_source = false;
    let run = async {
        loop {
            while let Some(result) = completed.take().or_else(|| tasks.try_join_next()) {
                queue.acknowledge(result??, puller).await?;
            }
            let safe = barrier.map_or(scanned, |ts: u64| ts - 1);
            let global = control.delivery_frontier(puller.pipeline.frontier());
            publish(
                down,
                pd,
                feed,
                catalog,
                queue.through(safe).min(global),
                puller,
                control,
            )
            .await?;
            if barrier.is_some_and(|ts| queue.through(safe) >= safe && global >= ts) {
                return Ok(Some(global));
            }
            if control.stopped() {
                return Err(Stopped.into());
            }
            control
                .maintain_catalog(pd, feed, puller.pipeline.checkpoint, down)
                .await?;
            if barrier.is_none() {
                let mut resolved = u64::MAX;
                for (id, (start, end)) in jobs.physical.iter().zip(jobs.spans()) {
                    resolved = resolved.min(puller.span_frontier(&crate::source::Span {
                        table_id: *id,
                        start,
                        end,
                    })?);
                }
                resolved = control.delivery_frontier(resolved);
                if resolved > scanned {
                    barrier =
                        ddl_barrier(puller, scanned, resolved, catalog, jobs, filter, names).await?;
                    scanned = resolved;
                    if let Some(ddl) = barrier.filter(|_| !received_source) {
                        log::info!("buffered DDL barrier before source receive feed={feed} checkpoint={} ddl={ddl} job_frontier={resolved}",puller.pipeline.checkpoint);
                    }
                    // Publish/admit against the classified prefix on the next
                    // iteration before waiting for another source frame.
                    continue;
                }
            }
            if adaptive_at.elapsed() >= crate::source::adaptive::PERIOD {
                adaptive_at = std::time::Instant::now();
                if let Some(spec) = config
                    .region_split
                    .as_ref()
                    .filter(|_| barrier.is_none() && control.recovery.range_blocks.is_empty())
                {
                    let authority = config.authority.as_ref().unwrap();
                    let captures = authority.captures().await?;
                    let (mut plan, revision) =
                        crate::source::layout::Plan::load(authority, feed).await?;
                    anyhow::ensure!(
                        queue
                            .lanes
                            .iter()
                            .all(|lane| lane.route.layout_revision == revision),
                        "source layout changed during adaptive scheduling"
                    );
                    let tables = match &mut scheduling {
                        Some(tables) => tables,
                        slot @ None => slot.insert(SchedulingTables::new(
                            catalog.shared_tables()?,
                            &queue.lanes,
                            spec,
                        )?),
                    };
                    let statuses = tables.sample(&mut plan, &queue.lanes);
                    adaptive.refresh(pd, &plan, spec).await?;
                    let (physical, logical) = pd.tso().await?;
                    if let Some(next) = adaptive.plan(
                        spec,
                        &plan,
                        &statuses,
                        &captures,
                        (physical as u64) << 18 | logical as u64,
                    )? {
                        let Some(admission) = authority
                            .try_admit(&crate::source::layout::key(feed))
                            .await?
                        else {
                            continue;
                        };
                        if crate::source::layout::Plan::load(&admission.authority, feed)
                            .await?
                            .1
                            != revision
                        {
                            continue;
                        }
                        if crate::dispatcher::topology::waiting(&admission.authority, feed).await? {
                            return Err(crate::source::adaptive::Reconfigure.into());
                        }
                        // Stop admission at a fixed resolved prefix. Repeated
                        // layout changes must not cancel the slow lanes before
                        // their SQL acknowledgement can advance the root.
                        let horizon = safe.min(global);
                        let ends = vec![horizon; queue.lanes.len()];
                        loop {
                            delivery
                                .admit(
                                    &ends,
                                    puller,
                                    control,
                                    &mut rpc_transport,
                                    &mut tasks,
                                    &mut queue,
                                    false,
                                )
                                .await?;
                            let Some(result) = tasks.join_next().await else {
                                break;
                            };
                            queue.acknowledge(result??, puller).await?;
                        }
                        publish(
                            down,
                            pd,
                            feed,
                            catalog,
                            queue.through(horizon),
                            puller,
                            control,
                        )
                        .await?;
                        for table in &tables.tables {
                            if let Some(layout) = next.tables.get(&table.id) {
                                layout.validate(table)?;
                            }
                        }
                        crate::dispatcher::recover_spans(config, feed, pd.cluster_id).await?;
                        next.commit(&admission.authority, feed, revision).await?;
                        return Err(crate::source::adaptive::Reconfigure.into());
                    }
                }
            }
            let ends = queue
                .lanes
                .iter()
                .map(|lane| {
                    Ok(control
                        .delivery_frontier(puller.span_frontier(&lane.route.span)?)
                        .min(safe))
                })
                .collect::<Result<Vec<_>>>()?;
            if delivery
                .admit(
                    &ends,
                    puller,
                    control,
                    &mut rpc_transport,
                    &mut tasks,
                    &mut queue,
                    barrier.is_none() && (control.target_ts == 0 || safe < control.target_ts),
                )
                .await?
            {
                // Fill newly available SQL admission slots immediately; a
                // progress cohort no longer consumes one slot per member.
                control.check_finished(puller.pipeline.checkpoint)?;
                continue;
            }
            // Acknowledged ranges release their own records; only the root
            // releases DDL records. If no sink can run, receive the missing
            // resolved frame (or fail closed at the hard disk quota), rather
            // than waiting forever behind the soft admission threshold.
            // Sink completion wakes admission only between committed source
            // frames, so an idle source does not leave writer slots unused.
            let pending = control.stats.pending_bytes.load(Ordering::Relaxed);
            if pending < config.sorter.disk_budget() / 2 || tasks.is_empty() {
                received_source = true;
                if puller
                    .next_or_wake(control, async {
                        if let Some(result) = tasks.join_next().await {
                            completed = Some(result);
                        } else {
                            std::future::pending::<()>().await;
                        }
                    })
                    .await?
                    .is_none()
                {
                    return Err(Stopped.into());
                }
            } else {
                tokio::select! {
                    _ = control.cancelled() => return Err(Stopped.into()),
                    result = tasks.join_next() => completed = result,
                    _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                }
            }
            control.check_finished(puller.pipeline.checkpoint)?;
        }
    }.await;
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    // The catalog restarts a reconfigured span stream after the routing drain
    // and fences its previous SQL workers before reopening subscriptions.
    // Keep the original error so it can retain the raw source prefix.
    if run.as_ref().err().is_some_and(|error| {
        !error.is::<crate::source::adaptive::Reconfigure>()
            && !error.is::<crate::source::remote::Reconfigure>()
    }) {
        crate::dispatcher::recover_spans(config, feed, pd.cluster_id).await?;
    }
    run
}

#[cfg(test)]
mod tests {
    use super::*;
    fn route(name: &str, capture: &str) -> Route {
        Route {
            table: 1,
            replica: name.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 1,
                start: vec![0],
                end: vec![1],
            },
            layout_revision: 1,
            catalog_revision: 1,
            hint_revision: None,
        }
    }
    #[test]
    fn adaptive_samples_refresh_counters_and_preserve_authoritative_layouts() {
        let mut a = Table::absent("db", "a");
        a.id = 1;
        a.primary = true;
        a.physical = vec![1];
        let mut b = Table::absent("db", "b");
        b.id = 2;
        b.physical = vec![2];
        let mut second = route("second", "b");
        second.table = 2;
        second.span.table_id = 2;
        let mut queue = Queue::new(vec![route("first", "a"), second, route("third", "a")], 10);
        let spec = regions::Split {
            threshold: 10,
            per_span: 2,
            write_threshold: 0,
            check_splittable: true,
            tuning: Default::default(),
        };
        let catalog = vec![Arc::new(a), Arc::new(b)];
        let tables = SchedulingTables::new(catalog.clone(), &queue.lanes, &spec).unwrap();
        let mut plan = layout::Plan::default();
        let statuses = tables.sample(&mut plan, &queue.lanes);
        assert_eq!(
            statuses
                .iter()
                .map(|s| s.replica.as_str())
                .collect::<Vec<_>>(),
            ["first", "third"]
        );
        assert_eq!(plan.tables[&2].spans[0].id, "second");
        assert_eq!(plan.tables[&1].spans[1].id, "third");
        plan.tables.get_mut(&1).unwrap().spans[0].id = "persisted".into();
        queue.lanes[0].bytes = 123;
        queue.lanes[0].acknowledged = 42;
        let updated = tables.sample(&mut plan, &queue.lanes);
        assert_eq!((updated[0].bytes, updated[0].checkpoint), (123, 42));
        assert_eq!(plan.tables[&1].spans[0].id, "persisted");
        let unchecked = regions::Split {
            check_splittable: false,
            ..spec
        };
        let all = SchedulingTables::new(catalog, &queue.lanes, &unchecked).unwrap();
        assert_eq!(all.sample(&mut plan, &queue.lanes).len(), 3);
    }

    #[test]
    fn automatic_replay_backs_off_and_recovers_within_the_lane_budget() {
        let mut replay = Replay::default();
        let memory = 1 << 30;
        assert_eq!(replay.limits(memory).rows, 131_072);
        assert_eq!(replay.limits(memory / 4).rows, 32_768);
        assert_eq!(replay.limits(memory / 4).bytes, 4 << 20);
        replay.observe(Duration::from_secs(2));
        assert_eq!(replay.limits(memory).rows, 65_536);
        replay.observe(Duration::from_millis(750));
        assert_eq!(replay.limits(memory).rows, 65_536);
        for _ in 0..10 {
            replay.observe(Duration::from_secs(5));
        }
        assert_eq!(replay.limits(memory).rows, 32_768);
        assert_eq!(replay.limits(memory).bytes, 4 << 20);
        for _ in 0..10 {
            replay.observe(Duration::from_millis(200));
        }
        assert_eq!(replay.limits(memory).rows, 131_072);
        assert_eq!(replay.limits(memory).bytes, 16 << 20);
    }

    #[test]
    fn empty_wakeups_do_not_extend_the_deadline_or_move_the_data_cursor() {
        let mut queue = Queue::new(vec![route("one", "a")], 10);
        assert_eq!(queue.ready(&[20], 1).len(), 1);
        assert!(!queue.defer_empty(Instant::now()));
        queue.finish(0, 20, 7).unwrap();
        let last = queue.last_ack.unwrap();
        for (ms, ts) in [(50, 30), (199, 40)] {
            assert_eq!(queue.ready(&[ts], 1).len(), 1);
            assert!(queue.defer_empty(last + Duration::from_millis(ms)));
            assert_eq!(queue.through(ts), 20);
        }
        assert_eq!(queue.ready(&[50], 1)[0].after, 20);
        assert!(!queue.defer_empty(last + Duration::from_millis(200)));
        queue.finish(0, 50, 0).unwrap();
        assert_eq!(queue.through(50), 50);
        assert_eq!(queue.ready(&[60], 1)[0].after, 20);
        let mut multi = Queue::new(vec![route("one", "a"), route("two", "b")], 10);
        multi.last_ack = Some(last);
        assert!(!multi.defer_empty(last));
    }

    #[test]
    fn initial_window_applies_only_to_large_single_span_backlogs() {
        let mut queue = Queue::new(vec![route("one", "a")], 10);
        let full = DeliveryWindow::Full;
        let initial = crate::sorter::WindowLimits {
            rows: 4096,
            bytes: 8 << 20,
            ..Default::default()
        };
        assert_eq!(queue.delivery_limits(0, 65_535, 16 << 20, 1 << 30), full);
        assert_eq!(
            queue.delivery_limits(0, 65_536, 0, 1 << 30),
            DeliveryWindow::Fixed(initial)
        );
        assert_eq!(
            queue.delivery_limits(0, 1, 32 << 20, 1 << 30),
            DeliveryWindow::Fixed(initial)
        );
        queue.limits.rows = 100_000;
        assert_eq!(
            queue.delivery_limits(0, 120_000, 0, 1 << 30),
            DeliveryWindow::Fixed(queue.limits)
        );
        queue.limits = Default::default();
        queue.ready(&[20], 1);
        queue.finish(0, 20, 0).unwrap();
        assert_eq!(
            queue.delivery_limits(0, 120_000, 0, 1 << 30),
            DeliveryWindow::Fixed(initial)
        );
        queue.ready(&[30], 1);
        queue.finish(0, 30, 100).unwrap();
        assert_eq!(queue.delivery_limits(0, 120_000, 0, 1 << 30), full);
        let multi = Queue::new(vec![route("one", "a"), route("two", "a")], 10);
        assert_eq!(multi.delivery_limits(0, 120_000, 0, 1 << 30), full);
    }

    #[test]
    fn replay_limits_bound_later_batches_and_respect_explicit_overrides() {
        let mut queue = Queue::new(vec![route("one", "a")], 10);
        let replay = crate::sorter::WindowLimits {
            rows: 131_072,
            bytes: 16 << 20,
            ..Default::default()
        };
        assert_eq!(
            queue.delivery_limits(0, 1, 20 << 20, 1 << 30),
            DeliveryWindow::Replay(replay)
        );
        assert_eq!(
            queue.delivery_limits(0, 65_535, (32 << 20) - 1, 1 << 30),
            DeliveryWindow::Replay(replay)
        );
        queue.ready(&[20], 1);
        queue.finish(0, 20, 100).unwrap();
        assert_eq!(
            queue.delivery_limits(0, 131_072, 16 << 20, 1 << 30),
            DeliveryWindow::Full
        );
        assert_eq!(
            queue.delivery_limits(0, 131_073, 0, 1 << 30),
            DeliveryWindow::Replay(replay)
        );
        assert_eq!(
            queue.delivery_limits(0, 1, (16 << 20) + 1, 1 << 30),
            DeliveryWindow::Replay(replay)
        );
        queue.ready(&[30], 1);
        queue.finish(0, 30, 100).unwrap();
        assert_eq!(
            queue.delivery_limits(0, 600_000, 64 << 20, 1 << 30),
            DeliveryWindow::Replay(replay)
        );

        let mut multi = Queue::new(vec![route("one", "a"), route("two", "a")], 10);
        assert_eq!(
            multi.delivery_limits(1, 600_000, 64 << 20, 1 << 30),
            DeliveryWindow::Replay(replay)
        );
        multi.limits.interval_ms = 500;
        assert_eq!(
            multi.delivery_limits(1, 600_000, 64 << 20, 1 << 30),
            DeliveryWindow::Fixed(multi.limits)
        );
        queue.limits.rows = 300_000;
        assert_eq!(
            queue.delivery_limits(0, 600_000, 64 << 20, 1 << 30),
            DeliveryWindow::Fixed(queue.limits)
        );
    }

    #[test]
    fn reduced_replay_targets_apply_to_the_tail_and_only_to_the_affected_lane() {
        use DeliveryWindow::{Full, Replay};
        let mut queue = Queue::new(vec![route("one", "a"), route("two", "a")], 10);
        let memory = 256 << 20;
        let target = queue.lanes[0].replay.limits(memory);
        for rows in [131_073, 131_072, 117_232, 32_769] {
            assert_eq!(queue.delivery_limits(0, rows, 0, memory), Replay(target));
        }
        assert_eq!(queue.delivery_limits(0, 32_768, 4 << 20, memory), Full);
        assert_eq!(
            queue.delivery_limits(0, 1, (4 << 20) + 1, memory),
            Replay(target)
        );
        queue.lanes[0].replay.observe(Duration::from_secs(2));
        let reduced = queue.lanes[0].replay.limits(1 << 30);
        assert_eq!(
            queue.delivery_limits(0, 100_000, 0, 1 << 30),
            Replay(reduced)
        );
        assert_eq!(queue.delivery_limits(1, 100_000, 0, 1 << 30), Full);
        queue.lanes[0].replay.observe(Duration::from_millis(749));
        assert_eq!(queue.delivery_limits(0, 100_000, 0, 1 << 30), Full);
    }

    #[test]
    fn progress_batches_charge_one_rpc_and_preserve_the_data_worker_limit() {
        let workers = crate::dispatcher::MAX_PROGRESS_BATCH;
        let mut queue = Queue::new(
            (0..workers * 4 + 1)
                .map(|n| route(&format!("range-{n}"), "a"))
                .collect(),
            10,
        );
        let ends = vec![20; queue.lanes.len()];
        for _ in 0..3 {
            let ready = queue.ready(&ends, workers);
            assert_eq!(ready.len(), workers);
            assert!(queue.progress(&ready, workers).unwrap());
        }
        let data = queue.ready(&ends, workers);
        assert_eq!(data.len(), workers);
        assert!(queue.ready(&ends, workers).is_empty());
        assert_eq!(
            queue
                .lanes
                .iter()
                .filter(|lane| lane.in_flight.is_some())
                .count(),
            workers * 4
        );
        assert_eq!(
            queue
                .lanes
                .iter()
                .filter(|lane| lane.in_flight.is_some_and(|f| f.progress.is_none()))
                .count(),
            workers
        );
        assert_eq!(queue.through(20), 10);
        for index in 0..workers {
            queue.finish(index, 20, 0).unwrap();
            assert_eq!(queue.lanes[index].persisted, 10);
        }
        // Completing progress does not create an extra data writer slot.
        assert!(queue.ready(&ends, workers).is_empty());
        queue.finish(data[0].index, 20, 8).unwrap();
        assert_eq!(queue.ready(&ends, workers).len(), 1);
        assert_eq!(queue.through(20), 10);
    }

    #[test]
    fn progress_rpc_budget_defers_whole_batches_until_the_last_member_finishes() {
        let mut queue = Queue::new(
            (0..6).map(|n| route(&format!("range-{n}"), "a")).collect(),
            10,
        );
        let ends = [20; 6];
        for _ in 0..2 {
            let ready = queue.ready(&ends, 2);
            assert_eq!(ready.len(), 2);
            assert!(queue.progress(&ready, 2).unwrap());
        }
        let first_batch = queue.lanes[0].in_flight.unwrap().progress.unwrap();
        for partial in [false, true] {
            if partial {
                queue.finish(0, 20, 0).unwrap();
            }
            let ready = queue.ready(&ends, 2);
            assert_eq!(ready.len(), 2);
            assert!(!queue.progress(&ready, 2).unwrap());
            assert!(ready
                .iter()
                .all(|member| queue.lanes[member.index].in_flight.is_none()));
            assert_eq!(queue.through(20), 10);
        }
        queue.finish(1, 20, 0).unwrap();
        let ready = queue.ready(&ends, 2);
        assert_eq!(ready.len(), 2);
        assert!(queue.progress(&ready, 2).unwrap());
        assert_ne!(
            queue.lanes[ready[0].index].in_flight.unwrap().progress,
            Some(first_batch)
        );
        for index in 2..6 {
            queue.finish(index, 20, 0).unwrap();
        }
        assert_eq!(queue.through(20), 20);
        assert!(queue.lanes.iter().all(|lane| lane.persisted == 10));
        assert!(queue.finish(5, 20, 0).is_err());
    }
    #[test]
    fn empty_resolved_acknowledgements_do_not_skip_the_last_persisted_data_prefix() {
        let mut queue = Queue::new(vec![route("slow", "a"), route("fast", "b")], 10);
        assert_eq!(queue.ready(&[20, 20], 1).len(), 2);
        queue.finish(1, 20, 8).unwrap();
        assert_eq!(queue.through(20), 10);
        assert_eq!(queue.ready(&[20, 30], 1)[0].after, 20);
        queue.finish(1, 30, 0).unwrap();
        assert_eq!(queue.ready(&[20, 40], 1)[0].after, 20);
        queue.finish(1, 40, 0).unwrap();
        assert_eq!(queue.ready(&[20, 50], 1)[0].after, 20);
        queue.finish(1, 50, 16).unwrap();
        assert_eq!(queue.ready(&[20, 60], 1)[0].after, 50);
        assert_eq!(queue.through(60), 10);
        assert_eq!(queue.lanes[1].bytes, 24);
        queue.finish(1, 60, 0).unwrap();
        queue.finish(0, 20, 0).unwrap();
        assert_eq!(queue.through(60), 20);
    }

    #[test]
    fn range_queues_take_their_own_horizons_and_keep_the_root_below_the_ddl_horizon() {
        let mut queue = Queue::new(vec![route("slow", "a"), route("fast", "b")], 10);
        let ready = queue.ready(&[10, 40], 2);
        assert_eq!(
            ready
                .iter()
                .map(|lane| (lane.index, lane.after, lane.end))
                .collect::<Vec<_>>(),
            vec![(1, 10, 40)]
        );
        queue.finish(1, 40, 1).unwrap();
        assert_eq!(queue.through(40), 10);
        let ready = queue.ready(&[20, 60], 2);
        assert_eq!(
            ready
                .iter()
                .map(|lane| (lane.index, lane.after, lane.end))
                .collect::<Vec<_>>(),
            vec![(0, 10, 20), (1, 40, 60)]
        );
        queue.finish(0, 20, 1).unwrap();
        queue.finish(1, 60, 1).unwrap();
        assert_eq!(queue.through(60), 20);
        // The shared DDL/syncpoint bound remains authoritative even after
        // a range has persisted a further prefix in the same queue.
        assert_eq!(queue.through(15), 15);
    }

    #[test]
    fn blocked_range_keeps_the_global_gap_while_other_ranges_accept_later_prefixes() {
        let mut queue = Queue::new(
            vec![
                route("blocked", "a"),
                route("healthy", "a"),
                route("remote", "b"),
            ],
            10,
        );
        assert_eq!(queue.ready(&[20; 3], 2).len(), 3);
        queue.finish(1, 20, 1).unwrap();
        queue.finish(2, 20, 1).unwrap();
        assert_eq!(queue.through(20), 10);
        let ready = queue.ready(&[40; 3], 2);
        assert_eq!(
            ready
                .iter()
                .map(|lane| (lane.index, lane.after))
                .collect::<Vec<_>>(),
            vec![(1, 20), (2, 20)]
        );
        assert!(queue.ready(&[50; 3], 2).is_empty());
        assert!(queue.finish(1, 50, 1).is_err());
        queue.finish(1, 40, 1).unwrap();
        queue.finish(2, 40, 1).unwrap();
        assert_eq!(queue.through(40), 10);
        queue.finish(0, 20, 1).unwrap();
        assert_eq!(queue.through(40), 20);
        assert_eq!(queue.ready(&[40; 3], 2).len(), 1);
        queue.finish(0, 40, 1).unwrap();
        assert_eq!(queue.through(40), 40);
    }
}
