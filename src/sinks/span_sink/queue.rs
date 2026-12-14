//! One ordered delivery lane per range over the retained source sorter.
//! A slow lane holds the global prefix, while other lanes keep advancing.
use super::{Route, *};
use crate::{
    source::{Pd, Puller},
    worker::{Config, Control, Stopped},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::Ordering,
    time::Duration,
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
}
struct Queue {
    lanes: Vec<Lane>,
    cursor: usize,
    next_progress: u64,
}
impl Queue {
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
                })
                .collect(),
            cursor: 0,
            next_progress: 0,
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
    fn ready(&mut self, ends: &[u64], workers: usize) -> Vec<(usize, u64, u64, Route)> {
        assert_eq!(ends.len(), self.lanes.len());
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
            ready.push((index, lane.persisted, end, lane.route.clone()));
        }
        if let Some((last, _, _, _)) = ready.last() {
            self.cursor = (last + 1) % self.lanes.len();
        }
        ready
    }
    // Empty members use one RPC slot per cohort and never borrow a SQL
    // writer. Keep their own bounded budget while retaining every lane.
    fn progress(&mut self, members: &[(usize, u64)], workers: usize) -> Result<bool> {
        ensure!(
            !members.is_empty() && members.len() <= crate::dispatcher::MAX_PROGRESS_BATCH,
            "invalid queued progress batch"
        );
        let capture = self.lanes[members[0].0].route.capture.clone();
        for (index, end) in members {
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
            for (index, _) in members {
                self.lanes[*index].in_flight = None;
            }
            return Ok(false);
        }
        let batch = self.next_progress;
        self.next_progress += 1;
        for (index, end) in members {
            self.lanes[*index].in_flight = Some(Flight {
                end: *end,
                progress: Some(batch),
            });
        }
        Ok(true)
    }
    fn finish(&mut self, index: usize, end: u64, bytes: u64) -> Result<()> {
        let lane = &mut self.lanes[index];
        ensure!(
            lane.in_flight.is_some_and(|flight| flight.end == end) && end > lane.acknowledged,
            "sink range acknowledgement is outside its ordered queue"
        );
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
    active: &BTreeSet<String>,
) -> Result<()> {
    let checkpoint = puller.pipeline.checkpoint;
    if through <= checkpoint {
        return Ok(());
    }
    crate::syncpoint::before_checkpoint(control, pd, feed, checkpoint, through).await?;
    let mut progress = crate::sql_parallel::Progress {
        feed,
        catalog,
        end: through,
        active_spans: Some(active),
    };
    crate::sql_writer::transact(
        down,
        &mut progress,
        crate::sql_writer::Session {
            feed,
            checkpoint,
            end: Some(through),
            child_hash: None,
        },
        control,
        pd,
    )
    .await?;
    puller.pipeline.acknowledge(through).await?;
    control.publish_checkpoint(through);
    control.recovery.prune(through);
    Ok(())
}

type Completion = Vec<(usize, u64, u64)>;

#[allow(clippy::too_many_arguments)]
async fn admit(
    ready: Vec<(usize, u64, u64, Route)>,
    config: &Config,
    feed: &str,
    catalog: &crate::catalog::Catalog,
    jobs: &Table,
    puller: &mut Puller,
    control: &Control,
    memory: u64,
    transport: &mut Option<reqwest::Client>,
    tasks: &mut JoinSet<Result<Completion>>,
    queue: &mut Queue,
    workers: usize,
) -> Result<bool> {
    let mut progress = false;
    let mut empty = BTreeMap::<String, Vec<_>>::new();
    for (index, after, end, route) in ready {
        let after = after.max(puller.pipeline.checkpoint);
        let delivery = puller.sink_delivery(&route.span, after, end).await?;
        if !puller
            .pipeline
            .store
            .span_has_rows(Some(after), end, &route.span)
            .await?
        {
            empty
                .entry(route.capture.clone())
                .or_default()
                .push((index, after, end, route, delivery));
            continue;
        }
        let client = transport_for(transport, &config.tls)?;
        let mut input = puller.pipeline.reader(memory).await?;
        let mut child = control.fork(config, memory);
        let (config, feed, catalog, jobs) = (
            config.clone(),
            feed.to_owned(),
            catalog.clone(),
            jobs.clone(),
        );
        tasks.spawn(async move {
            let _delivery = delivery;
            let bytes = crate::dispatcher::span(
                &config,
                &feed,
                &catalog,
                &jobs,
                end,
                &mut input,
                route,
                after,
                &mut child,
                Some(&client),
            )
            .await?;
            Ok(vec![(index, end, bytes)])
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
            if !queue.progress(
                &chunk
                    .iter()
                    .map(|(index, _, end, _, _)| (*index, *end))
                    .collect::<Vec<_>>(),
                workers,
            )? {
                continue;
            }
            progress = true;
            let client = transport_for(transport, &config.tls)?;
            let mut input = puller.pipeline.reader(memory).await?;
            let child = control.fork(config, memory);
            let (config, feed, catalog, jobs) = (
                config.clone(),
                feed.to_owned(),
                crate::dispatcher::progress_catalog(
                    catalog,
                    chunk.iter().map(|(_, _, _, route, _)| route.table),
                )?,
                jobs.clone(),
            );
            tasks.spawn(async move {
                let mut deliveries = Vec::new();
                let mut ranges = Vec::new();
                let mut completed = Vec::new();
                for (index, after, end, route, delivery) in chunk {
                    deliveries.push(delivery);
                    ranges.push((route, after, end));
                    completed.push((index, end, 0));
                }
                crate::dispatcher::empty_spans(
                    &config, &feed, &catalog, &jobs, &mut input, ranges, &child, &client,
                )
                .await?;
                drop(deliveries);
                Ok(completed)
            });
        }
    }
    Ok(progress)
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
    let active = queue
        .lanes
        .iter()
        .map(|lane| lane.route.id())
        .collect::<BTreeSet<_>>();
    let memory = (control.sorter.memory_quota_bytes / queue.lanes.len().max(1) as u64).max(4096);
    let mut tasks = JoinSet::<Result<Vec<(usize, u64, u64)>>>::new();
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
            while let Some(result) = completed.take().or_else(||tasks.try_join_next()) {
                for (index, end, bytes) in result?? {
                    queue.finish(index, end, bytes)?;
                    puller.acknowledge_span(&queue.lanes[index].route.span,end).await?;
                }
            }
            let safe=barrier.map_or(scanned, |ts:u64|ts-1);
            let global=control.delivery_frontier(puller.pipeline.frontier());
            publish(down, pd, feed, catalog, queue.through(safe).min(global), puller, control, &active).await?;
            if barrier.is_some_and(|ts|queue.through(safe)>=safe && global>=ts) { return Ok(Some(global)); }
            if control.stopped() { return Err(Stopped.into()); }
            control.maintain(pd, feed, puller.pipeline.checkpoint).await?;
            if barrier.is_none() {
                let mut resolved=u64::MAX;
                for (id,(start,end)) in jobs.physical.iter().zip(jobs.spans()) {
                    resolved=resolved.min(puller.span_frontier(&crate::source::Span { table_id:*id,start,end })?);
                }
                resolved=control.delivery_frontier(resolved);
                if resolved>scanned {
                    barrier=ddl_barrier(puller,scanned,resolved,catalog,jobs,filter,names).await?;
                    scanned=resolved;
                    if let Some(ddl)=barrier.filter(|_|!received_source) {
                        log::info!("buffered DDL barrier before source receive feed={feed} checkpoint={} ddl={ddl} job_frontier={resolved}",puller.pipeline.checkpoint);
                    }
                    // Publish/admit against the classified prefix on the next
                    // iteration before waiting for another source frame.
                    continue;
                }
            }
            if adaptive_at.elapsed() >= crate::source::adaptive::PERIOD {
                adaptive_at = std::time::Instant::now();
                if let Some(spec) = config.region_split.as_ref().filter(|_| barrier.is_none() && control.recovery.range_blocks.is_empty()) {
                    let authority = config.authority.as_ref().unwrap();
                    let captures = authority.captures().await?;
                    let (mut plan, revision) = crate::source::layout::Plan::load(authority, feed).await?;
                    anyhow::ensure!(queue.lanes.iter().all(|lane|lane.route.layout_revision==revision), "source layout changed during adaptive scheduling");
                    let tables = catalog.tables()?;
                    for table in tables.iter().filter(|t|t.present()) {
                        plan.tables.entry(table.id).or_insert_with(||crate::source::layout::Layout {
                            physical: table.physical.clone(),
                            spans: queue.lanes.iter().filter(|lane|lane.route.table==table.id).map(|lane|crate::source::layout::Replica { id:lane.route.replica.clone(),capture:lane.route.capture.clone(),span:lane.route.span.clone() }).collect(),
                        });
                    }
                    let mut statuses = Vec::new();
                    for lane in &queue.lanes {
                        let table = tables.iter().find(|t|t.id==lane.route.table).unwrap();
                        if crate::source::regions::splittable(table, Some(spec))? {
                            statuses.push(crate::source::adaptive::Status { table:table.id,replica:lane.route.replica.clone(),checkpoint:lane.acknowledged,bytes:lane.bytes,working:true });
                        }
                    }
                    adaptive.refresh(pd,&plan,spec).await?;
                    let (physical,logical) = pd.tso().await?;
                    if let Some(next) = adaptive.plan(spec,&plan,&statuses,&captures,(physical as u64)<<18|logical as u64)? {
                        let Some(admission) = authority.try_admit(&crate::source::layout::key(feed)).await? else { continue; };
                        if crate::source::layout::Plan::load(&admission.authority,feed).await?.1 != revision { continue; }
                        if crate::dispatcher::topology::waiting(&admission.authority,feed).await? { return Err(crate::source::adaptive::Reconfigure.into()); }
                        // Stop admission at a fixed resolved prefix. Repeated
                        // layout changes must not cancel the slow lanes before
                        // their SQL acknowledgement can advance the root.
                        let horizon = safe.min(global);
                        let ends = vec![horizon; queue.lanes.len()];
                        loop {
                            admit(queue.ready(&ends, workers), config, feed, catalog, jobs, puller, control, memory, &mut rpc_transport, &mut tasks, &mut queue, workers).await?;
                            let Some(result) = tasks.join_next().await else { break; };
                            for (index, end, bytes) in result?? {
                                queue.finish(index, end, bytes)?;
                                puller.acknowledge_span(&queue.lanes[index].route.span,end).await?;
                            }
                        }
                        publish(down, pd, feed, catalog, queue.through(horizon), puller, control, &active).await?;
                        for table in &tables { if let Some(layout)=next.tables.get(&table.id) { layout.validate(table)?; } }
                        crate::dispatcher::recover_spans(config,feed,pd.cluster_id).await?;
                        next.commit(&admission.authority,feed,revision).await?;
                        return Err(crate::source::adaptive::Reconfigure.into());
                    }
                }
            }
            let ends=queue.lanes.iter().map(|lane|Ok(control.delivery_frontier(puller.span_frontier(&lane.route.span)?).min(safe))).collect::<Result<Vec<_>>>()?;
            if admit(queue.ready(&ends, workers), config, feed, catalog, jobs, puller, control, memory, &mut rpc_transport, &mut tasks, &mut queue, workers).await? {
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
            if pending < config.sorter.disk_quota_bytes / 2 || tasks.is_empty() {
                received_source = true;
                if puller.next_or_wake(control, async {
                    if let Some(result) = tasks.join_next().await {
                        completed = Some(result);
                    } else {
                        std::future::pending::<()>().await;
                    }
                }).await?.is_none() { return Err(Stopped.into()); }
            } else {
                tokio::select! { _=control.cancelled()=>return Err(Stopped.into()), result=tasks.join_next()=>completed=result, _=tokio::time::sleep(Duration::from_millis(20))=>{} }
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
#[path = "queue/tests.rs"]
mod tests;
