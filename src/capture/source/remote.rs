//! Capture-local TiKV event service. Resolved watermarks follow every row in
//! the interval; the caller's sink checkpoint remains the recovery authority.
use super::*;
use axum::{
    body::{Body, Bytes},
    extract::State,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    pin::Pin,
    sync::Mutex,
    task::{Context as TaskContext, Poll},
};
use tokio::sync::{oneshot, watch};
use tokio_util::task::TaskTracker;

pub(crate) mod local;
mod sharing;

// Match the native log puller's resolved-TS notification cadence. Continue
// ingesting every region update while a span waits for its next notification.
// Publication and retirement must always use the same complete prefix.
struct ResolvedAdvance {
    interval: Duration,
    last: Option<(u64, tokio::time::Instant)>,
}

impl ResolvedAdvance {
    fn new(low_latency: bool) -> Self {
        Self {
            interval: if low_latency {
                Duration::ZERO
            } else {
                super::puller_options::advance_interval()
            },
            last: None,
        }
    }

    fn due(&mut self, resolved: u64, initialized: bool, now: tokio::time::Instant) -> bool {
        if !initialized || self.interval.is_zero() {
            return true;
        }
        if let Some((previous, at)) = self.last {
            // A heartbeat can retire pins without advancing the frontier.
            // Preserve the existing regression checks in the publisher.
            if resolved <= previous {
                return true;
            }
            if now.duration_since(at) < self.interval {
                return false;
            }
        }
        self.last = Some((resolved, now));
        true
    }
}

// Configuration, rather than an initialized sink object, identifies the
// sink. Blackhole intentionally never constructs a live MQ sink.
async fn native_batch_limits(
    control: &crate::worker::Control,
    sql_count: Option<usize>,
) -> Result<Option<super::collector_batch::Limits>> {
    let Some(spec) = control.collector_batch else {
        return Ok(None);
    };
    let default_bytes = if !control.collector_sql || spec.bytes.is_some() {
        0
    } else if let Some(bytes) = control.sql_transport.max_packet() {
        bytes
    } else {
        use sqlx::Connection;
        let mut down =
            MySqlConnection::connect_with(&control.tls.sql_options(&control.downstream)?).await?;
        let bytes =
            sqlx::query_scalar::<_, u64>("SELECT CAST(@@global.max_allowed_packet AS UNSIGNED)")
                .fetch_one(&mut down)
                .await;
        down.close().await?;
        bytes.unwrap_or(64 << 20)
    };
    let limits = spec.resolve(
        if control.collector_sql {
            sql_count.unwrap_or(1)
        } else {
            4096
        },
        default_bytes,
    );
    Ok(Some(limits))
}

const PATH: &str = "/api/rust/source/stream";
const MAX_FRAME: usize = 1 << 28; // Same receive bound as the TiKV transport.

#[derive(Debug)]
pub(crate) struct Reconfigure(pub(crate) &'static str);
impl std::fmt::Display for Reconfigure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Reconfigure {}

#[derive(Debug)]
pub(super) struct RemoteFailure(String);
impl std::fmt::Display for RemoteFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "remote event service: {}", self.0)
    }
}
impl std::error::Error for RemoteFailure {}

fn valid_feed(source: u64, feed: &str) -> bool {
    let managed = feed.starts_with(&format!("{source}:managed:"));
    let redo = feed
        .strip_prefix(&format!("{source}:redo:"))
        .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok());
    (managed || redo) && feed.len() <= 512
}

#[derive(Clone, PartialEq, prost::Message)]
struct Envelope {
    #[prost(message, optional, tag = "1")]
    events: Option<cdcpb::ChangeDataEvent>,
    #[prost(string, tag = "2")]
    error: String,
    #[prost(bool, tag = "3")]
    fatal: bool,
    #[prost(uint64, optional, tag = "4")]
    sequence: Option<u64>,
    #[prost(bool, tag = "5")]
    handshake: bool,
}

#[derive(Default)]
struct Sequence(u64);
impl Sequence {
    fn expected(&self, handshake: bool, data: bool) -> Option<u64> {
        if handshake {
            if self.0 != 0 {
                return None;
            }
            Some(1)
        } else if self.0 == 0 {
            None
        } else if data {
            self.0.checked_add(1)
        } else {
            Some(self.0)
        }
    }
    fn accept(&mut self, sequence: Option<u64>, handshake: bool, data: bool) -> bool {
        let expected = self.expected(handshake, data);
        if let Some(expected) = expected {
            if sequence == Some(expected) {
                self.0 = expected;
                return true;
            }
        }
        false
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscribe {
    // Negotiated by the HTTP message-sender header. Keep the legacy JSON
    // request compatible with a source that does not support sequences yet.
    #[serde(skip)]
    receiver: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    only_reuse: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assignment: Option<layout::Assignment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    redo_source_parent: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    span: Option<Span>,
    #[serde(default)]
    recovery: crate::ddl_ts::Startup,
    source: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keyspace: Option<super::keyspace::Identity>,
    coordinator: String,
    epoch: u64,
    capture: String,
    feed: String,
    checkpoint: u64,
    old_values: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    bdr_mode: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    low_latency: bool,
    tables: Vec<Value>,
    sorter: crate::sorter::Spec,
}

pub(super) struct Membership {
    authority: crate::presence::Authority,
    source: u64,
    captures: Vec<(String, String)>,
    checked: tokio::time::Instant,
    routes: Vec<(String, u64)>,
    layouts: BTreeMap<i64, layout::Layout>,
    layout_revision: u64,
    region_split: Option<regions::Split>,
    loads: Vec<usize>,
    tables: BTreeMap<i64, Vec<i64>>,
}
impl Membership {
    pub(super) async fn new(
        authority: crate::presence::Authority,
        feed: &str,
        tables: &[&Table],
        pd: &mut Pd,
        split: Option<&regions::Split>,
    ) -> Result<Self> {
        crate::dispatcher::topology::merge::cancel_lost(&authority, feed).await?;
        if crate::dispatcher::topology::waiting(&authority, feed).await? {
            return Err(Reconfigure("source topology is waiting for dispatcher closure").into());
        }
        let _admission = authority.admit(&layout::key(feed)).await?;
        if crate::dispatcher::topology::waiting(&authority, feed).await? {
            return Err(Reconfigure("source topology is waiting for dispatcher closure").into());
        }
        let captures = authority.schedulable_captures(pd.cluster_id).await?;
        ensure!(!captures.is_empty(), "no event-service captures");
        let (mut plan, mut revision) = layout::Plan::load(&authority, feed).await?;
        // MQ delivery keeps one ordered acknowledgement stream. Its source
        // ranges can still run on different captures, with their minimum
        // watermark holding that stream behind every unfinished range.
        let initialized = if let Some(split) = split {
            plan.initialize_regions(pd, tables, &captures, split)
                .await?
        } else {
            false
        };
        let (layouts, changed) = plan.active(tables, &captures)?;
        if changed || initialized {
            revision = plan.commit(&authority, feed, revision).await?;
        }
        Ok(Self {
            source: pd.cluster_id,
            tables: tables
                .iter()
                .filter(|t| t.present())
                .map(|t| (t.id, t.physical.clone()))
                .collect(),
            loads: vec![0; captures.len()],
            authority,
            captures,
            checked: tokio::time::Instant::now(),
            routes: vec![(layout::key(feed), revision)],
            layouts,
            layout_revision: revision,
            region_split: split.cloned(),
        })
    }
    pub(super) fn layout_revision(&self) -> u64 {
        self.layout_revision
    }
    pub(super) fn can_extend(&self) -> bool {
        self.layouts.is_empty()
    }
    pub(super) async fn check(&mut self) -> Result<()> {
        if self.checked.elapsed() >= Duration::from_secs(2) {
            self.check_now().await?;
        }
        Ok(())
    }
    pub(super) async fn check_now(&mut self) -> Result<()> {
        self.authority.check().await?;
        if self.authority.schedulable_captures(self.source).await? != self.captures {
            return Err(Reconfigure(
                "event-service membership changed; rebuild subscriptions from the sink checkpoint",
            )
            .into());
        }
        for routes in self.routes.chunks(128) {
            if !self.authority.assignments_unchanged(routes).await? {
                return Err(Reconfigure("event-service placement changed; rebuild subscriptions from the acknowledged prefix").into());
            }
        }
        self.checked = tokio::time::Instant::now();
        Ok(())
    }
}

fn whole_source_index(loads: &mut [usize], hint: Option<usize>, stable_defaults: bool) -> usize {
    let default = loads
        .iter()
        .enumerate()
        .min_by_key(|(index, load)| (**load, *index))
        .unwrap()
        .0;
    let actual = hint.unwrap_or(default);
    // MQ keeps a single delivery prefix and reconstructs all Source paths
    // after a manual hint changes. Keep unhinted homes independent of other
    // tables' hints: an explicit move is not an instruction to move another
    // table back to the vacated capture. Membership changes can still balance
    // defaults using the new capture set.
    loads[if stable_defaults { default } else { actual }] += 1;
    actual
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn connect(
    pd: &mut Pd,
    tables: &[&Table],
    checkpoint: u64,
    old_values: bool,
    feed: &str,
    control: &crate::worker::Control,
    mut members: Membership,
    resume: Option<Resume>,
) -> Result<Puller> {
    let cached = match resume {
        Some(resume) => {
            resume
                .take(
                    pd.cluster_id,
                    pd.keyspace_identity(),
                    tables,
                    checkpoint,
                    old_values,
                    feed,
                    control,
                )
                .await?
        }
        None => None,
    };
    let durable_checkpoint = checkpoint;
    let created_physical = cached
        .as_ref()
        .map_or_else(BTreeSet::new, |r| r.created_physical().clone());
    let checkpoint = cached.as_ref().map_or(checkpoint, Resume::frontier);
    if let Some(previous) = &cached {
        log::info!(
            "reuse complete source prefix feed={feed} checkpoint={} source_start={checkpoint}",
            previous.pipeline.checkpoint
        );
    }
    struct Group<'a> {
        index: usize,
        tables: Vec<&'a Table>,
        span: Option<Span>,
        assignment: Option<layout::Assignment>,
    }
    let mut subscriptions = Vec::new();
    let mut loads = vec![0_usize; members.captures.len()];
    for replica in members.layouts.values().flat_map(|l| &l.spans) {
        let index = members
            .captures
            .iter()
            .position(|(id, _)| *id == replica.capture)
            .context("logical span target disappeared")?;
        loads[index] += 1;
    }
    let mut ordered = tables.iter().filter(|t| t.present()).collect::<Vec<_>>();
    ordered.sort_unstable_by_key(|t| t.id);
    for table in ordered {
        if let Some(layout) = members.layouts.get(&table.id) {
            for replica in &layout.spans {
                let index = members
                    .captures
                    .iter()
                    .position(|(capture, _)| *capture == replica.capture)
                    .context("logical span target disappeared")?;
                subscriptions.push(Group {
                    index,
                    tables: vec![table],
                    span: Some(replica.span.clone()),
                    assignment: Some(layout::Assignment {
                        table: table.id,
                        revision: members.layout_revision,
                        replica: replica.id.clone(),
                    }),
                });
            }
            continue;
        }
        let (target, revision) =
            crate::dispatcher::target_in(&members.authority, feed, table.id, &members.captures)
                .await?;
        let preferred = members
            .captures
            .iter()
            .position(|(capture, _)| *capture == target.capture)
            .context("source target capture disappeared")?;
        // Allocated TableIDs often advance by two. Modulo placement can put
        // every table (and the DDL job table) on one of two healthy captures.
        // Explicit hints keep their owner; unassigned source work balances
        // against the ranges already selected by the durable layout.
        let index = whole_source_index(
            &mut loads,
            (revision != 0).then_some(preferred),
            control.mq.is_some(),
        );
        members
            .routes
            .push((crate::dispatcher::hint(feed, table.id), revision));
        if control.span_sinks {
            for (physical, (start, end)) in table.physical.iter().zip(table.spans()) {
                subscriptions.push(Group {
                    index,
                    tables: vec![table],
                    span: Some(Span {
                        table_id: *physical,
                        start,
                        end,
                    }),
                    assignment: None,
                });
            }
        } else {
            // Collector pause and release belong to a dispatcher/table path,
            // rather than to every table placed on the same capture.
            subscriptions.push(Group {
                index,
                tables: vec![table],
                span: None,
                assignment: None,
            });
        }
    }
    let ids = (1..=subscriptions.len() as u64).collect::<Vec<_>>();
    // A redo CREATE cache is heterogeneous: only the previous domains
    // have complete retained input through the old resolved frontier.
    let new_ids = subscriptions
        .iter()
        .zip(&ids)
        .filter_map(|(group, id)| {
            group
                .tables
                .iter()
                .any(|table| {
                    table
                        .physical
                        .iter()
                        .any(|physical| created_physical.contains(physical))
                })
                .then_some(*id)
        })
        .collect::<Vec<_>>();
    let old_ids = ids
        .iter()
        .filter(|id| !new_ids.contains(id))
        .copied()
        .collect::<Vec<_>>();

    let fresh = cached.is_none();
    let mut puller = Puller::empty_reusing(
        pd,
        tables,
        checkpoint,
        old_values,
        feed,
        control,
        ids.clone(),
        cached,
    )
    .await?;
    if fresh {
        puller.pipeline.store.bind_spans(
            pd.codec(),
            subscriptions.iter().filter_map(|group| group.span.as_ref()),
        )?;
    }
    if !new_ids.is_empty() {
        // Lower only new paths before any initialized marker is admitted.
        // Until those paths resolve, publication cannot cross the CREATE.
        puller.pipeline.store.begin().await?;
        let floors = new_ids
            .iter()
            .map(|id| (*id, durable_checkpoint))
            .collect::<Vec<_>>();
        puller.pipeline.replace_regions(&new_ids, &floors).await?;
        puller.pipeline.store.finish().await?;
    }
    let (collector, receiver) =
        super::collector::Controller::new(&old_ids, checkpoint, control.sorter.queue_bytes());
    if !new_ids.is_empty() {
        collector.add(&new_ids, durable_checkpoint)?;
    }
    let mut sql_count = None;
    if control.mq.is_none() {
        let workers = control.sql_transport.pool().map_or_else(
            || {
                crate::sql_transport::Spec::parse(&control.downstream).map(|spec| {
                    spec.dml_connections(control.sql_tidb == Some(true))
                        .saturating_sub(1)
                })
            },
            |pool| Ok(pool.capacity().saturating_sub(1)),
        )?;
        let count = control.sql_batch.max_rows.saturating_mul(workers as usize);
        sql_count = Some(count);
        collector.batch_limits(count, control.sorter.batch_bytes());
    }
    if let Some(limits) = native_batch_limits(control, sql_count).await? {
        collector.native_batch_limits(limits);
        log::info!(
            "Native collector limits; feed={feed} count={} bytes={} queue_budget={}",
            limits.count,
            limits.bytes,
            control.sorter.queue_bytes()
        );
    }
    puller.collector = Some(receiver);
    puller.flow.collector = Some(collector);
    puller.pipeline.store.begin().await?;
    for id in &ids {
        puller
            .pipeline
            .push(
                *id,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await?;
        puller.subscriptions.insert(
            *id,
            ActiveSubscription {
                route: Default::default(),
                request: cdcpb::ChangeDataRequest {
                    region_id: *id,
                    request_id: 1,
                    ..Default::default()
                },
                address: String::new(),
                retry_at: None,
                reload: false,
            },
        );
    }
    puller.pipeline.store.finish().await?;
    for (group, region) in subscriptions.into_iter().zip(ids) {
        let retained_domain = !new_ids.contains(&region);
        let checkpoint = if retained_domain {
            checkpoint
        } else {
            durable_checkpoint
        };
        let (capture, address) = &members.captures[group.index];
        let mut recovery = control.recovery.subset(&group.tables);
        if let (Some(assignment), Some(span)) = (&group.assignment, &group.span) {
            recovery = recovery.for_range(assignment.table, &assignment.replica, span, checkpoint);
        } else if let Some(span) = &group.span {
            recovery = recovery.for_range(
                group.tables[0].id,
                &format!("table-{}", span.table_id),
                span,
                checkpoint,
            );
        }
        let ranges = group.span.clone().map_or_else(
            || {
                group
                    .tables
                    .iter()
                    .flat_map(|t| {
                        t.physical
                            .iter()
                            .zip(t.spans())
                            .map(|(id, (start, end))| Span {
                                table_id: *id,
                                start,
                                end,
                            })
                    })
                    .collect::<Vec<_>>()
            },
            |span| vec![span],
        );
        for span in ranges {
            puller.source_ranges.insert(span, region);
        }
        let request = Subscribe {
            receiver: Some(members.authority.local_capture_id.clone()),
            only_reuse: false,
            redo_source_parent: (feed.contains(":redo:") && group.assignment.is_some())
                .then_some(members.authority.epoch),
            assignment: group.assignment,
            span: group.span,
            recovery,
            source: pd.cluster_id,
            keyspace: pd.keyspace_identity(),
            coordinator: members.authority.capture_id.clone(),
            epoch: members.authority.coordinator_epoch,
            capture: capture.clone(),
            feed: feed.to_owned(),
            checkpoint,
            old_values,
            bdr_mode: control.bdr_mode,
            low_latency: control.low_latency,
            tables: group
                .tables
                .iter()
                .map(|t| serde_json::from_str(&t.fingerprint))
                .collect::<std::result::Result<_, _>>()?,
            sorter: control.sorter.clone(),
        };
        start_receiver(
            &mut puller,
            address.clone(),
            request,
            region,
            members.authority.tls.clone(),
            retained_domain,
        );
    }
    members.loads = loads;
    puller.members = Some(members);
    Ok(puller)
}

fn start_receiver(
    puller: &mut Puller,
    address: String,
    request: Subscribe,
    region: u64,
    tls: crate::tls::Transport,
    retained_domain: bool,
) {
    // Record the floor of each actual subscription. A later cache reuse must
    // retain these holes even when its new live stream starts at the frontier.
    for (span, id) in puller.source_ranges.iter() {
        if *id == region {
            let floor = request.recovery.position(span.table_id, request.checkpoint);
            // Only previously retained paths have complete raw input through
            // cached_through. An extension owns a new physical source domain.
            if !retained_domain || floor > puller.cached_through {
                puller
                    .coverage
                    .record(span, floor, puller.pipeline.checkpoint);
            }
        }
    }
    let sender = puller.sender.clone();
    let flow = puller.flow.clone();
    log::info!(
        "event-service subscription capture={} tables={} feed={} checkpoint={}",
        request.capture,
        request.tables.len(),
        request.feed,
        request.checkpoint
    );
    puller._tasks.spawn(async move {
        let collector = flow.collector.clone();
        if let Err(error) =
            receive_remote(address, request, region, sender.clone(), flow, tls).await
        {
            if let Some(collector) = collector {
                collector.fail(error);
            } else {
                let _ = sender.send(Err(error)).await;
            }
        }
    });
}

// A CREATE adds a whole table. Partial physical changes and removed ranges
// still rebuild the puller so no obsolete or overlapping path survives.
fn added_tables<'a>(
    previous: &BTreeMap<i64, Vec<i64>>,
    tables: &[&'a Table],
) -> Option<Vec<&'a Table>> {
    if previous.iter().any(|(id, physical)| {
        !tables
            .iter()
            .any(|t| t.present() && t.id == *id && t.physical == *physical)
    }) {
        return None;
    }
    let mut owned = BTreeSet::new();
    let mut added = Vec::new();
    for table in tables.iter().filter(|t| t.present()) {
        for physical in &table.physical {
            if !owned.insert(*physical) {
                return None;
            }
        }
        if !previous.contains_key(&table.id) {
            added.push(*table);
        }
    }
    Some(added)
}

/// Only complete fresh CREATE jobs may supply upcoming tables. Keep their
/// source birth barriers until the normal DDL path activates the exact table;
/// a missed barrier or changed physical identity requires an ordinary rebuild.
fn future_tables(
    previous: &[(Table, u64)],
    active: &[&Table],
    upcoming: &[(Table, u64)],
    checkpoint: u64,
) -> Option<Vec<(Table, u64)>> {
    let mut future = Vec::new();
    for (table, birth) in previous {
        if let Some(current) = active.iter().find(|current| current.id == table.id) {
            if *birth != checkpoint || current.physical != table.physical {
                return None;
            }
        } else if *birth <= checkpoint {
            return None;
        } else {
            future.push((table.clone(), *birth));
        }
    }
    let mut physical = future.iter().map(|(t, _)| t.physical.len()).sum::<usize>();
    for (table, birth) in upcoming {
        if *birth <= checkpoint || !table.present() {
            return None;
        }
        if active.iter().any(|t| t.id == table.id) || future.iter().any(|(t, _)| t.id == table.id) {
            continue;
        }
        if physical + table.physical.len() > 32 {
            break;
        }
        physical += table.physical.len();
        future.push((table.clone(), *birth));
    }
    // Reject aliases between any current or future physical range before
    // admitting paths or changing the membership/frontier.
    let mut owned = BTreeSet::new();
    for table in active.iter().copied().chain(future.iter().map(|(t, _)| t)) {
        if table.present() && table.physical.iter().any(|id| !owned.insert(*id)) {
            return None;
        }
    }
    Some(future)
}

pub(super) async fn extend(
    puller: &mut Puller,
    tables: &[&Table],
    checkpoint: u64,
    upcoming: &[(Table, u64)],
    control: &mut crate::worker::Control,
    redo_create: bool,
) -> Result<bool> {
    let Some(future) = future_tables(&puller.future, tables, upcoming, checkpoint) else {
        return Ok(false);
    };
    let mut subscribed = tables.to_vec();
    subscribed.extend(future.iter().map(|(t, _)| t));
    let old = puller
        .members
        .as_mut()
        .context("remote extension has no membership")?;
    let Some(added) = added_tables(&old.tables, &subscribed) else {
        return Ok(false);
    };
    if !redo_create {
        old.check().await?;
    } else {
        old.authority.check().await?;
    }
    let feed = puller.pipeline.feed.clone();
    let mut members = Membership::new(
        old.authority.clone(),
        &feed,
        &subscribed,
        &mut puller.pd,
        old.region_split.as_ref(),
    )
    .await?;
    if members.captures != old.captures {
        return Ok(false);
    }
    if redo_create {
        let unchanged = old
            .layouts
            .iter()
            .all(|(table, layout)| members.layouts.get(table) == Some(layout));
        let assigned = added.iter().all(|table| {
            members
                .layouts
                .get(&table.id)
                .is_some_and(|layout| layout.spans.len() == 1)
        });
        let compatible = layout::redo_source_compatible(
            &members.authority,
            &feed,
            members.authority.epoch,
            old.layout_revision,
            members.layout_revision,
        )
        .await?;
        if !future.is_empty() || !feed.contains(":redo:") || !unchanged || !assigned || !compatible
        {
            log::debug!("redo CREATE source extension rejected feed={feed} old_revision={} current_revision={} parent={} unchanged={unchanged} assigned={assigned} compatible={compatible}",old.layout_revision,members.layout_revision,members.authority.epoch);
            return Ok(false);
        }
        let key = layout::key(&feed);
        let hints = old
            .routes
            .iter()
            .filter(|(name, _)| *name != key)
            .cloned()
            .collect::<Vec<_>>();
        if !hints.is_empty() && !members.authority.assignments_unchanged(&hints).await? {
            return Ok(false);
        }
        members.routes.extend(hints);
    } else {
        if !members.can_extend() {
            return Ok(false);
        }
        ensure!(
            members.layout_revision == old.layout_revision,
            "event-service layout changed during source extension"
        );
        members.routes = old.routes.clone();
    }
    members.loads = old.loads.clone();
    let mut next = puller
        .subscriptions
        .keys()
        .next_back()
        .copied()
        .unwrap_or(0);
    let mut requests = Vec::new();
    for table in added {
        let start = future
            .iter()
            .find(|(t, _)| t.id == table.id)
            .map_or(checkpoint, |(_, birth)| *birth);
        let groups = if redo_create {
            let layout = members
                .layouts
                .get(&table.id)
                .context("redo CREATE has no assigned layout")?;
            layout
                .spans
                .iter()
                .map(|replica| {
                    let index = members
                        .captures
                        .iter()
                        .position(|(id, _)| *id == replica.capture)
                        .context("redo CREATE capture disappeared")?;
                    members.loads[index] += 1;
                    Ok((
                        index,
                        Some(replica.span.clone()),
                        vec![replica.span.clone()],
                        Some(layout::Assignment {
                            table: table.id,
                            revision: members.layout_revision,
                            replica: replica.id.clone(),
                        }),
                    ))
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            let (target, revision) = crate::dispatcher::target_in(
                &members.authority,
                &feed,
                table.id,
                &members.captures,
            )
            .await?;
            let hint = if revision == 0 {
                None
            } else {
                Some(
                    members
                        .captures
                        .iter()
                        .position(|(id, _)| *id == target.capture)
                        .context("source extension capture disappeared")?,
                )
            };
            let index = whole_source_index(&mut members.loads, hint, control.mq.is_some());
            members
                .routes
                .push((crate::dispatcher::hint(&feed, table.id), revision));
            let spans = table
                .physical
                .iter()
                .zip(table.spans())
                .map(|(id, (start, end))| Span {
                    table_id: *id,
                    start,
                    end,
                })
                .collect::<Vec<_>>();
            let groups = if control.span_sinks {
                spans
                    .into_iter()
                    .map(|span| (Some(span.clone()), vec![span]))
                    .collect::<Vec<_>>()
            } else {
                vec![(None, spans)]
            };
            groups
                .into_iter()
                .map(|(span, ranges)| (index, span, ranges, None))
                .collect()
        };
        for (index, span, ranges, assignment) in groups {
            next = next.checked_add(1).context("source path IDs exhausted")?;
            let mut recovery = control.recovery.subset(&[table]);
            if let Some(span) = &span {
                let identity = assignment
                    .as_ref()
                    .map(|a| a.replica.clone())
                    .unwrap_or_else(|| format!("table-{}", span.table_id));
                recovery = recovery.for_range(table.id, &identity, span, start);
            }
            let (capture, address) = &members.captures[index];
            let request = Subscribe {
                receiver: Some(members.authority.local_capture_id.clone()),
                only_reuse: false,
                redo_source_parent: redo_create.then_some(members.authority.epoch),
                assignment,
                span,
                recovery,
                source: puller.pd.cluster_id,
                keyspace: puller.pd.keyspace_identity(),
                coordinator: members.authority.capture_id.clone(),
                epoch: members.authority.coordinator_epoch,
                capture: capture.clone(),
                feed: feed.clone(),
                checkpoint: start,
                old_values: puller.template.extra_op != 0,
                bdr_mode: control.bdr_mode,
                low_latency: control.low_latency,
                tables: vec![serde_json::from_str(&table.fingerprint)?],
                sorter: control.sorter.clone(),
            };
            requests.push((next, address.clone(), request, ranges));
        }
    }
    let frontiers = requests
        .iter()
        .map(|(id, _, request, _)| (*id, request.checkpoint))
        .collect::<Vec<_>>();
    let ids = frontiers.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    puller.pipeline.store.begin().await?;
    puller.pipeline.replace_regions(&[], &frontiers).await?;
    for id in &ids {
        puller
            .pipeline
            .push(
                *id,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await?;
    }
    puller.pipeline.store.finish().await?;
    let collector = puller
        .flow
        .collector
        .as_ref()
        .context("remote extension has no collector")?;
    for (id, birth) in &frontiers {
        collector.add(&[*id], *birth)?;
    }
    let (physical, logical) = puller.pd.tso().await?;
    let now = (physical as u64) << 18 | logical as u64;
    control
        .table_replicating_ts
        .retain(|id, _| tables.iter().any(|t| t.id == *id && t.present()));
    for table in tables.iter().filter(|t| t.present()) {
        control.table_replicating_ts.entry(table.id).or_insert(now);
    }
    puller.set_tables(tables, checkpoint, control);
    for (table, birth) in &future {
        puller.add_table(table, *birth, control);
    }
    puller.future = future;
    for (id, address, request, ranges) in requests {
        for span in ranges {
            puller.source_ranges.insert(span, id);
        }
        puller.subscriptions.insert(
            id,
            ActiveSubscription {
                route: Default::default(),
                request: cdcpb::ChangeDataRequest {
                    region_id: id,
                    request_id: 1,
                    ..Default::default()
                },
                address: String::new(),
                retry_at: None,
                reload: false,
            },
        );
        start_receiver(
            puller,
            address,
            request,
            id,
            members.authority.tls.clone(),
            false,
        );
    }
    log::info!("event-service extended source feed={feed} checkpoint={checkpoint} new_paths={} retained_paths={}",
        ids.len(), puller.subscriptions.len() - ids.len());
    puller.members = Some(members);
    Ok(true)
}

fn scheduling_group(request: &Subscribe) -> Result<Option<i64>> {
    let Some(span) = &request.span else {
        return Ok(None);
    };
    let tables = request
        .tables
        .iter()
        .map(|value| Table::from_value(value, "", ""))
        .collect::<Result<Vec<_>>>()?;
    span.validate(&tables.iter().collect::<Vec<_>>())?;
    let whole = tables.iter().any(|table| {
        table
            .physical
            .iter()
            .zip(table.spans())
            .any(|(id, (start, end))| {
                *id == span.table_id && start == span.start && end == span.end
            })
    });
    Ok((!whole).then_some(span.table_id))
}

async fn receive_remote(
    address: String,
    request: Subscribe,
    region: u64,
    sender: mpsc::Sender<Result<Received>>,
    flow: Flow,
    tls: crate::tls::Transport,
) -> Result<()> {
    receive_remote_with_drop(address, request, region, sender, flow, tls, || async {
        crate::failpoints::active("ticdc-rs/collector/InjectDropEvent").await
    })
    .await
}
async fn receive_remote_with_drop<F, Fut>(
    address: String,
    mut request: Subscribe,
    region: u64,
    sender: mpsc::Sender<Result<Received>>,
    flow: Flow,
    tls: crate::tls::Transport,
    mut drop_event: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let client = tls
        .http()
        .connect_timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut generation = 0;
    loop {
        if let Some(collector) = &flow.collector {
            let (current, checkpoint) = collector.cursor(region);
            if current != generation {
                // A release can also arrive during the reconnect delay.
                request.checkpoint = checkpoint;
                generation = current;
            }
        }
        let receive = async {
            // Wait before opening HTTP so queued initialization does not trip
            // the stream's inactivity timeout. Whole physical ranges belong
            // to the default group and have no per-table scheduling cap.
            let physical = scheduling_group(&request)?;
            let mut initializing = flow.scheduling.acquire(&request.capture, physical).await?;
            let mut outgoing = client.post(tls.uri(&address, PATH)).json(&request);
            if let Some(receiver) = &request.receiver {
                // The request remains unchanged while its registration
                // command is lost; cancellation belongs to the outer select.
                while crate::messaging::dropped(
                    receiver,
                    &request.capture,
                    "command",
                    "source/register",
                )
                .await
                {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                outgoing = outgoing.header(crate::messaging::SENDER, receiver);
            }
            let offer = flow
                .readers
                .as_ref()
                .filter(|_| request.receiver.as_ref() == Some(&request.capture))
                .map(|r| r.offer(&request))
                .transpose()?;
            if let Some(offer) = &offer {
                outgoing = outgoing.header(local::HEADER, offer.id.to_string());
            }
            let response = outgoing.send().await?;
            receive_response(
                response,
                Subscription {
                    request: &request,
                    region,
                    generation,
                    sender: &sender,
                    flow: &flow,
                },
                &mut drop_event,
                &mut initializing,
                offer.as_ref().map(|offer| &offer.link),
            )
            .await
        };
        let reset = async {
            match &flow.collector {
                Some(collector) => collector.reset(region, generation).await,
                None => std::future::pending::<Option<u64>>().await,
            }
        };
        let checkpoint = tokio::select! {
            biased;
            _ = sender.closed() => return Ok(()),
            checkpoint = reset => checkpoint,
            checkpoint = receive => checkpoint?,
        };
        let Some(checkpoint) = checkpoint else {
            return Ok(());
        };
        // The collector handles OnDrop only after its admitted prefix and
        // active SQL handler complete. Memory release can instead fence that
        // pending prefix early. Both replay from consumed resolved progress.
        log::info!("received a dropEvent, need to reset the dispatcher; feed={} region={region} checkpoint={checkpoint} capture={}", request.feed, request.capture);
        request.checkpoint = checkpoint;
        tokio::select! {
            _ = sender.closed() => return Ok(()),
            _ = tokio::time::sleep(Duration::from_secs(1)) => {},
        }
    }
}
struct Subscription<'a> {
    request: &'a Subscribe,
    region: u64,
    generation: u64,
    sender: &'a mpsc::Sender<Result<Received>>,
    flow: &'a Flow,
}

async fn receive_response<F, Fut>(
    mut response: reqwest::Response,
    subscription: Subscription<'_>,
    drop_event: &mut F,
    initializing: &mut Option<tokio::sync::OwnedSemaphorePermit>,
    link: Option<&local::Link>,
) -> Result<Option<u64>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let Subscription {
        request,
        region,
        generation,
        sender,
        flow,
    } = subscription;
    if !response.status().is_success() {
        return Err(RemoteFailure(format!("{}: {}", response.url(), response.status())).into());
    }
    ensure!(
        response
            .headers()
            .get("x-ticdc-rs-capture-id")
            .and_then(|s| s.to_str().ok())
            == Some(request.capture.as_str()),
        "event-service capture identity changed"
    );
    let expected_keyspace = request
        .keyspace
        .as_ref()
        .map(|identity| identity.id.to_string());
    ensure!(
        response
            .headers()
            .get("x-ticdc-rs-keyspace-id")
            .map(|value| value.as_bytes())
            == expected_keyspace.as_deref().map(str::as_bytes),
        "event-service keyspace identity changed"
    );
    ensure!(
        response
            .headers()
            .get("x-ticdc-rs-event-protocol")
            .and_then(|h| h.to_str().ok())
            == Some("1"),
        "unsupported event-service protocol"
    );
    let tables = request
        .tables
        .iter()
        .map(|t| Table::from_value(t, "", ""))
        .collect::<Result<Vec<_>>>()?;
    if let Some(span) = &request.span {
        span.validate(&tables.iter().collect::<Vec<_>>())?;
    }
    let mut decoder = crate::messaging::FrameDecoder::default();
    let mut watermark = request.checkpoint;
    let sequenced = response
        .headers()
        .get("x-ticdc-rs-event-sequence")
        .is_some_and(|h| h == "1");
    ensure!(
        !sequenced || request.receiver.is_some(),
        "unsolicited event-service sequence protocol"
    );
    let mut sequence = Sequence::default();
    loop {
        if let Some(collector) = &flow.collector {
            if !collector.readable(region, generation).await {
                // The outer reset select owns the replacement checkpoint.
                return std::future::pending().await;
            }
        }
        let mut chunk = tokio::time::timeout(Duration::from_secs(30), response.chunk())
            .await??
            .context("event-service stream closed; replay from sink checkpoint")?;
        // Pause the next network read, not frames already in flight when
        // feedback changed. Those frames still need quota/OnDrop admission.
        while let Some(frame) = decoder
            .next(&mut chunk, 1..=MAX_FRAME)
            .map_err(|size| anyhow::anyhow!("invalid event-service frame length {size}"))?
        {
            let envelope = Envelope::decode(frame)?;
            if !envelope.error.is_empty() {
                ensure!(envelope.events.is_none(), "remote error also contains rows");
                if envelope.fatal {
                    return Err(Fatal(envelope.error).into());
                }
                return Err(RemoteFailure(envelope.error).into());
            }
            ensure!(!envelope.fatal, "remote frame has no error description");
            if envelope.handshake {
                ensure!(
                    sequenced && envelope.events.is_none(),
                    "invalid event-service handshake"
                );
                if !sequence.accept(envelope.sequence, true, false) {
                    log::warn!("remote event sequence gap; feed={} region={region} handshake=true received={:?}", request.feed, envelope.sequence);
                    if let Some(collector) = &flow.collector {
                        collector.sequence_gap(
                            region,
                            generation,
                            sequence.expected(true, false),
                            envelope.sequence,
                        );
                        return std::future::pending().await;
                    }
                    return Ok(Some(watermark));
                }
                continue;
            }
            let mut message = envelope.events.context("remote frame contains no events")?;
            ensure!(message.events.len() == 1, "invalid remote event count");
            let mut resolved = None;
            let mut rows = 0;
            for event in &mut message.events {
                event.region_id = region;
                event.request_id = 1;
                match &event.event {
                    Some(Event::Entries(entries)) => {
                        rows = entries.entries.len();
                        ensure!(
                            entries.entries.iter().all(|r| r.r#type
                                == cdcpb::event::LogType::Committed as i32
                                && r.commit_ts > watermark
                                && tables.iter().any(|t| t.matches_key(&r.key))
                                && request
                                    .span
                                    .as_ref()
                                    .is_none_or(|span| span.contains(&r.key))),
                            "invalid committed row from event service"
                        );
                    }
                    Some(Event::ResolvedTs(ts)) => {
                        ensure!(*ts >= watermark, "remote resolved watermark regressed");
                        resolved = Some(*ts);
                    }
                    _ => bail!("invalid event-service event"),
                }
            }
            ensure!(
                message.resolved_ts.is_none(),
                "invalid remote batch resolved watermark"
            );
            if sequenced && !sequence.accept(envelope.sequence, false, resolved.is_none()) {
                // A later resolved event carries the last concrete data
                // sequence, so a lost data frame cannot publish its watermark.
                log::warn!("remote event sequence gap; feed={} region={region} received={:?} last={} data={}", request.feed, envelope.sequence, sequence.0, resolved.is_none());
                if let Some(collector) = &flow.collector {
                    collector.sequence_gap(
                        region,
                        generation,
                        sequence.expected(false, resolved.is_none()),
                        envelope.sequence,
                    );
                    return std::future::pending().await;
                }
                return Ok(Some(watermark));
            }
            let interval = if let Some(link) = link.filter(|_| {
                matches!(&message.events[0].event, Some(Event::Entries(e)) if e.entries.is_empty())
            }) {
                let part = link.take(sequence.0)?;
                ensure!(part.first > watermark && part.through >= part.first,
                    "invalid local source interval");
                rows = part.rows as usize;
                // Admit the complete interval and its watermark together. A
                // dropped marker cannot release the subsequent resolved signal.
                resolved = Some(part.through);
                Some(part)
            } else {
                None
            };
            // Native OnDrop leaves resolved and control signals unchanged.
            // It replaces a data event with a reset, rather than admitting a
            // later watermark across the discarded batch.
            let forced_drop = drop_event().await;
            if flow.collector.is_none() && forced_drop && rows != 0 {
                log::debug!(
                    "Drop event; feed={} region={region} rows={rows} checkpoint={watermark}",
                    request.feed
                );
                return Ok(Some(watermark));
            }
            let charge = interval
                .as_ref()
                .map_or(0, |p| p.bytes.min(u64::from(flow.bytes)))
                + message.encoded_len() as u64
                + message
                    .events
                    .iter()
                    .map(|e| {
                        std::mem::size_of_val(e) as u64
                            + match &e.event {
                                Some(Event::Entries(entries)) => {
                                    (entries.entries.len()
                                        * std::mem::size_of::<cdcpb::event::Row>())
                                        as u64
                                }
                                _ => 0,
                            }
                    })
                    .sum::<u64>();
            // Managed collector memory is a soft quota with path feedback and
            // ordered OnDrop at 150%. A global hard permit would prevent that
            // branch and let one blocked path starve every sibling reader.
            // Raw pullers retain their existing hard admission limit.
            let permits = if flow.collector.is_some() {
                0
            } else {
                charge.min(u64::from(flow.bytes)).max(1) as u32
            };
            let permit = flow.limit.clone().acquire_many_owned(permits).await?;
            let current = flow.stats.queued_bytes.fetch_add(charge, Ordering::Relaxed) + charge;
            flow.stats
                .peak_queued_bytes
                .fetch_max(current, Ordering::Relaxed);
            let received = Received {
                interval,
                delivery: None,
                _batch_charges: Vec::new(),
                message,
                _charge: Charge {
                    _permit: permit,
                    bytes: charge,
                    stats: flow.stats.clone(),
                },
            };
            if let Some(collector) = &flow.collector {
                if !collector
                    .enqueue_with_drop(region, generation, received, forced_drop)
                    .await
                {
                    // Keep the old response alive until the collector reaches
                    // the marker; the outer reset select owns reconnection.
                    return std::future::pending().await;
                }
            } else if sender.send(Ok(received)).await.is_err() {
                return Ok(None);
            }
            if rows > 0 || resolved.is_some_and(|ts| ts > request.checkpoint) {
                // Handshakes and an unchanged checkpoint cannot mark a
                // dispatcher working. Release only after valid input admission.
                initializing.take();
            }
            if let Some(resolved) = resolved {
                watermark = resolved;
            }
        }
    }
}

// Each unbounded table selection has its own producer on a capture. A retry
// retires that selection's old producer even if its HTTP body is still closing;
// other tables keep their independent collector progress and queued frames.
// Bounded replicas retain their independent layout fences.
type GroupKey = (
    u64,
    Option<super::keyspace::Identity>,
    String,
    String,
    u64,
    Vec<i64>,
);
type Groups = Arc<Mutex<BTreeMap<GroupKey, (String, oneshot::Sender<()>)>>>;
struct GroupOwner {
    groups: Groups,
    key: GroupKey,
    id: String,
}
impl GroupOwner {
    fn replace(
        groups: &Groups,
        request: &Subscribe,
        id: &str,
        table_ids: &[i64],
    ) -> (Option<Self>, Option<oneshot::Receiver<()>>) {
        if request.assignment.is_some() || request.span.is_some() {
            return (None, None);
        }
        let mut selection = table_ids.to_vec();
        selection.sort_unstable();
        selection.dedup();
        let key = (
            request.source,
            request.keyspace.clone(),
            request.feed.clone(),
            request.coordinator.clone(),
            request.epoch,
            selection,
        );
        let (send, receive) = oneshot::channel();
        let previous = groups
            .lock()
            .unwrap()
            .insert(key.clone(), (id.into(), send));
        if let Some((_, previous)) = previous {
            let _ = previous.send(());
        }
        (
            Some(Self {
                groups: groups.clone(),
                key,
                id: id.into(),
            }),
            Some(receive),
        )
    }
}
impl Drop for GroupOwner {
    fn drop(&mut self) {
        let mut groups = self.groups.lock().unwrap();
        if groups.get(&self.key).is_some_and(|(id, _)| *id == self.id) {
            groups.remove(&self.key);
        }
    }
}

#[derive(Clone)]
pub(crate) struct Service {
    base: crate::worker::Config,
    registration: crate::presence::Authority,
    pd: Pd,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
    sessions: Arc<Mutex<BTreeMap<String, Value>>>,
    groups: Groups,
    sharing: sharing::Registry,
    producers: TaskTracker,
    drain: crate::presence::drain::Local,
}
impl Service {
    pub(crate) fn new(
        mut base: crate::worker::Config,
        registration: crate::presence::Authority,
        pd: Pd,
        directory: std::path::PathBuf,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Result<Self> {
        base.authority = None; // This service must never recursively distribute.
        let cache = directory.join("event-service");
        // The caller holds the capture data-directory lock. No stream from a
        // prior process can still own these disposable caches; the sink's
        // checkpoint, rather than a remote cache, defines recovery progress.
        if cache.exists() {
            std::fs::remove_dir_all(&cache)?;
        }
        std::fs::create_dir_all(&cache)?;
        base.sorter_dir = Some(cache);
        Ok(Self {
            drain: crate::presence::drain::Local::new(&registration),
            base,
            registration,
            pd,
            stopped,
            failed,
            sessions: Arc::default(),
            groups: Arc::default(),
            sharing: Default::default(),
            producers: TaskTracker::new(),
        })
    }
    pub(crate) fn with_drain(mut self, drain: crate::presence::drain::Local) -> Self {
        self.drain = drain;
        self
    }
    pub(crate) async fn wait_closed(&self) {
        // Dropping the HTTP body requests cancellation, but a producer may still
        // be polling a TiKV timer. Keep the runtime alive until it has exited.
        self.producers.close();
        self.producers.wait().await;
    }
    pub(crate) fn router(self) -> Router {
        Router::new()
            .route(PATH, post(subscribe))
            .route("/api/rust/source/subscriptions", get(subscriptions))
            .layer(axum::extract::DefaultBodyLimit::max(8 << 20))
            .with_state(self)
    }
    async fn verify(&self, request: &Subscribe) -> Result<()> {
        ensure!(
            !*self.failed.borrow() && !*self.stopped.borrow(),
            "event service is stopping"
        );
        ensure!(
            request.source == self.pd.cluster_id && request.capture == self.registration.capture_id,
            "event-service request belongs to a different source or capture"
        );
        ensure!(
            request.checkpoint > 0,
            "event-service checkpoint must be positive"
        );
        ensure!(
            valid_feed(self.pd.cluster_id, &request.feed),
            "invalid event-service feed identity"
        );
        if let (Some(assignment), Some(parent)) = (&request.assignment, request.redo_source_parent)
        {
            ensure!(
                request.feed.contains(":redo:"),
                "invalid additive redo Source parent"
            );
            // Check local capture ownership, live coordinator, geometry and
            // exact ancestry marker in one etcd snapshot. Separate reads can
            // straddle an atomic CREATE commit and falsely fence a live range.
            let records = self
                .registration
                .coordinator_assignments(
                    &request.coordinator,
                    request.epoch,
                    &[
                        layout::key(&request.feed),
                        layout::redo_create_marker(&request.feed),
                    ],
                    false,
                )
                .await?;
            let [plan, marker]: [crate::presence::AssignmentRecord; 2] = records
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid redo Source placement snapshot"))?;
            let (bytes, revision) = plan.context("logical source span layout absent")?;
            let plan: layout::Plan = serde_json::from_slice(&bytes)?;
            ensure!(
                revision == assignment.revision
                    || layout::redo_source_compatible_record(
                        &request.feed,
                        parent,
                        assignment.revision,
                        revision,
                        marker
                    )?,
                "logical source span revision changed"
            );
            plan.verify(assignment, request.span.as_ref(), &request.capture)?;
            return Ok(());
        }
        self.registration.check().await?;
        self.registration
            .verify_coordinator(&request.coordinator, request.epoch)
            .await?;
        if let Some(assignment) = &request.assignment {
            let (plan, revision) = layout::Plan::load(&self.registration, &request.feed).await?;
            ensure!(
                revision == assignment.revision,
                "logical source span revision changed"
            );
            plan.verify(assignment, request.span.as_ref(), &request.capture)?;
        }
        Ok(())
    }
}
async fn subscriptions(State(service): State<Service>) -> Json<Value> {
    let items = service
        .sessions
        .lock()
        .unwrap()
        .values()
        .cloned()
        .collect::<Vec<_>>();
    Json(
        json!({"capture_id":service.registration.capture_id,"total":items.len(),"items":items,"shared_producers":service.sharing.snapshot(),
            "node_store":service.base.node_store.as_ref().map(|store|store.snapshot())}),
    )
}
async fn subscribe(
    State(service): State<Service>,
    headers: axum::http::HeaderMap,
    Json(mut request): Json<Subscribe>,
) -> axum::response::Response {
    request.receiver = headers
        .get(crate::messaging::SENDER)
        .and_then(|h| h.to_str().ok())
        .filter(|id| !id.is_empty() && id.len() <= 128)
        .map(str::to_owned);
    match open_stream(service, request, &headers).await {
        Ok(response) => response,
        Err(error) => (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":format!("{error:#}")})),
        )
            .into_response(),
    }
}
struct Active {
    id: String,
    sessions: Arc<Mutex<BTreeMap<String, Value>>>,
    root: std::path::PathBuf,
    _group: Option<GroupOwner>,
    _drain: crate::presence::drain::local::Permit,
}
impl Drop for Active {
    fn drop(&mut self) {
        self.sessions.lock().unwrap().remove(&self.id);
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
struct Stream {
    receiver: mpsc::Receiver<std::result::Result<Bytes, std::io::Error>>,
    task: tokio::task::JoinHandle<()>,
}
impl Stream {
    fn spawn(
        producers: &TaskTracker,
        receiver: mpsc::Receiver<std::result::Result<Bytes, std::io::Error>>,
        produce: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Self {
        Self {
            receiver,
            task: producers.spawn(produce),
        }
    }
}
impl Drop for Stream {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl tokio_stream::Stream for Stream {
    type Item = std::result::Result<Bytes, std::io::Error>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().receiver.poll_recv(cx)
    }
}
struct Publisher {
    sender: mpsc::Sender<std::result::Result<Bytes, std::io::Error>>,
    local: String,
    receiver: String,
    sequence: Option<u64>,
    metrics: crate::ticdc_metrics::pipeline::PublishedFrontier,
}
impl Publisher {
    fn new(
        sender: mpsc::Sender<std::result::Result<Bytes, std::io::Error>>,
        local: String,
        receiver: Option<String>,
    ) -> Self {
        Self {
            sender,
            local,
            sequence: receiver.as_ref().map(|_| 1),
            receiver: receiver.unwrap_or_default(),
            metrics: Default::default(),
        }
    }
    async fn send(&self, envelope: Envelope, topic: &str) -> Result<()> {
        if crate::messaging::dropped(&self.local, &self.receiver, "event", topic).await {
            return Ok(());
        }
        self.sender
            .send(Ok(encode(envelope)?))
            .await
            .context("event-service consumer closed")
    }
    async fn handshake(&self) -> Result<()> {
        if self.sequence.is_some() {
            self.send(
                Envelope {
                    events: None,
                    error: String::new(),
                    fatal: false,
                    sequence: Some(1),
                    handshake: true,
                },
                "source/handshake",
            )
            .await?;
        }
        Ok(())
    }
    async fn frame(&mut self, event: Event) -> Result<()> {
        let started = std::time::Instant::now();
        let resolved_ts = match &event {
            Event::ResolvedTs(tso) => Some(*tso),
            _ => None,
        };
        let resolved = resolved_ts.is_some();
        if !resolved {
            if let Some(sequence) = &mut self.sequence {
                *sequence = sequence
                    .checked_add(1)
                    .context("source event sequence exhausted")?;
            }
        }
        let message = cdcpb::ChangeDataEvent {
            events: vec![cdcpb::Event {
                event: Some(event),
                ..Default::default()
            }],
            ..Default::default()
        };
        self.send(
            Envelope {
                events: Some(message),
                error: String::new(),
                fatal: false,
                sequence: self.sequence,
                handshake: false,
            },
            if resolved {
                "source/resolved"
            } else {
                "source/data"
            },
        )
        .await?;
        if let Some(tso) = resolved_ts {
            self.metrics.sent(tso);
        }
        crate::ticdc_metrics::pipeline::sent_source_frame(resolved, started.elapsed());
        Ok(())
    }
}

#[cfg(test)]
impl Publisher {
    fn legacy(sender: mpsc::Sender<std::result::Result<Bytes, std::io::Error>>) -> Self {
        Self::new(sender, String::new(), None)
    }
}

fn encode(envelope: Envelope) -> Result<Bytes> {
    let size = envelope.encoded_len();
    ensure!(
        size <= MAX_FRAME,
        "event-service frame exceeds transport bound"
    );
    let mut bytes = Vec::with_capacity(size + 4);
    bytes.extend_from_slice(&(size as u32).to_be_bytes());
    envelope.encode(&mut bytes)?;
    Ok(Bytes::from(bytes))
}
async fn publish_interval(
    pipeline: &mut Pipeline,
    resolved: u64,
    sender: &mut Publisher,
    budget: usize,
    mut on_rows: impl FnMut(usize),
) -> Result<()> {
    let started = std::time::Instant::now();
    sender.metrics.received(resolved);
    let mut scanned = 0;
    let result = send_interval(pipeline, resolved, sender, budget, |rows| {
        scanned += rows;
        on_rows(rows);
    })
    .await;
    if result.is_ok() {
        crate::ticdc_metrics::pipeline::event_scan(scanned, started.elapsed());
    }
    result
}

async fn send_interval(
    pipeline: &mut Pipeline,
    resolved: u64,
    sender: &mut Publisher,
    budget: usize,
    mut on_rows: impl FnMut(usize),
) -> Result<()> {
    // A sequenced loopback subscription uses the same collector and reset
    // checkpoint as a remote one. Sending every small commit separately
    // can starve the first watermark under repeated collector drops.
    if !sender.receiver.is_empty() {
        return publish_batched_interval(pipeline, resolved, sender, budget, on_rows).await;
    }
    let mut after_ts = pipeline.checkpoint;
    let mut bytes = 0usize;
    while let Some(ts) = pipeline.store.next_stamp(after_ts, resolved).await? {
        let mut after = Vec::new();
        loop {
            let mut rows = pipeline.store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            let count = rows.len();
            for row in &mut rows {
                row.r#type = cdcpb::event::LogType::Committed as i32;
                bytes = bytes.saturating_add(row.encoded_len());
            }
            sender
                .frame(Event::Entries(cdcpb::event::Entries { entries: rows }))
                .await?;
            on_rows(count);
        }
        after_ts = ts;
        // The entire raw interval is resolved and this cursor is ordered.
        // After every chunk of a commit has been sent, its prefix is also a
        // valid watermark. Let SQL writers start before a large scan ends.
        let retire = bytes >= budget.max(1);
        if ts < resolved && retire {
            sender.frame(Event::ResolvedTs(ts)).await?;
            pipeline.acknowledge(ts).await?;
            bytes = 0;
        }
    }
    // This cache is disposable. Retire its complete prefix after the ordered
    // resolved frame, rather than issuing deletes and statistics queries for
    // every source commit. A partial send never advances the cache checkpoint.
    sender.frame(Event::ResolvedTs(resolved)).await?;
    pipeline.acknowledge(resolved).await
}

async fn publish_rows(
    sender: &mut Publisher,
    rows: &mut Vec<cdcpb::event::Row>,
    on_rows: &mut impl FnMut(usize),
) -> Result<()> {
    if !rows.is_empty() {
        let count = rows.len();
        sender
            .frame(Event::Entries(cdcpb::event::Entries {
                entries: std::mem::take(rows),
            }))
            .await?;
        on_rows(count);
    }
    Ok(())
}

/// Consecutive commits share a bounded remote message. A loss must not force
/// thousands of tiny bootstrap commits to replay separately. Watermarks follow
/// a complete commit, including every frame of a commit larger than the budget.
async fn publish_batched_interval(
    pipeline: &mut Pipeline,
    resolved: u64,
    sender: &mut Publisher,
    budget: usize,
    mut on_rows: impl FnMut(usize),
) -> Result<()> {
    // Conservatively account for protobuf entry lengths and outer envelopes.
    // As on the raw puller, a single oversized row is still allowed to progress.
    // Loopback frames remain bounded by a sorter page even when the
    // checkpoint interval is much larger. A page boundary alone must not
    // add an intermediate resolved timestamp to the local stream.
    let local = sender.receiver == sender.local;
    let frame_budget = if local {
        budget.min(pipeline.store.spec.batch_bytes())
    } else {
        budget
    };
    let limit = frame_budget.saturating_sub(64).max(1);
    let mut buffered = Vec::new();
    let mut bytes = 0usize;
    let mut interval_bytes = 0usize;
    let mut after_ts = pipeline.checkpoint;
    while let Some(ts) = pipeline.store.next_stamp(after_ts, resolved).await? {
        let mut after = Vec::new();
        let mut flushed = false;
        loop {
            let rows = pipeline.store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            for mut row in rows {
                row.r#type = cdcpb::event::LogType::Committed as i32;
                let encoded = row.encoded_len();
                interval_bytes = interval_bytes.saturating_add(encoded);
                let size = encoded.saturating_add(16);
                if !buffered.is_empty() && bytes.saturating_add(size) > limit {
                    publish_rows(sender, &mut buffered, &mut on_rows).await?;
                    bytes = 0;
                    flushed = true;
                }
                buffered.push(row);
                bytes = bytes.saturating_add(size);
            }
        }
        after_ts = ts;
        let retire = if local {
            interval_bytes >= budget.max(1)
        } else {
            flushed
        };
        if retire && ts < resolved {
            // Flush the final fragment before acknowledging this commit. The
            // cache is disposable; its retirement remains batched, not per row.
            publish_rows(sender, &mut buffered, &mut on_rows).await?;
            sender.frame(Event::ResolvedTs(ts)).await?;
            pipeline.acknowledge(ts).await?;
            bytes = 0;
            interval_bytes = 0;
        }
    }
    publish_rows(sender, &mut buffered, &mut on_rows).await?;
    sender.frame(Event::ResolvedTs(resolved)).await?;
    pipeline.acknowledge(resolved).await
}
async fn open_stream(
    service: Service,
    request: Subscribe,
    headers: &axum::http::HeaderMap,
) -> Result<axum::response::Response> {
    // Cover the gap between checking the stop signal and spawning either producer.
    let _opening = service.producers.token();
    service.verify(&request).await?;
    let view = service.registration.drain_target(request.source).await?;
    service.drain.observe(&view)?;
    let drain = service.drain.enter(request.source)?;
    request.sorter.validate()?;
    ensure!(
        !request.tables.is_empty(),
        "empty event-service table selection"
    );
    let tables = request
        .tables
        .iter()
        .map(|t| Table::from_value(t, "", ""))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        tables.iter().all(Table::present),
        "event-service table is absent"
    );
    if let Some(span) = &request.span {
        span.validate(&tables.iter().collect::<Vec<_>>())?;
    }
    let mut pd = service
        .pd
        .source_for_keyspace(request.keyspace.as_ref())
        .await?;
    let starts = tables
        .iter()
        .flat_map(|table| {
            table.physical.iter().map(|id| {
                (
                    id.to_string(),
                    request.recovery.position(*id, request.checkpoint),
                )
            })
        })
        .filter(|(id, _)| {
            request
                .span
                .as_ref()
                .is_none_or(|span| *id == span.table_id.to_string())
        })
        .collect::<BTreeMap<_, _>>();
    let id = uuid::Uuid::new_v4().to_string();
    let directory = service.base.sorter_dir.as_ref().unwrap();
    let root = directory.join(&id);
    let local = if let Some(token) = headers.get(local::HEADER) {
        ensure!(
            request.capture == service.registration.local_capture_id,
            "foreign source reader"
        );
        Some(
            service
                .base
                .node_store
                .as_ref()
                .context("missing capture store")?
                .readers
                .take(&request, token.to_str()?)?,
        )
    } else {
        None
    };
    let shared = if crate::sorter::event_store_options::configured().enable_data_sharing {
        let extent = sharing::Extent::new(&request, &tables)?;
        if sharing::shareable(&request, &extent) {
            let (lease, created) = service.sharing.acquire(extent.clone(), directory, &id, request.checkpoint, request.only_reuse)
                .context("no reusable initialized event-store subscription covers the requested range and checkpoint")?;
            if created {
                sharing::start_producer(
                    service.clone(),
                    request.clone(),
                    tables.clone(),
                    pd.clone(),
                    lease.shared.clone(),
                )?;
            }
            Some(sharing::Subscription {
                extent,
                lease,
                reused: !created,
            })
        } else {
            ensure!(
                !request.only_reuse,
                "nonuniform recovery floors cannot reuse a common source window"
            );
            None
        }
    } else {
        ensure!(!request.only_reuse, "event-store data sharing is disabled");
        None
    };
    service.sessions.lock().unwrap().insert(id.clone(),json!({"id":id,"coordinator":request.coordinator,"receiver":request.receiver,
        "epoch":request.epoch,"feed":request.feed,"keyspace":request.keyspace,"table_ids":tables.iter().map(|t|t.id).collect::<Vec<_>>(),
        "checkpoint":request.checkpoint,"starts":starts,"span":request.span,"assignment":request.assignment,"resolved":request.checkpoint,"rows":0}));
    let table_ids = tables.iter().map(|table| table.id).collect::<Vec<_>>();
    let (group, mut superseded) = GroupOwner::replace(&service.groups, &request, &id, &table_ids);
    let active = Active {
        _drain: drain,
        _group: group,
        id: id.clone(),
        sessions: service.sessions.clone(),
        root: root.clone(),
    };
    let capture = service.registration.capture_id.clone();
    let (sender, receiver) = mpsc::channel(1);
    let sequenced = request.receiver.is_some();
    let keyspace = request
        .keyspace
        .as_ref()
        .map(|identity| identity.id.to_string());
    let producers = service.producers.clone();
    let stream = Stream::spawn(&producers, receiver, async move {
        let _active = active;
        let (_stop, mut control) = crate::worker::Control::new(service.base.upstream.clone());
        // The producer is the log service; its receiving collector owns drop
        // decisions after assembly, on either the local or remote path.
        control.source_collector = false;
        control.ordered_transactions = crate::sorter::SORTER_TXN;
        control.bdr_mode = request.bdr_mode;
        control.low_latency = request.low_latency;
        control.recovery = request.recovery.clone();
        control.encryption = service.base.encryption.clone();
        control.node_store = service.base.node_store.clone();
        control.sorter = request.sorter.limited_by(&service.base.sorter);
        control.sorter_dir = root.clone();
        let mut failed = service.failed.clone();
        let mut stopped = service.stopped.clone();
        let produce = async {
            let mut publisher = Publisher::new(
                sender.clone(),
                service.registration.local_capture_id.clone(),
                request.receiver.clone(),
            );
            publisher.handshake().await?;
            if let Some(subscription) = shared {
                return sharing::serve(
                    &service,
                    &request,
                    subscription,
                    local,
                    &mut publisher,
                    control.sorter.memory_quota_bytes,
                )
                .await;
            }
            let mut puller = Puller::connect_selection(
                &mut pd,
                &tables.iter().collect::<Vec<_>>(),
                request.checkpoint,
                request.old_values,
                &request.feed,
                &control,
                request.span.clone(),
            )
            .await?;
            let event_store = crate::sorter::event_store_options::configured();
            puller.pipeline.store.event_store_compression(event_store);
            let mut advance = ResolvedAdvance::new(request.low_latency);
            loop {
                let resolved = puller
                    .next(&mut control)
                    .await?
                    .context("event service cancelled")?;
                if !advance.due(
                    resolved,
                    puller.pipeline.initialized(),
                    tokio::time::Instant::now(),
                ) {
                    continue;
                }
                let budget = (control.sorter.memory_quota_bytes / 4).min(16 << 20) as usize;
                publish_interval(
                    &mut puller.pipeline,
                    resolved,
                    &mut publisher,
                    budget,
                    |count| {
                        if let Some(session) = service.sessions.lock().unwrap().get_mut(&id) {
                            session["rows"] =
                                json!(session["rows"].as_u64().unwrap() + count as u64);
                        }
                    },
                )
                .await?;
                if let Some(session) = service.sessions.lock().unwrap().get_mut(&id) {
                    session["resolved"] = json!(resolved);
                    session["event_store"] = json!({"compression_threshold":event_store.compression_threshold,"enable_zstd_compression":event_store.enable_zstd_compression,"compressed_encodes":control.stats.event_store_compressed_encodes.load(Ordering::Relaxed),"plain_encodes":control.stats.event_store_plain_encodes.load(Ordering::Relaxed)});
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let ownership = async {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                service.verify(&request).await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let replaced = async {
            if let Some(receiver) = superseded.as_mut() {
                let _ = receiver.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let result = tokio::select! { biased;
            _=replaced=>Ok(()),
            _=sender.closed()=>Ok(()),
            _=crate::presence::fenced(&mut failed)=>Ok(()),
            _=crate::presence::fenced(&mut stopped)=>Ok(()),
            result=ownership=>result,
            result=produce=>result,
        };
        if let Err(error) = result {
            log::warn!("event-service stream {id}: {error:#}");
            if let Ok(bytes) = encode(Envelope {
                events: None,
                error: format!("{error:#}"),
                fatal: error.is::<Fatal>(),
                sequence: None,
                handshake: false,
            }) {
                if crate::messaging::dropped(
                    &service.registration.local_capture_id,
                    request.receiver.as_deref().unwrap_or(""),
                    "event",
                    "source/error",
                )
                .await
                {
                    return;
                }
                tokio::select! {
                    _=sender.send(Ok(bytes))=>{},
                    _=crate::presence::fenced(&mut failed)=>{},
                    _=crate::presence::fenced(&mut stopped)=>{},
                }
            }
        }
    });
    let mut response = (
        [
            ("content-type", "application/x-ticdc-events"),
            ("x-ticdc-rs-capture-id", capture.as_str()),
            ("x-ticdc-rs-event-protocol", "1"),
        ],
        Body::from_stream(stream),
    )
        .into_response();
    if sequenced {
        response.headers_mut().insert(
            "x-ticdc-rs-event-sequence",
            axum::http::HeaderValue::from_static("1"),
        );
    }
    if let Some(keyspace) = keyspace {
        response.headers_mut().insert(
            "x-ticdc-rs-keyspace-id",
            axum::http::HeaderValue::from_str(&keyspace)?,
        );
    }
    Ok(response)
}

#[cfg(test)]
mod collector_default_tests {
    use super::*;

    #[tokio::test]
    async fn redo_native_collector_uses_its_own_count_and_log_bytes_without_sql_or_normal_overrides(
    ) {
        let mut config = crate::worker::Config::from_env().unwrap();
        config.downstream = "mysql://root@127.0.0.1:1".into();
        config.collector_batch = Some(super::super::collector_batch::Spec {
            count: Some(7),
            bytes: Some(11),
        });
        let (_, mut control) = crate::worker::Control::new(config.upstream.clone());
        for count in [Some(0), Some(3), Some(8192), None] {
            control.configure(&config);
            assert!(control.collector_sql);
            assert_eq!(
                native_batch_limits(&control, Some(999)).await.unwrap(),
                Some(super::super::collector_batch::Limits::new(7, 11))
            );
            control.configure_redo_collector(count).unwrap();
            assert!(!control.collector_sql);
            assert_eq!(
                native_batch_limits(&control, Some(999)).await.unwrap(),
                count.map(|count| super::super::collector_batch::Limits::new(
                    i64::from(count),
                    64 << 20
                ))
            );
        }
    }
    #[tokio::test]
    async fn non_sql_native_batch_defaults_do_not_open_a_sql_connection_before_sink_initialization()
    {
        for uri in [
            "blackhole://",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/native-collector?protocol=csv",
        ] {
            let mut config = crate::worker::Config::from_env().unwrap();
            config.mq = Some(crate::mq::Spec::parse(uri, vec![]).unwrap());
            config.downstream = "mysql://root@127.0.0.1:1".into();
            let (_, mut control) = crate::worker::Control::new(config.upstream.clone());
            for (count, bytes, expected) in [
                (
                    Some(3),
                    None,
                    super::super::collector_batch::Limits::new(3, 0),
                ),
                (
                    None,
                    Some(256),
                    super::super::collector_batch::Limits::new(4096, 256),
                ),
                (
                    Some(0),
                    None,
                    super::super::collector_batch::Limits::new(0, 0),
                ),
            ] {
                config.collector_batch = Some(super::super::collector_batch::Spec { count, bytes });
                control.configure(&config);
                assert!(control.mq.is_none());
                assert_eq!(
                    native_batch_limits(&control, Some(32768)).await.unwrap(),
                    Some(expected),
                    "{uri}"
                );
            }
            config.collector_batch = None;
            control.configure(&config);
            assert_eq!(native_batch_limits(&control, None).await.unwrap(), None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_stream::wrappers::ReceiverStream;

    #[test]
    fn resolved_notifications_coalesce_only_after_initialization_and_outside_low_latency() {
        let start = tokio::time::Instant::now();
        let mut bulk = ResolvedAdvance {
            interval: Duration::from_millis(100),
            last: None,
        };
        let mut fast = ResolvedAdvance::new(true);
        assert!(bulk.due(9, false, start));
        assert!(bulk.due(10, true, start));
        assert!(fast.due(10, true, start));
        for ms in [1, 50, 99] {
            let now = start + Duration::from_millis(ms);
            assert!(bulk.due(10, true, now));
            assert!(!bulk.due(10 + ms, true, now));
            assert!(fast.due(10 + ms, true, now));
        }
        assert!(bulk.due(110, true, start + Duration::from_millis(100)));
        assert!(!bulk.due(111, true, start + Duration::from_millis(101)));
        assert!(bulk.due(112, true, start + Duration::from_millis(200)));
    }

    #[tokio::test]
    async fn shutdown_waits_for_cancelled_stream_to_release_its_producer() {
        use futures_util::FutureExt;

        let producers = TaskTracker::new();
        let (_sender, receiver) = mpsc::channel(1);
        let (started, ready) = oneshot::channel();
        let (held, released) = oneshot::channel::<()>();
        let stream = Stream::spawn(&producers, receiver, async move {
            let _held = held;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        ready.await.unwrap();
        drop(stream);
        producers.close();

        // On this single-threaded runtime the abort cannot finish until we yield.
        assert!(producers.wait().now_or_never().is_none());
        tokio::time::timeout(Duration::from_secs(1), producers.wait())
            .await
            .unwrap();
        assert!(released.now_or_never().unwrap().is_err());
    }

    #[test]
    fn mq_manual_move_keeps_unrelated_default_source_homes() {
        let select = |hints: &[Option<usize>], stable: bool| {
            let mut loads = [0; 3];
            hints
                .iter()
                .map(|hint| whole_source_index(&mut loads, *hint, stable))
                .collect::<Vec<_>>()
        };
        let initial = select(&[None; 6], true);
        assert_eq!(initial, vec![0, 1, 2, 0, 1, 2]);
        // Moving one table from A onto its B or C peer must not immediately
        // send a different table back to A, as move_table/pulsar observed.
        for table in 0..initial.len() {
            for target in 0..3 {
                let mut hints = [None; 6];
                hints[table] = Some(target);
                let mut expected = initial.clone();
                expected[table] = target;
                assert_eq!(select(&hints, true), expected);
            }
        }
        let hints = [Some(2), None, None];
        assert_eq!(select(&hints, true), vec![2, 1, 2]);
        assert_eq!(select(&hints, false), vec![2, 0, 1]);
        // New membership still gets a balanced set of virtual default homes.
        let mut loads = [0; 2];
        assert_eq!(
            (0..6)
                .map(|_| whole_source_index(&mut loads, None, true))
                .collect::<Vec<_>>(),
            vec![0, 1, 0, 1, 0, 1]
        );
    }

    #[test]
    fn source_extension_retains_whole_tables_but_rejects_removed_or_partial_physical_ranges() {
        let old = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut new = old.clone();
        new.id += 100;
        new.physical = vec![new.id];
        let previous = [(old.id, old.physical.clone())].into_iter().collect();
        let added = added_tables(&previous, &[&old, &new]).unwrap();
        assert_eq!(added.iter().map(|t| t.id).collect::<Vec<_>>(), vec![new.id]);
        assert!(added_tables(&previous, &[&new]).is_none());
        let mut partitioned = old.clone();
        partitioned.physical.push(new.id);
        assert!(added_tables(&previous, &[&partitioned]).is_none());
        assert!(added_tables(&previous, &[&old]).unwrap().is_empty());
    }

    #[test]
    fn source_extension_rebuilds_when_logical_tables_change_physical_key_ownership() {
        let a = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut b = a.clone();
        b.id += 100;
        b.physical = vec![b.id];
        let previous = [(a.id, a.physical.clone()), (b.id, b.physical.clone())]
            .into_iter()
            .collect();
        let (mut left, mut right) = (a.clone(), b.clone());
        std::mem::swap(&mut left.physical, &mut right.physical);
        assert!(added_tables(&previous, &[&left, &right]).is_none());
        let mut replacement = a.clone();
        replacement.id += 200;
        assert!(added_tables(&previous, &[&replacement, &b]).is_none());
        let mut alias = a.clone();
        alias.id += 300;
        assert!(added_tables(&previous, &[&a, &b, &alias]).is_none());
        let mut renamed = a.clone();
        renamed.name = "renamed".into();
        assert!(added_tables(&previous, &[&renamed, &b]).unwrap().is_empty());
    }

    #[test]
    fn managed_future_creates_activate_at_birth_without_adding_their_paths_again() {
        let old = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut a = old.clone();
        a.id += 100;
        a.physical = vec![a.id];
        let mut b = old.clone();
        b.id += 200;
        b.physical = vec![b.id];
        let future = future_tables(&[], &[&old], &[(a.clone(), 20), (b.clone(), 30)], 10).unwrap();
        assert_eq!(
            future
                .iter()
                .map(|(t, birth)| (t.id, *birth))
                .collect::<Vec<_>>(),
            vec![(a.id, 20), (b.id, 30)]
        );
        let previous = [&old, &a, &b]
            .into_iter()
            .map(|t| (t.id, t.physical.clone()))
            .collect();
        let activated = future_tables(&future, &[&old, &a], &[], 20).unwrap();
        let mut subscribed = vec![&old, &a];
        subscribed.extend(activated.iter().map(|(t, _)| t));
        assert!(added_tables(&previous, &subscribed).unwrap().is_empty());
        assert_eq!(activated.len(), 1);
        assert_eq!(activated[0].0.id, b.id);
        assert!(future_tables(&activated, &[&old, &a, &b], &[], 30)
            .unwrap()
            .is_empty());
        // The buffered CREATE descriptions remain owned by the caller; the
        // planner never changes their schemas or the active table list.
        assert_eq!(future.len(), 2);
        assert_eq!(future[0].0.physical, a.physical);
    }

    #[test]
    fn managed_prefetch_rejects_missed_births_identity_changes_and_bounds_physical_ranges() {
        let old = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut new = old.clone();
        new.id += 100;
        new.physical = vec![new.id];
        let previous = vec![(new.clone(), 20)];
        assert!(future_tables(&previous, &[&old], &[], 20).is_none());
        assert!(future_tables(&previous, &[&old, &new], &[], 21).is_none());
        let mut changed = new.clone();
        changed.physical.push(new.id + 1);
        assert!(future_tables(&previous, &[&old, &changed], &[], 20).is_none());
        let mut alias = new.clone();
        alias.physical = old.physical.clone();
        assert!(future_tables(&[], &[&old], &[(alias, 20)], 10).is_none());
        assert!(future_tables(&[], &[&old], &[(new.clone(), 10)], 10).is_none());
        let upcoming = (0..40)
            .map(|n| {
                let mut t = new.clone();
                t.id += n;
                t.physical = vec![t.id];
                (t, 20 + n as u64)
            })
            .collect::<Vec<_>>();
        let bounded = future_tables(&[], &[&old], &upcoming, 10).unwrap();
        assert_eq!(
            bounded.iter().map(|(t, _)| t.physical.len()).sum::<usize>(),
            32
        );
    }

    #[tokio::test]
    async fn managed_future_frontiers_hold_each_birth_and_retain_rows_before_catalog_activation() {
        let root = std::env::temp_dir().join(format!("managed-future-{}", uuid::Uuid::new_v4()));
        let mut pipeline = crate::pipeline::Pipeline::new(
            [1],
            10,
            "future",
            &root,
            Default::default(),
            Default::default(),
        )
        .await
        .unwrap();
        let (collector, _receiver) = super::super::collector::Controller::new(&[1], 10, 4096);
        pipeline.store.begin().await.unwrap();
        pipeline
            .replace_regions(&[], &[(2, 20), (3, 30)])
            .await
            .unwrap();
        for (id, birth) in [(2, 20), (3, 30)] {
            collector.add(&[id], birth).unwrap();
            pipeline
                .push(
                    id,
                    cdcpb::event::Row {
                        r#type: 5,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(collector.cursor(id).1, birth);
        }
        pipeline
            .push(
                1,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        pipeline.store.finish().await.unwrap();
        pipeline.resolve(&[1], 40);
        assert_eq!(pipeline.frontier(), 20);
        pipeline.acknowledge(20).await.unwrap();
        pipeline
            .store
            .received(&cdcpb::event::Row {
                start_ts: 31,
                commit_ts: 35,
                key: b"future-row".to_vec(),
                value: b"retained".to_vec(),
                ..Default::default()
            })
            .await
            .unwrap();
        pipeline.resolve(&[2], 40);
        assert_eq!(pipeline.frontier(), 30);
        assert!(pipeline.acknowledge(31).await.is_err());
        pipeline.acknowledge(30).await.unwrap();
        assert_eq!(
            pipeline.store.batch(35, &[], None).await.unwrap()[0].value,
            b"retained"
        );
        pipeline.resolve(&[3], 40);
        assert_eq!(pipeline.frontier(), 40);
        assert_eq!(collector.cursor(2).1, 20);
        assert_eq!(collector.cursor(3).1, 30);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn event_sequences_require_handshake_and_detect_lost_data_without_counting_resolved() {
        let mut sequence = Sequence::default();
        assert!(!sequence.accept(Some(2), false, true));
        assert!(sequence.accept(Some(1), true, false));
        assert!(sequence.accept(Some(1), false, false));
        assert!(sequence.accept(Some(2), false, true));
        assert!(sequence.accept(Some(2), false, false));
        // Arbitrarily many resolved messages can disappear between data.
        assert!(sequence.accept(Some(3), false, true));
        assert!(!sequence.accept(Some(4), false, false));
        assert_eq!(sequence.0, 3);
        assert!(!sequence.accept(Some(5), false, true));
        assert!(!sequence.accept(None, false, true));
        assert!(!sequence.accept(Some(1), true, false));
    }
    #[tokio::test]
    async fn publisher_assigns_handshake_and_data_sequences_before_transport() {
        let (sender, mut receiver) = mpsc::channel(8);
        let mut publisher = Publisher::new(sender, "producer".into(), Some("reader".into()));
        publisher.handshake().await.unwrap();
        publisher.frame(Event::ResolvedTs(10)).await.unwrap();
        publisher
            .frame(Event::Entries(cdcpb::event::Entries {
                entries: vec![row()],
            }))
            .await
            .unwrap();
        publisher.frame(Event::ResolvedTs(20)).await.unwrap();
        drop(publisher);
        let mut frames = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            frames.push(Envelope::decode(&bytes[4..]).unwrap());
        }
        assert_eq!(
            frames.iter().map(|f| f.sequence).collect::<Vec<_>>(),
            [Some(1), Some(1), Some(2), Some(2)]
        );
        assert!(frames[0].handshake && frames[0].events.is_none());
        assert!(frames[1..]
            .iter()
            .all(|f| !f.handshake && f.events.is_some()));
    }

    #[tokio::test]
    async fn replacement_retires_only_its_legacy_group_and_old_drop_keeps_the_new_owner() {
        let groups: Groups = Arc::default();
        let mut request = request();
        request.assignment = None;
        request.span = None;
        let (old, old_retired) = GroupOwner::replace(&groups, &request, "old", &[1]);
        let old = old.unwrap();
        let mut other = request.clone();
        other.feed.push_str("-other");
        let (other_owner, mut other_retired) = GroupOwner::replace(&groups, &other, "other", &[1]);
        let mut epoch = request.clone();
        epoch.epoch += 1;
        let (epoch_owner, mut epoch_retired) = GroupOwner::replace(&groups, &epoch, "epoch", &[1]);
        let mut coordinator = request.clone();
        coordinator.coordinator.push_str("-other");
        let (coordinator_owner, mut coordinator_retired) =
            GroupOwner::replace(&groups, &coordinator, "coordinator", &[1]);
        let mut bounded = request.clone();
        bounded.span = Some(Span {
            table_id: 1,
            start: vec![0],
            end: vec![1],
        });
        assert!(GroupOwner::replace(&groups, &bounded, "bounded", &[1])
            .0
            .is_none());
        bounded.span = None;
        bounded.assignment = Some(layout::Assignment {
            table: 1,
            replica: "replica".into(),
            revision: 1,
        });
        assert!(GroupOwner::replace(&groups, &bounded, "replica", &[1])
            .0
            .is_none());
        request.checkpoint += 1;
        let (current, mut current_retired) =
            GroupOwner::replace(&groups, &request, "current", &[1]);
        tokio::time::timeout(Duration::from_secs(1), old_retired.unwrap())
            .await
            .unwrap()
            .unwrap();
        drop(old);
        assert_eq!(groups.lock().unwrap().len(), 4);
        for receiver in [
            &mut other_retired,
            &mut epoch_retired,
            &mut coordinator_retired,
            &mut current_retired,
        ] {
            assert!(matches!(
                receiver.as_mut().unwrap().try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        drop((current, other_owner, epoch_owner, coordinator_owner));
        assert!(groups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn table_retry_preserves_sibling_and_legacy_group_producers_on_the_same_capture() {
        let groups: Groups = Arc::default();
        let request = request();
        let (old, retired) = GroupOwner::replace(&groups, &request, "old", &[10]);
        let (sibling, mut sibling_retired) =
            GroupOwner::replace(&groups, &request, "sibling", &[20]);
        let (legacy, mut legacy_retired) =
            GroupOwner::replace(&groups, &request, "legacy", &[10, 20]);
        let (current, mut current_retired) =
            GroupOwner::replace(&groups, &request, "current", &[10]);
        tokio::time::timeout(Duration::from_secs(1), retired.unwrap())
            .await
            .unwrap()
            .unwrap();
        drop(old);
        assert_eq!(groups.lock().unwrap().len(), 3);
        for receiver in [
            &mut sibling_retired,
            &mut legacy_retired,
            &mut current_retired,
        ] {
            assert!(matches!(
                receiver.as_mut().unwrap().try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
        }
        drop((sibling, legacy, current));
        assert!(groups.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn selection_identity_ignores_order_duplicates_checkpoint_and_table_metadata() {
        let groups: Groups = Arc::default();
        let mut request = request();
        let (old, retired) = GroupOwner::replace(&groups, &request, "old", &[30, 10, 10]);
        request.checkpoint += 1;
        request.tables[0]["comment"] = json!("schema refreshed after DDL");
        let (current, mut current_retired) =
            GroupOwner::replace(&groups, &request, "current", &[10, 30]);
        tokio::time::timeout(Duration::from_secs(1), retired.unwrap())
            .await
            .unwrap()
            .unwrap();
        drop(old);
        assert_eq!(groups.lock().unwrap().len(), 1);
        assert!(matches!(
            current_retired.as_mut().unwrap().try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(current);
        assert!(groups.lock().unwrap().is_empty());
    }

    #[test]
    fn managed_and_redo_source_namespaces_bind_to_the_same_upstream_cluster() {
        let archive = "efb382c8-f970-4483-a1b2-f772311821f1";
        assert!(valid_feed(7, "7:managed:controller:feed"));
        assert!(valid_feed(7, &format!("7:redo:{archive}")));
        let meta = crate::redo::Meta {
            version: 1,
            id: archive.into(),
            base: 1,
            checkpoint: 1,
            resolved: 1,
            retained_from: None,
            capture: json!({"owner":"7:managed:controller:feed/redo/g","cluster_id":7}),
        };
        let observer = crate::redo::discovery::subscription(&meta).unwrap();
        assert!(valid_feed(7, &observer));
        assert!(!valid_feed(8, &observer));
        assert_ne!(
            observer,
            crate::dispatcher::schema::session_key(&crate::redo::discovery::feed(&meta).unwrap())
        );
        for feed in [
            format!("8:redo:{archive}"),
            "7:redo:not-an-archive-id".into(),
            format!("7:redo:{archive}/child"),
            "8:managed:controller:feed".into(),
            archive.into(),
        ] {
            assert!(!valid_feed(7, &feed), "{feed}");
        }
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_redo_additive_create_keeps_live_paths_and_fences_nonadditive_aba() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let token = uuid::Uuid::new_v4().to_string();
        let (failed, failure) = watch::channel(false);
        let (_stop, stopped) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("redo-additive-source-{token}"),
            &address,
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let owner = presence.authority().unwrap();
        let mut pd = Pd::connect(&endpoint).await.unwrap();
        let feed = format!("{}:redo:{token}", pd.cluster_id);
        let parent = owner
            .assign(&feed, b"redo-additive".to_vec(), &owner.local_capture_id)
            .await
            .unwrap();
        let root = std::env::temp_dir().join(format!("redo-additive-source-{token}"));
        let mut base = crate::worker::Config::from_env().unwrap();
        base.sorter = crate::sorter::Spec {
            memory_quota_bytes: 8 << 20,
            disk_quota_bytes: 64 << 20,
        };
        let service = Service::new(
            base,
            presence.registration(),
            pd.clone(),
            root.join("service"),
            stopped,
            failure,
        )
        .unwrap();
        let (_cancel, mut control) = crate::worker::Control::new(String::new());
        control.authority = Some(parent.clone());
        control.downstream = "mysql://root@127.0.0.1:1/unused".into();
        control.sorter_dir = root.join("client");
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table_for = |id: i64| {
            let mut info = job["binlog"]["TableInfo"].clone();
            info["id"] = id.into();
            Table::from_value(&info, "test", "additive").unwrap()
        };
        let old = table_for(101);
        let new = table_for(102);
        let third = table_for(103);
        let layout_for = |table: &Table| {
            let (start, end) = table.spans()[0].clone();
            layout::Layout {
                physical: vec![table.id],
                spans: vec![layout::Replica {
                    id: format!("replica-{}", table.id),
                    capture: owner.local_capture_id.clone(),
                    span: Span {
                        table_id: table.id,
                        start,
                        end,
                    },
                }],
            }
        };
        let mut plan = layout::Plan::default();
        plan.tables.insert(old.id, layout_for(&old));
        let first = plan.commit(&parent, &feed, 0).await.unwrap();
        let now = pd.tso().await.unwrap();
        let checkpoint = (now.0 as u64) << 18 | now.1 as u64;
        let mut puller = Puller::connect(&mut pd, &[&old], checkpoint, true, &feed, &mut control)
            .await
            .unwrap();
        let mut req = request();
        req.source = pd.cluster_id;
        req.feed = feed.clone();
        req.capture = owner.local_capture_id.clone();
        req.coordinator = owner.capture_id.clone();
        req.epoch = owner.coordinator_epoch;
        req.redo_source_parent = Some(parent.epoch);
        req.assignment = Some(layout::Assignment {
            table: old.id,
            revision: first,
            replica: plan.tables[&old.id].spans[0].id.clone(),
        });
        req.span = Some(plan.tables[&old.id].spans[0].span.clone());
        req.checkpoint = checkpoint;
        service.verify(&req).await.unwrap();
        let original_path = puller.source_ranges.iter().next().unwrap().1;
        puller.pipeline.resolve(&[original_path], checkpoint + 40);
        puller.pipeline.acknowledge(checkpoint + 10).await.unwrap();
        let before = plan.clone();
        plan.tables.insert(new.id, layout_for(&new));
        let mut admission = parent.admit(&layout::key(&feed)).await.unwrap();
        assert_ne!(admission.authority.epoch, parent.epoch);
        let second = plan
            .commit_redo_create(&admission.authority, &feed, &before, first, parent.epoch)
            .await
            .unwrap();
        admission.close().await;
        service.verify(&req).await.unwrap();
        assert!(puller
            .extend_redo_create(&[&old, &new], checkpoint + 10, &mut control)
            .await
            .unwrap());
        assert_eq!(puller.source_ranges.iter().count(), 2);
        assert_eq!(
            puller
                .source_ranges
                .iter()
                .find(|(span, _)| span.table_id == old.id)
                .unwrap()
                .1,
            original_path
        );
        let new_path = puller
            .source_ranges
            .iter()
            .find(|(span, _)| span.table_id == new.id)
            .unwrap()
            .1;
        assert_eq!(
            puller.pipeline.region_resolved(original_path).unwrap(),
            checkpoint + 40
        );
        assert_eq!(
            puller.pipeline.region_resolved(new_path).unwrap(),
            checkpoint + 10
        );
        assert_eq!(puller.pipeline.frontier(), checkpoint + 10);
        assert!(puller.pipeline.acknowledge(checkpoint + 20).await.is_err());
        let before = plan.clone();
        plan.tables.insert(third.id, layout_for(&third));
        let mut admission = parent.admit(&layout::key(&feed)).await.unwrap();
        assert_ne!(admission.authority.epoch, parent.epoch);
        let third_revision = plan
            .commit_redo_create(&admission.authority, &feed, &before, second, parent.epoch)
            .await
            .unwrap();
        admission.close().await;
        service.verify(&req).await.unwrap();
        assert!(!layout::redo_source_compatible(
            &parent,
            &feed,
            parent.epoch + 1,
            first,
            third_revision
        )
        .await
        .unwrap());
        // While a real admission commits additional layouts, the old Source
        // reader must observe the plan and marker at one revision, never a
        // mismatched pair straddling the atomic CREATE transaction.
        let verifier = service.clone();
        let old_req = req.clone();
        let (done, stop) = watch::channel(false);
        let (started, ready) = tokio::sync::oneshot::channel();
        let checking = tokio::spawn(async move {
            verifier.verify(&old_req).await.unwrap();
            started.send(()).unwrap();
            let mut checks = 1;
            while !*stop.borrow() {
                verifier.verify(&old_req).await.unwrap();
                checks += 1;
                tokio::task::yield_now().await;
            }
            checks
        });
        ready.await.unwrap();
        let mut last = third_revision;
        for id in 104..116 {
            let table = table_for(id);
            let before = plan.clone();
            plan.tables.insert(table.id, layout_for(&table));
            let mut admission = parent.admit(&layout::key(&feed)).await.unwrap();
            last = plan
                .commit_redo_create(&admission.authority, &feed, &before, last, parent.epoch)
                .await
                .unwrap();
            admission.close().await;
        }
        done.send_replace(true);
        assert!(checking.await.unwrap() > 1);
        service.verify(&req).await.unwrap();
        let mut changed = plan.clone();
        changed.tables.get_mut(&old.id).unwrap().spans[0].id = "replacement".into();
        let changed_revision = changed.commit(&parent, &feed, last).await.unwrap();
        assert!(service.verify(&req).await.is_err());
        let restored = plan.commit(&parent, &feed, changed_revision).await.unwrap();
        assert!(service.verify(&req).await.is_err());
        assert!(
            !layout::redo_source_compatible(&parent, &feed, parent.epoch, first, restored)
                .await
                .unwrap()
        );
        drop(puller);
        drop(service);
        presence.close().await;
        std::fs::remove_dir_all(root).unwrap();
        println!("REDO_ADDITIVE_SOURCE_NATIVE live_old_path_retained=true new_domain_fences_root=true nonadditive_aba_rejected=true wrong_parent_rejected=true atomic_snapshot_concurrent_creates_verified=true");
    }

    fn request() -> Subscribe {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "fixture", true).unwrap();
        Subscribe {
            receiver: None,
            only_reuse: false,
            assignment: None,
            redo_source_parent: None,
            span: None,
            recovery: Default::default(),
            source: 1,
            keyspace: None,
            coordinator: "coordinator".into(),
            epoch: 2,
            capture: "worker".into(),
            feed: "1:managed:controller:feed".into(),
            checkpoint: 10,
            old_values: true,
            bdr_mode: false,
            low_latency: false,
            tables: vec![serde_json::from_str(&table.fingerprint).unwrap()],
            sorter: crate::sorter::Spec::default(),
        }
    }
    #[test]
    fn local_reader_offers_are_single_use_and_bound_to_the_subscription_and_capture() {
        let registry = local::Registry::default();
        let mut req = request();
        req.receiver = Some(req.capture.clone());
        let offer = registry.offer(&req).unwrap();
        let token = offer.id.to_string();
        assert!(local::Registry::default().take(&req, &token).is_err());
        registry.take(&req, &token).unwrap();
        assert!(registry.take(&req, &token).is_err());
        let offer = registry.offer(&req).unwrap();
        req.checkpoint += 1;
        assert!(registry.take(&req, &offer.id.to_string()).is_err());
        let offer = registry.offer(&req).unwrap();
        let token = offer.id.to_string();
        drop(offer);
        assert!(registry.take(&req, &token).is_err());
        req.receiver = Some("peer".into());
        let offer = registry.offer(&req).unwrap();
        assert!(registry.take(&req, &offer.id.to_string()).is_err());
    }

    #[test]
    fn subscription_wire_defaults_to_throughput_and_round_trips_low_latency() {
        let mut sub = request();
        let legacy = serde_json::to_value(&sub).unwrap();
        assert!(legacy.get("low_latency").is_none());
        assert!(
            !serde_json::from_value::<Subscribe>(legacy)
                .unwrap()
                .low_latency
        );
        sub.low_latency = true;
        assert!(
            serde_json::from_value::<Subscribe>(serde_json::to_value(sub).unwrap())
                .unwrap()
                .low_latency
        );
    }

    #[test]
    fn bdr_subscription_retains_legacy_default_and_transports_the_enabled_flag() {
        let request = request();
        let legacy = serde_json::to_value(&request).unwrap();
        assert!(legacy.get("bdr_mode").is_none());
        assert!(
            !serde_json::from_value::<Subscribe>(legacy.clone())
                .unwrap()
                .bdr_mode
        );
        let mut enabled = legacy;
        enabled["bdr_mode"] = json!(true);
        let request: Subscribe = serde_json::from_value(enabled).unwrap();
        assert!(request.bdr_mode);
        assert_eq!(serde_json::to_value(request).unwrap()["bdr_mode"], true);
    }

    fn row() -> cdcpb::event::Row {
        let table = Table::from_value(&request().tables[0], "", "").unwrap();
        let mut key = table.prefix;
        key.extend_from_slice(&3_u64.to_be_bytes());
        cdcpb::event::Row {
            key,
            commit_ts: 20,
            start_ts: 15,
            value: vec![1, 2, 3],
            old_value: vec![4, 5, 6],
            op_type: 1,
            r#type: cdcpb::event::LogType::Committed as i32,
            ..Default::default()
        }
    }
    #[test]
    fn scheduling_groups_exempt_whole_ranges_and_use_physical_partition_ids() {
        let mut request = request();
        assert_eq!(scheduling_group(&request).unwrap(), None);
        request.tables[0]["partition"] = json!({"enable":true,"type":2,"expr":"id","definitions":[
            {"id":501,"name":{"O":"p0","L":"p0"}},
            {"id":502,"name":{"O":"p1","L":"p1"}}
        ]});
        let table = Table::from_value(&request.tables[0], "", "").unwrap();
        assert_eq!(table.physical, vec![501, 502]);
        for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
            request.span = Some(Span {
                table_id: *id,
                start: start.clone(),
                end: end.clone(),
            });
            assert_eq!(scheduling_group(&request).unwrap(), None);
            let mut key = vec![b't'];
            key.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key.extend_from_slice(&5_u64.to_be_bytes());
            request.span.as_mut().unwrap().end = crate::codec::comparable(&key);
            assert_eq!(scheduling_group(&request).unwrap(), Some(*id));
        }
        request.span.as_mut().unwrap().table_id = 999;
        assert!(scheduling_group(&request).is_err());
    }

    #[tokio::test]
    async fn remote_initialization_permit_waits_for_valid_progress_and_releases_on_exit() {
        for finish in ["data", "resolved", "cancel", "error"] {
            let mut request = request();
            request.receiver = Some("reader".into());
            let table = Table::from_value(&request.tables[0], "", "").unwrap();
            let (start, _) = table.spans().remove(0);
            let mut key = table.prefix;
            key.extend_from_slice(&5_u64.to_be_bytes());
            request.span = Some(Span {
                table_id: table.physical[0],
                start,
                end: crate::codec::comparable(&key),
            });
            let group = scheduling_group(&request).unwrap();
            let split = regions::Split {
                threshold: 1,
                per_span: 1,
                write_threshold: 0,
                check_splittable: true,
                tuning: regions::Tuning {
                    scheduling_task_count_per_node: 1,
                    ..Default::default()
                },
            };
            let admission = super::super::scheduling::Admission::new(Some(&split));
            let (frames, stream) = mpsc::channel::<std::result::Result<Bytes, std::io::Error>>(8);
            let stream = Arc::new(Mutex::new(Some(stream)));
            let (opened, mut requests) = mpsc::channel(1);
            let app = Router::new().route(
                PATH,
                post(move || {
                    let stream = stream.lock().unwrap().take().unwrap();
                    let opened = opened.clone();
                    async move {
                        opened.send(()).await.unwrap();
                        (
                            [
                                ("x-ticdc-rs-capture-id", "worker"),
                                ("x-ticdc-rs-event-protocol", "1"),
                                ("x-ticdc-rs-event-sequence", "1"),
                            ],
                            Body::from_stream(ReceiverStream::new(stream)),
                        )
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap().to_string();
            let server = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let (sender, mut receiver) = mpsc::channel(8);
            let mut flow = drop_flow();
            flow.scheduling = admission.clone();
            let task = tokio::spawn(receive_remote_with_drop(
                address,
                request,
                7,
                sender,
                flow,
                Default::default(),
                || async { false },
            ));
            tokio::time::timeout(Duration::from_secs(2), requests.recv())
                .await
                .unwrap()
                .unwrap();
            frames
                .send(Ok(Bytes::from(
                    [handshake(), sequenced(encoded(Event::ResolvedTs(10)), 1)].concat(),
                )))
                .await
                .unwrap();
            let unchanged = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(matches!(
                unchanged.message.events[0].event,
                Some(Event::ResolvedTs(10))
            ));
            assert!(
                tokio::time::timeout(
                    Duration::from_millis(10),
                    admission.acquire("worker", group)
                )
                .await
                .is_err(),
                "{finish}"
            );
            match finish {
                "cancel" => {
                    task.abort();
                    assert!(task.await.unwrap_err().is_cancelled());
                }
                "error" => {
                    let bytes = encode(Envelope {
                        events: None,
                        error: "source failed".into(),
                        fatal: true,
                        sequence: None,
                        handshake: false,
                    })
                    .unwrap();
                    frames.send(Ok(bytes)).await.unwrap();
                    assert!(task.await.unwrap().unwrap_err().is::<Fatal>());
                }
                _ => {
                    let frame = if finish == "data" {
                        sequenced(committed_frame(20), 2)
                    } else {
                        sequenced(encoded(Event::ResolvedTs(20)), 1)
                    };
                    frames.send(Ok(Bytes::from(frame))).await.unwrap();
                    tokio::time::timeout(Duration::from_secs(2), receiver.recv())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    // The stream stays live while a sibling initialization can start.
                    let next = tokio::time::timeout(
                        Duration::from_secs(2),
                        admission.acquire("worker", group),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    assert!(next.is_some());
                    assert!(!task.is_finished());
                    drop(next);
                    task.abort();
                    let _ = task.await;
                }
            }
            let released =
                tokio::time::timeout(Duration::from_secs(2), admission.acquire("worker", group))
                    .await
                    .unwrap()
                    .unwrap();
            assert!(released.is_some());
            server.abort();
            let _ = server.await;
        }
    }
    fn encoded(event: Event) -> Vec<u8> {
        let message = cdcpb::ChangeDataEvent {
            events: vec![cdcpb::Event {
                event: Some(event),
                ..Default::default()
            }],
            ..Default::default()
        };
        encode(Envelope {
            events: Some(message),
            error: String::new(),
            fatal: false,
            sequence: None,
            handshake: false,
        })
        .unwrap()
        .to_vec()
    }

    async fn publication_source(
        count: usize,
        value_bytes: usize,
    ) -> (Pipeline, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!("publication-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7],
            5,
            "publication-test",
            &root,
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
            Arc::default(),
        )
        .await
        .unwrap();
        pipeline.store.begin().await.unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let base = row();
        for i in 0..=count {
            let mut row = base.clone();
            let tail = row.key.len() - 8;
            row.key[tail..].copy_from_slice(&(i as u64).to_be_bytes());
            row.commit_ts = if i < count { 10 } else { 20 };
            row.start_ts = row.commit_ts - 1;
            row.value = vec![i as u8; value_bytes];
            row.r#type = cdcpb::event::LogType::Commit as i32;
            pipeline.store.committed(&row).await.unwrap();
        }
        pipeline.resolve(&[7], 30);
        pipeline.store.finish().await.unwrap();
        (pipeline, root)
    }
    #[tokio::test]
    async fn remote_publication_batches_within_budget_without_splitting_commit_watermarks() {
        for remote in [false, true] {
            let (mut pipeline, root) = publication_source(1025, 1024).await;
            let (sender, mut receiver) = mpsc::channel(32);
            let mut publisher = Publisher::new(
                sender,
                "producer".into(),
                Some(if remote { "reader" } else { "producer" }.into()),
            );
            publisher.handshake().await.unwrap();
            publish_interval(
                &mut pipeline,
                30,
                &mut publisher,
                if remote { 64 << 10 } else { 16 << 20 },
                |_| {},
            )
            .await
            .unwrap();
            drop(publisher);
            let mut sequence = Sequence::default();
            let mut rows = 0;
            let mut first_chunks = 0;
            let mut points = Vec::new();
            while let Some(bytes) = receiver.recv().await {
                let bytes = bytes.unwrap();
                if remote {
                    assert!(bytes.len() <= 64 << 10);
                }
                let frame = Envelope::decode(&bytes[4..]).unwrap();
                if frame.handshake {
                    assert!(sequence.accept(frame.sequence, true, false));
                    continue;
                }
                let event = frame.events.unwrap().events.remove(0).event.unwrap();
                assert!(sequence.accept(frame.sequence, false, matches!(event, Event::Entries(_))));
                match event {
                    Event::Entries(entries) => {
                        if entries.entries[0].commit_ts == 10 {
                            first_chunks += 1;
                        }
                        rows += entries.entries.len();
                    }
                    Event::ResolvedTs(ts) => {
                        assert_eq!(rows, if ts == 10 { 1025 } else { 1026 });
                        points.push(ts);
                    }
                    _ => unreachable!(),
                }
            }
            assert!(first_chunks > 1);
            assert_eq!(points, if remote { vec![10, 30] } else { vec![30] });
            assert_eq!(pipeline.checkpoint, 30);
            assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
            drop(pipeline);
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn cancelled_remote_interval_retires_only_its_fully_published_commit() {
        let (pipeline, root) = publication_source(1025, 1024).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let mut pipeline = pipeline;
            let mut publisher = Publisher::new(sender, "producer".into(), Some("reader".into()));
            publisher.handshake().await.unwrap();
            let result =
                publish_interval(&mut pipeline, 30, &mut publisher, 64 << 10, |_| {}).await;
            (pipeline, result)
        });
        let mut rows = 0;
        loop {
            let bytes = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let frame = Envelope::decode(&bytes[4..]).unwrap();
            if frame.handshake {
                continue;
            }
            match frame.events.unwrap().events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    assert!(entries.entries.iter().all(|r| r.commit_ts == 10));
                    rows += entries.entries.len();
                }
                Event::ResolvedTs(ts) => {
                    assert_eq!(ts, 10);
                    assert_eq!(rows, 1025);
                    break;
                }
                _ => unreachable!(),
            }
        }
        drop(receiver);
        let (pipeline, result) = task.await.unwrap();
        assert!(result.is_err());
        assert_eq!(pipeline.checkpoint, 10);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 1);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn remote_bootstrap_coalesces_hundreds_of_small_commits_into_one_bounded_message() {
        let (mut pipeline, root) = publication_source(0, 3).await;
        pipeline.store.begin().await.unwrap();
        for i in 1..=800_u64 {
            let mut value = row();
            let end = value.key.len();
            value.key[end - 8..].copy_from_slice(&i.to_be_bytes());
            value.commit_ts = 20 + i;
            value.start_ts = value.commit_ts - 1;
            value.value = vec![i as u8; 3];
            pipeline.store.committed(&value).await.unwrap();
        }
        pipeline.resolve(&[7], 1000);
        pipeline.store.finish().await.unwrap();
        let (sender, mut receiver) = mpsc::channel(4096);
        let mut publisher = Publisher::new(sender, "producer".into(), Some("reader".into()));
        publisher.handshake().await.unwrap();
        let mut published = 0;
        publish_interval(&mut pipeline, 1000, &mut publisher, 128 << 10, |n| {
            published += n
        })
        .await
        .unwrap();
        drop(publisher);
        let mut sequence = Sequence::default();
        let mut commits = Vec::new();
        let mut frames = 0;
        let mut points = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            assert!(bytes.len() <= 128 << 10);
            let frame = Envelope::decode(&bytes[4..]).unwrap();
            if frame.handshake {
                assert!(sequence.accept(frame.sequence, true, false));
                continue;
            }
            let event = frame.events.unwrap().events.remove(0).event.unwrap();
            assert!(sequence.accept(frame.sequence, false, matches!(event, Event::Entries(_))));
            match event {
                Event::Entries(rows) => {
                    frames += 1;
                    commits.extend(rows.entries.into_iter().map(|r| r.commit_ts));
                }
                Event::ResolvedTs(ts) => {
                    assert_eq!(commits.len(), 801);
                    points.push(ts);
                }
                _ => unreachable!(),
            }
        }
        assert_eq!(frames, 1);
        assert_eq!(published, 801);
        assert_eq!(commits, (20..=820).collect::<Vec<_>>());
        assert_eq!(points, [1000]);
        assert_eq!(pipeline.checkpoint, 1000);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn partial_publication_preserves_the_cache_prefix_until_resolved_can_be_sent() {
        let (mut pipeline, root) = publication_source(2, 3).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let result = publish_interval(
                &mut pipeline,
                30,
                &mut Publisher::legacy(sender.clone()),
                1 << 20,
                |_| {},
            )
            .await;
            (pipeline, result)
        });
        let first = receiver.recv().await.unwrap().unwrap();
        assert!(matches!(
            Envelope::decode(&first[4..])
                .unwrap()
                .events
                .unwrap()
                .events[0]
                .event,
            Some(Event::Entries(_))
        ));
        drop(receiver);
        let (mut pipeline, result) = task.await.unwrap();
        assert!(result.is_err());
        assert_eq!(pipeline.checkpoint, 5);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 3);
        let (sender, mut receiver) = mpsc::channel(8);
        publish_interval(
            &mut pipeline,
            30,
            &mut Publisher::legacy(sender.clone()),
            1 << 20,
            |_| {},
        )
        .await
        .unwrap();
        drop(sender);
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            let event = Envelope::decode(&bytes[4..])
                .unwrap()
                .events
                .unwrap()
                .events
                .remove(0)
                .event
                .unwrap();
            match event {
                Event::Entries(rows) => {
                    commits.extend(rows.entries.iter().map(|row| row.commit_ts))
                }
                Event::ResolvedTs(ts) => resolved.push(ts),
                _ => unreachable!(),
            }
        }
        assert_eq!(commits, [10, 10, 20]);
        assert_eq!(resolved, [30]);
        assert_eq!(pipeline.checkpoint, 30);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn publication_cursor_preserves_every_chunk_of_a_commit_before_the_next_tso() {
        let (mut pipeline, root) = publication_source(1025, 1024).await;
        let (sender, mut receiver) = mpsc::channel(32);
        let mut published = 0;
        publish_interval(
            &mut pipeline,
            30,
            &mut Publisher::legacy(sender.clone()),
            1 << 20,
            |count| published += count,
        )
        .await
        .unwrap();
        drop(sender);
        let mut first_frames = 0;
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            let bytes = bytes.unwrap();
            let event = Envelope::decode(&bytes[4..])
                .unwrap()
                .events
                .unwrap()
                .events
                .remove(0)
                .event
                .unwrap();
            match event {
                Event::Entries(rows) => {
                    if rows.entries[0].commit_ts == 10 {
                        first_frames += 1;
                    }
                    assert!(rows
                        .entries
                        .iter()
                        .all(|row| row.r#type == cdcpb::event::LogType::Committed as i32
                            && row.value.len() == 1024));
                    commits.extend(rows.entries.iter().map(|row| row.commit_ts));
                }
                Event::ResolvedTs(ts) => {
                    assert_eq!(commits.len(), if ts == 10 { 1025 } else { 1026 });
                    resolved.push(ts);
                }
                _ => unreachable!(),
            }
        }
        assert!(first_frames > 1);
        assert_eq!(published, 1026);
        assert_eq!(commits, [vec![10; 1025], vec![20]].concat());
        assert_eq!(resolved, [10, 30]);
        assert_eq!(pipeline.checkpoint, 30);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 0);
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn interrupted_publication_retires_only_the_prefix_with_a_queued_watermark() {
        let (mut pipeline, root) = publication_source(1, 3).await;
        let (sender, mut receiver) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let result = publish_interval(
                &mut pipeline,
                30,
                &mut Publisher::legacy(sender.clone()),
                1,
                |_| {},
            )
            .await;
            (pipeline, result)
        });
        let data = receiver.recv().await.unwrap().unwrap();
        assert!(matches!(
            Envelope::decode(&data[4..]).unwrap().events.unwrap().events[0].event,
            Some(Event::Entries(_))
        ));
        let resolved = receiver.recv().await.unwrap().unwrap();
        assert_eq!(
            Envelope::decode(&resolved[4..])
                .unwrap()
                .events
                .unwrap()
                .events[0]
                .event,
            Some(Event::ResolvedTs(10))
        );
        drop(receiver);
        let (mut pipeline, result) = task.await.unwrap();
        assert!(result.is_err());
        assert_eq!(pipeline.checkpoint, 10);
        assert_eq!(pipeline.store.stats.pending_rows.load(Ordering::Relaxed), 1);
        assert_eq!(pipeline.store.first(30).await.unwrap(), Some(20));
        drop(pipeline);
        std::fs::remove_dir_all(root).unwrap();
    }
    struct DropFixture {
        requests: Mutex<Vec<Subscribe>>,
        responses: Mutex<VecDeque<(Vec<u8>, &'static str)>>,
    }
    async fn drop_fixture(
        responses: Vec<(Vec<u8>, &'static str)>,
    ) -> (String, Arc<DropFixture>, tokio::task::JoinHandle<()>) {
        let fixture = Arc::new(DropFixture {
            requests: Mutex::default(),
            responses: Mutex::new(responses.into()),
        });
        async fn response(
            State(fixture): State<Arc<DropFixture>>,
            Json(request): Json<Subscribe>,
        ) -> impl IntoResponse {
            fixture.requests.lock().unwrap().push(request);
            let (bytes, capture) = fixture.responses.lock().unwrap().pop_front().unwrap();
            let sequenced = bytes
                .get(4..)
                .and_then(|body| {
                    let size = u32::from_be_bytes(bytes[..4].try_into().ok()?) as usize;
                    Envelope::decode(body.get(..size)?).ok()
                })
                .is_some_and(|frame| frame.sequence.is_some());
            let mut response = (
                [
                    ("x-ticdc-rs-capture-id", capture),
                    ("x-ticdc-rs-event-protocol", "1"),
                ],
                Body::from(bytes),
            )
                .into_response();
            if sequenced {
                response.headers_mut().insert(
                    "x-ticdc-rs-event-sequence",
                    axum::http::HeaderValue::from_static("1"),
                );
            }
            response
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let app = Router::new()
            .route(PATH, post(response))
            .with_state(fixture.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (address, fixture, server)
    }
    fn drop_flow() -> Flow {
        Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(1 << 20)),
            bytes: 1 << 20,
            stats: Arc::default(),
        }
    }
    fn committed_frame(ts: u64) -> Vec<u8> {
        let mut value = row();
        value.commit_ts = ts;
        value.start_ts = ts - 1;
        encoded(Event::Entries(cdcpb::event::Entries {
            entries: vec![value],
        }))
    }
    fn sequenced(bytes: Vec<u8>, sequence: u64) -> Vec<u8> {
        let mut frame = Envelope::decode(&bytes[4..]).unwrap();
        frame.sequence = Some(sequence);
        encode(frame).unwrap().to_vec()
    }
    fn handshake() -> Vec<u8> {
        encode(Envelope {
            events: None,
            error: String::new(),
            fatal: false,
            sequence: Some(1),
            handshake: true,
        })
        .unwrap()
        .to_vec()
    }
    #[tokio::test]
    async fn lost_remote_data_cannot_publish_resolved_and_replays_partial_rows_once() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    handshake(),
                    sequenced(encoded(Event::ResolvedTs(12)), 1),
                    sequenced(committed_frame(20), 2),
                    // Data sequence 3 disappeared, but its resolved signal arrives.
                    sequenced(encoded(Event::ResolvedTs(30)), 3),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    handshake(),
                    sequenced(committed_frame(20), 2),
                    sequenced(committed_frame(25), 3),
                    sequenced(encoded(Event::ResolvedTs(30)), 3),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let mut request = request();
        request.receiver = Some("reader".into());
        let mut flow = drop_flow();
        let (collector, mut receiver) = super::super::collector::Controller::new(&[7], 10, 1 << 20);
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request,
            7,
            sender,
            flow,
            Default::default(),
            || async { false },
        ));
        let root =
            std::env::temp_dir().join(format!("message-loss-replay-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7],
            10,
            "message-loss-test",
            &root,
            Default::default(),
            stats.clone(),
        )
        .await
        .unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: 5,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let mut points = Vec::new();
        for _ in 0..5 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            pipeline.store.begin().await.unwrap();
            for event in frame.message.events {
                match event.event.unwrap() {
                    Event::Entries(entries) => {
                        for row in entries.entries {
                            pipeline.push(7, row).await.unwrap();
                        }
                    }
                    Event::ResolvedTs(ts) => {
                        points.push(ts);
                        pipeline.resolve(&[7], ts);
                    }
                    _ => unreachable!(),
                }
            }
            pipeline.store.finish().await.unwrap();
            frame
                .delivery
                .take()
                .unwrap()
                .complete(pipeline.region_resolved(7).unwrap());
        }
        assert_eq!(points, [12, 30]);
        assert_eq!(collector.cursor(7), (1, 30));
        assert_eq!(pipeline.frontier(), 30);
        for ts in [20, 25] {
            assert_eq!(pipeline.store.batch(ts, &[], None).await.unwrap().len(), 1);
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        let checkpoints: Vec<_> = fixture
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|r| r.checkpoint)
            .collect();
        assert_eq!(checkpoints, [10, 12]);
        drop((receiver, legacy, pipeline));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        std::fs::remove_dir_all(root).unwrap();
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn lost_handshake_resets_but_lost_resolved_does_not_advance_the_sequence() {
        for lost_handshake in [true, false] {
            let complete = [
                handshake(),
                sequenced(committed_frame(20), 2),
                // Intermediate resolved signals may disappear freely.
                sequenced(committed_frame(25), 3),
                sequenced(encoded(Event::ResolvedTs(30)), 3),
            ]
            .concat();
            let mut responses = vec![(complete, "worker")];
            if lost_handshake {
                responses.insert(0, (sequenced(encoded(Event::ResolvedTs(30)), 3), "worker"));
            }
            let (address, fixture, server) = drop_fixture(responses).await;
            let mut request = request();
            request.receiver = Some("reader".into());
            let (sender, mut receiver) = mpsc::channel(8);
            let task = tokio::spawn(receive_remote_with_drop(
                address,
                request,
                7,
                sender,
                drop_flow(),
                Default::default(),
                || async { false },
            ));
            let mut events = Vec::new();
            while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
            {
                events.extend(
                    frame
                        .unwrap()
                        .message
                        .events
                        .into_iter()
                        .map(|e| e.event.unwrap()),
                );
            }
            assert_eq!(events.len(), 3);
            assert_eq!(events.last(), Some(&Event::ResolvedTs(30)));
            assert!(task
                .await
                .unwrap()
                .unwrap_err()
                .to_string()
                .contains("stream closed"));
            {
                let requests = fixture.requests.lock().unwrap();
                assert_eq!(requests.len(), if lost_handshake { 2 } else { 1 });
                assert!(requests.iter().all(|r| r.checkpoint == 10));
            }
            server.abort();
            let _ = server.await;
        }
    }
    #[tokio::test]
    async fn collector_release_closes_old_http_body_and_replays_from_consumed_progress() {
        let mut large = row();
        large.commit_ts = 15;
        large.start_ts = 14;
        large.value = vec![0; 3200];
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::Entries(cdcpb::event::Entries {
                        entries: vec![large],
                    })),
                    encoded(Event::ResolvedTs(100)),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    committed_frame(12),
                    committed_frame(15),
                    encoded(Event::ResolvedTs(20)),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let mut flow = drop_flow();
        let (collector, mut receiver) = super::super::collector::Controller::new(&[7, 8], 10, 4096);
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow.clone(),
            Default::default(),
            || async { false },
        ));
        let handed = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while stats.queued_bytes.load(Ordering::Relaxed) < 3000 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Keep path 7's handler busy while real transport buffers fill. Path 8
        // supplies new work after the native five-second deadlock interval.
        tokio::time::sleep(Duration::from_millis(5100)).await;
        collector
            .enqueue(
                8,
                0,
                Received {
                    interval: None,
                    message: cdcpb::ChangeDataEvent {
                        events: vec![cdcpb::Event {
                            region_id: 8,
                            request_id: 1,
                            event: Some(Event::ResolvedTs(20)),
                        }],
                        ..Default::default()
                    },
                    _charge: flow.raw_charge(32, async { false }).await.unwrap(),
                    delivery: None,
                    _batch_charges: Vec::new(),
                },
            )
            .await;
        assert_eq!(collector.generation(7), 1);
        let healthy = receiver.recv().await.unwrap().unwrap();
        assert_eq!(healthy.message.events[0].region_id, 8);

        let root = std::env::temp_dir().join(format!("collector-replay-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7, 8],
            10,
            "collector-test",
            &root,
            Default::default(),
            stats.clone(),
        )
        .await
        .unwrap();
        for id in [7, 8] {
            pipeline
                .push(
                    id,
                    cdcpb::event::Row {
                        r#type: 5,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
        }
        // The handed frame survives release, even though its acknowledgement
        // belongs to the old generation. Replaying it must keep one stored row.
        let mut frames = VecDeque::from([healthy, handed]);
        let mut resolved = Vec::new();
        for index in 0..5 {
            let mut frame = if index < 2 {
                frames.pop_front().unwrap()
            } else {
                tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap()
            };
            pipeline.store.begin().await.unwrap();
            for event in frame.message.events {
                match event.event.unwrap() {
                    Event::Entries(entries) => {
                        for row in entries.entries {
                            assert_eq!(row.value, vec![1, 2, 3]);
                            pipeline.push(event.region_id, row).await.unwrap();
                        }
                    }
                    Event::ResolvedTs(ts) => {
                        resolved.push(ts);
                        pipeline.resolve(&[event.region_id], ts);
                    }
                    _ => unreachable!(),
                }
            }
            pipeline.store.finish().await.unwrap();
            let delivery = frame.delivery.take().unwrap();
            let progress = pipeline.region_resolved(delivery.path()).unwrap();
            delivery.complete(progress);
        }
        assert_eq!(resolved, [20, 20]);
        assert_eq!(pipeline.frontier(), 20);
        assert_eq!(pipeline.checkpoint, 10);
        for ts in [12, 15] {
            assert_eq!(pipeline.store.batch(ts, &[], None).await.unwrap().len(), 1);
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].checkpoint, 10);
        }
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop((receiver, legacy, pipeline));
        std::fs::remove_dir_all(root).unwrap();
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn collector_release_supersedes_an_ordered_drop_before_its_prefix_is_consumed() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::ResolvedTs(12)),
                    committed_frame(20),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    committed_frame(12),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(20)),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let (collector, mut receiver) = super::super::collector::Controller::new(&[7], 10, 1 << 20);
        let mut flow = drop_flow();
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoked = calls.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                let call = invoked.fetch_add(1, Ordering::Relaxed);
                std::future::ready(call == 2)
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::Relaxed) < 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Memory release can supersede an ordered marker before its queued
        // prefix is consumed. Replay must use consumed watermark 10, not 12.
        collector.release_for_test(7);
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        for _ in 0..3 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match frame.message.events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    commits.extend(entries.entries.into_iter().map(|r| r.commit_ts))
                }
                Event::ResolvedTs(ts) => resolved.push(ts),
                _ => unreachable!(),
            }
            frame.delivery.take().unwrap().complete(10);
        }
        assert_eq!(commits, [12, 20]);
        assert_eq!(resolved, [20]);
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[1].checkpoint, 10);
        }
        drop((receiver, legacy));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn in_flight_frames_reach_quota_admission_after_their_path_is_paused() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [encoded(Event::ResolvedTs(12)), committed_frame(20)].concat(),
                "worker",
            ),
            (
                [committed_frame(20), encoded(Event::ResolvedTs(20))].concat(),
                "worker",
            ),
        ])
        .await;
        let (collector, mut receiver) =
            super::super::collector::Controller::new(&[7, 8, 9, 10], 10, 1024);
        let sql = collector.sink_delivery(&[7], 11);
        let mut flow = drop_flow();
        flow.collector = Some(collector.clone());
        let stats = flow.stats.clone();
        let other = collector.clone();
        let charged = stats.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoked = calls.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                let call = invoked.fetch_add(1, Ordering::Relaxed);
                let other = other.clone();
                let stats = charged.clone();
                async move {
                    if call == 0 {
                        let permit = Arc::new(Semaphore::new(0))
                            .acquire_many_owned(0)
                            .await
                            .unwrap();
                        stats.queued_bytes.fetch_add(2048, Ordering::Relaxed);
                        other
                            .enqueue_with_drop(
                                8,
                                0,
                                Received {
                                    interval: None,
                                    message: cdcpb::ChangeDataEvent {
                                        events: vec![cdcpb::Event {
                                            region_id: 8,
                                            event: Some(Event::Entries(cdcpb::event::Entries {
                                                entries: vec![row()],
                                            })),
                                            ..Default::default()
                                        }],
                                        ..Default::default()
                                    },
                                    _charge: Charge {
                                        _permit: permit,
                                        bytes: 2048,
                                        stats,
                                    },
                                    _batch_charges: Vec::new(),
                                    delivery: None,
                                },
                                false,
                            )
                            .await;
                    }
                    false
                }
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::Relaxed) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(collector.cursor(7), (0, 10));
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), collector.readable(7, 0))
                .await
                .is_err()
        );
        collector.release_for_test(8);
        drop(sql);
        let mut points = Vec::new();
        let mut commits = Vec::new();
        for _ in 0..3 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut checkpoint = points.last().copied().unwrap_or(10);
            match frame.message.events.remove(0).event.unwrap() {
                Event::ResolvedTs(ts) => {
                    points.push(ts);
                    checkpoint = ts;
                }
                Event::Entries(entries) => {
                    commits.extend(entries.entries.into_iter().map(|r| r.commit_ts))
                }
                _ => unreachable!(),
            }
            frame.delivery.take().unwrap().complete(checkpoint);
        }
        assert_eq!(points, [12, 20]);
        assert_eq!(commits, [20]);
        assert_eq!(fixture.requests.lock().unwrap()[1].checkpoint, 12);
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        drop((receiver, legacy));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn managed_drop_waits_for_the_sql_handler_and_replays_after_its_ordered_prefix() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::ResolvedTs(12)),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(100)),
                ]
                .concat(),
                "worker",
            ),
            (
                [committed_frame(20), encoded(Event::ResolvedTs(20))].concat(),
                "worker",
            ),
        ])
        .await;
        let (collector, mut receiver) =
            super::super::collector::Controller::new(&[7, 8], 10, 1 << 20);
        let sql = collector.sink_delivery(&[7], 11);
        let mut flow = drop_flow();
        flow.collector = Some(collector.clone());
        // A managed path must not wait behind this unrelated raw semaphore.
        let raw = flow
            .limit
            .clone()
            .acquire_many_owned(flow.bytes)
            .await
            .unwrap();
        let stats = flow.stats.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invoked = calls.clone();
        let (sender, legacy) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                let call = invoked.fetch_add(1, Ordering::Relaxed);
                std::future::ready(call == 2)
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while calls.load(Ordering::Relaxed) < 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(collector.cursor(7), (0, 10));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), receiver.recv())
                .await
                .is_err()
        );
        drop(sql);
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        for _ in 0..4 {
            let mut frame = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut checkpoint = resolved.last().copied().unwrap_or(10);
            match frame.message.events.remove(0).event.unwrap() {
                Event::Entries(entries) => {
                    commits.extend(entries.entries.into_iter().map(|r| r.commit_ts))
                }
                Event::ResolvedTs(ts) => {
                    resolved.push(ts);
                    checkpoint = ts;
                }
                _ => unreachable!(),
            }
            frame.delivery.take().unwrap().complete(checkpoint);
        }
        assert_eq!(commits, [12, 20]);
        assert_eq!(resolved, [12, 20]);
        assert_eq!(collector.cursor(7), (1, 20));
        assert_eq!(fixture.requests.lock().unwrap()[1].checkpoint, 12);
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        drop((receiver, legacy, raw));
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn dropped_batch_discards_its_old_tail_and_replays_partial_rows_from_admitted_resolved() {
        let (address, fixture, server) = drop_fixture(vec![
            (
                [
                    committed_frame(12),
                    encoded(Event::ResolvedTs(12)),
                    committed_frame(15),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(100)),
                ]
                .concat(),
                "worker",
            ),
            (
                [
                    committed_frame(15),
                    committed_frame(20),
                    encoded(Event::ResolvedTs(20)),
                ]
                .concat(),
                "worker",
            ),
        ])
        .await;
        let mut subscription = request();
        let table = Table::from_value(&subscription.tables[0], "", "").unwrap();
        let (start, end) = table.spans().remove(0);
        subscription.span = Some(Span {
            table_id: table.physical[0],
            start,
            end,
        });
        let expected = serde_json::to_value(&subscription).unwrap();
        let flow = drop_flow();
        let stats = flow.stats.clone();
        let root = std::env::temp_dir().join(format!("remote-drop-{}", uuid::Uuid::new_v4()));
        let mut pipeline = Pipeline::new(
            [7],
            10,
            "drop-test",
            &root,
            Default::default(),
            stats.clone(),
        )
        .await
        .unwrap();
        pipeline
            .push(
                7,
                cdcpb::event::Row {
                    r#type: cdcpb::event::LogType::Initialized as i32,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let (sender, mut receiver) = mpsc::channel(8);
        let mut calls = 0;
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            subscription,
            7,
            sender,
            flow,
            Default::default(),
            move || {
                calls += 1;
                std::future::ready(calls == 4)
            },
        ));
        let mut commits = Vec::new();
        let mut resolved = Vec::new();
        while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
        {
            for event in frame.unwrap().message.events {
                assert_eq!(event.region_id, 7);
                match event.event.unwrap() {
                    Event::Entries(entries) => {
                        for row in entries.entries {
                            commits.push(row.commit_ts);
                            pipeline.push(7, row).await.unwrap();
                        }
                    }
                    Event::ResolvedTs(ts) => {
                        resolved.push(ts);
                        pipeline.resolve(&[7], ts);
                    }
                    _ => panic!("unexpected event"),
                }
            }
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        assert_eq!(commits, [12, 15, 15, 20]);
        assert_eq!(resolved, [12, 20]);
        assert_eq!(pipeline.frontier(), 20);
        assert_eq!(pipeline.checkpoint, 10);
        for ts in [12, 15, 20] {
            assert_eq!(pipeline.store.batch(ts, &[], None).await.unwrap().len(), 1);
        }
        {
            let requests = fixture.requests.lock().unwrap();
            assert_eq!(requests.len(), 2);
            assert_eq!(serde_json::to_value(&requests[0]).unwrap(), expected);
            let mut replacement = serde_json::to_value(&requests[1]).unwrap();
            assert_eq!(replacement["checkpoint"], 12);
            replacement["checkpoint"] = json!(10);
            assert_eq!(replacement, expected);
        }
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        drop(pipeline);
        let _ = std::fs::remove_dir_all(root);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn drop_callback_leaves_resolved_signals_on_the_same_stream() {
        let (address, fixture, server) = drop_fixture(vec![(
            [
                encoded(Event::ResolvedTs(12)),
                encoded(Event::ResolvedTs(20)),
            ]
            .concat(),
            "worker",
        )])
        .await;
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            drop_flow(),
            Default::default(),
            || std::future::ready(true),
        ));
        let mut frames = 0;
        while receiver.recv().await.is_some() {
            frames += 1;
        }
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("stream closed"));
        assert_eq!(frames, 2);
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn drop_does_not_hide_invalid_rows_or_replace_their_stream() {
        let mut invalid = row();
        invalid.key = b"outside table".to_vec();
        let (address, fixture, server) = drop_fixture(vec![(
            encoded(Event::Entries(cdcpb::event::Entries {
                entries: vec![invalid],
            })),
            "worker",
        )])
        .await;
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            drop_flow(),
            Default::default(),
            || std::future::ready(true),
        ));
        assert!(receiver.recv().await.is_none());
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("invalid committed row"));
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn receiver_cancellation_interrupts_the_drop_reset_wait() {
        let (address, fixture, server) = drop_fixture(vec![(committed_frame(20), "worker")]).await;
        let (sender, receiver) = mpsc::channel(8);
        let dropped = Arc::new(tokio::sync::Notify::new());
        let entered = dropped.clone();
        let flow = drop_flow();
        let stats = flow.stats.clone();
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            flow,
            Default::default(),
            move || {
                entered.notify_one();
                std::future::ready(true)
            },
        ));
        tokio::time::timeout(Duration::from_secs(2), dropped.notified())
            .await
            .unwrap();
        drop(receiver);
        tokio::time::timeout(Duration::from_millis(500), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(fixture.requests.lock().unwrap().len(), 1);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        server.abort();
        let _ = server.await;
    }
    #[tokio::test]
    async fn replacement_stream_rechecks_capture_identity_before_accepting_replayed_rows() {
        let (address, fixture, server) = drop_fixture(vec![
            (committed_frame(20), "worker"),
            (committed_frame(20), "other-worker"),
        ])
        .await;
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote_with_drop(
            address,
            request(),
            7,
            sender,
            drop_flow(),
            Default::default(),
            || std::future::ready(true),
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(3), receiver.recv())
                .await
                .unwrap()
                .is_none()
        );
        assert!(task
            .await
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("capture identity changed"));
        assert_eq!(fixture.requests.lock().unwrap().len(), 2);
        server.abort();
        let _ = server.await;
    }

    async fn receive(
        chunks: Vec<Vec<u8>>,
    ) -> (anyhow::Error, Vec<Received>, Arc<crate::sorter::Stats>) {
        receive_for(request(), chunks).await
    }
    async fn receive_for(
        request: Subscribe,
        chunks: Vec<Vec<u8>>,
    ) -> (anyhow::Error, Vec<Received>, Arc<crate::sorter::Stats>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let chunks = Arc::new(Mutex::new(Some(chunks)));
        let app = Router::new().route(
            PATH,
            post(move || {
                let chunks = chunks.lock().unwrap().take().unwrap();
                async move {
                    let (send, receive) = mpsc::channel(1);
                    tokio::spawn(async move {
                        for bytes in chunks {
                            if send
                                .send(Ok::<_, std::io::Error>(Bytes::from(bytes)))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            tokio::task::yield_now().await;
                        }
                    });
                    (
                        [
                            ("x-ticdc-rs-capture-id", "worker"),
                            ("x-ticdc-rs-event-protocol", "1"),
                        ],
                        Body::from_stream(ReceiverStream::new(receive)),
                    )
                }
            }),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let stats = Arc::new(crate::sorter::Stats::default());
        let flow = Flow {
            readers: None,
            scheduling: Default::default(),
            collector: None,
            raw_pause: Arc::default(),
            limit: Arc::new(Semaphore::new(1 << 20)),
            bytes: 1 << 20,
            stats: stats.clone(),
        };
        let (sender, mut receiver) = mpsc::channel(8);
        let task = tokio::spawn(receive_remote(
            address,
            request,
            7,
            sender,
            flow,
            Default::default(),
        ));
        let mut frames = Vec::new();
        while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
        {
            frames.push(frame.unwrap());
        }
        let error = task.await.unwrap().unwrap_err();
        server.abort();
        (error, frames, stats)
    }
    #[tokio::test]
    async fn remote_storage_failure_retains_its_fatal_classification() {
        for fatal in [false, true] {
            let envelope = Envelope {
                events: None,
                error: "event sorter failed: disk quota exceeded".into(),
                fatal,
                sequence: None,
                handshake: false,
            };
            let (error, frames, _) = receive(vec![encode(envelope).unwrap().to_vec()]).await;
            assert!(frames.is_empty());
            assert_eq!(error.is::<Fatal>(), fatal);
            assert_eq!(error.is::<RemoteFailure>(), !fatal);
            // A peer's text alone must never trigger a topology rebuild.
            assert!(!error.is::<Reconfigure>());
            assert!(error.to_string().contains("disk quota exceeded"));
        }
    }
    #[tokio::test]
    async fn fragmented_wire_preserves_committed_preimages_and_orders_watermarks() {
        let mut wire = encoded(Event::Entries(cdcpb::event::Entries {
            entries: vec![row()],
        }));
        wire.extend(encoded(Event::ResolvedTs(20)));
        let chunks = wire.chunks(3).map(<[u8]>::to_vec).collect();
        let (error, frames, stats) = receive(chunks).await;
        assert!(error.to_string().contains("stream closed"));
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].message.events[0].region_id, 7);
        assert_eq!(frames[0].message.events[0].request_id, 1);
        let Some(Event::Entries(entries)) = &frames[0].message.events[0].event else {
            panic!("missing rows")
        };
        assert_eq!(entries.entries[0], row());
        assert_eq!(
            frames[1].message.events[0].event,
            Some(Event::ResolvedTs(20))
        );
        assert!(stats.queued_bytes.load(Ordering::Relaxed) > 0);
        drop(frames);
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
    }
    #[tokio::test]
    async fn bounded_remote_stream_rejects_rows_from_a_sibling_span() {
        let mut request = request();
        let table = Table::from_value(&request.tables[0], "", "").unwrap();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&row().key);
        request.span = Some(Span {
            table_id: table.physical[0],
            start,
            end: middle.clone(),
        });
        let (_, frames, stats) = receive_for(
            request.clone(),
            vec![
                encoded(Event::Entries(cdcpb::event::Entries {
                    entries: vec![row()],
                })),
                encoded(Event::ResolvedTs(20)),
            ],
        )
        .await;
        assert!(frames.is_empty());
        assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        request.span = Some(Span {
            table_id: table.physical[0],
            start: middle,
            end,
        });
        let (_, frames, _) = receive_for(
            request,
            vec![
                encoded(Event::Entries(cdcpb::event::Entries {
                    entries: vec![row()],
                })),
                encoded(Event::ResolvedTs(20)),
            ],
        )
        .await;
        assert_eq!(frames.len(), 2);
    }
    #[tokio::test]
    async fn truncated_resolved_frame_cannot_publish_a_watermark_for_its_preceding_rows() {
        let rows = encoded(Event::Entries(cdcpb::event::Entries {
            entries: vec![row()],
        }));
        let mut resolved = encoded(Event::ResolvedTs(20));
        resolved.pop();
        let (error, frames, _) = receive(vec![rows, resolved]).await;
        assert!(error.to_string().contains("stream closed"));
        assert_eq!(frames.len(), 1);
        assert!(matches!(
            frames[0].message.events[0].event,
            Some(Event::Entries(_))
        ));
    }
    #[tokio::test]
    async fn zero_length_event_frame_rejects_the_following_watermark() {
        let mut wire = 0u32.to_be_bytes().to_vec();
        wire.extend(encoded(Event::ResolvedTs(20)));
        let (error, frames, _) = receive(vec![wire]).await;
        assert!(error
            .to_string()
            .contains("invalid event-service frame length 0"));
        assert!(frames.is_empty());
    }
    #[tokio::test]
    async fn invalid_ranges_2pc_records_and_regressing_watermarks_are_rejected() {
        for bad in [
            {
                let mut r = row();
                r.key = b"outside-assigned-table".to_vec();
                encoded(Event::Entries(cdcpb::event::Entries { entries: vec![r] }))
            },
            {
                let mut r = row();
                r.r#type = cdcpb::event::LogType::Prewrite as i32;
                encoded(Event::Entries(cdcpb::event::Entries { entries: vec![r] }))
            },
            encoded(Event::ResolvedTs(9)),
            (MAX_FRAME as u32 + 1).to_be_bytes().to_vec(),
        ] {
            let (_, frames, _) = receive(vec![bad]).await;
            assert!(frames.is_empty());
        }
        let (error, frames, _) = receive(vec![
            encoded(Event::ResolvedTs(20)),
            encoded(Event::ResolvedTs(19)),
        ])
        .await;
        assert_eq!(frames.len(), 1);
        assert!(error.to_string().contains("regressed"));
        let (error, frames, _) = receive(vec![
            encoded(Event::ResolvedTs(20)),
            encoded(Event::Entries(cdcpb::event::Entries {
                entries: vec![row()],
            })),
        ])
        .await;
        assert_eq!(frames.len(), 1);
        assert!(error.to_string().contains("invalid committed row"));
    }

    mod scoped_test {
        use super::*;
        fn identity(name: &str, id: u32) -> super::super::super::keyspace::Identity {
            super::super::super::keyspace::Identity {
                name: name.into(),
                id,
            }
        }

        #[tokio::test]
        async fn keyspace_identity_keeps_same_feed_and_table_producers_independent() {
            let groups: Groups = Arc::default();
            let mut a = request();
            a.keyspace = Some(identity("a", 1));
            let mut b = a.clone();
            b.keyspace = Some(identity("b", 2));
            let (first, mut first_retired) = GroupOwner::replace(&groups, &a, "first", &[14]);
            let (other, mut other_retired) = GroupOwner::replace(&groups, &b, "other", &[14]);
            assert!(
                matches!(
                    first_retired.as_mut().unwrap().try_recv(),
                    Err(oneshot::error::TryRecvError::Empty)
                ),
                "another keyspace retired the producer"
            );
            let (retry, mut retry_retired) = GroupOwner::replace(&groups, &a, "retry", &[14]);
            tokio::time::timeout(Duration::from_secs(1), first_retired.unwrap())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(
                other_retired.as_mut().unwrap().try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            assert!(matches!(
                retry_retired.as_mut().unwrap().try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ));
            drop(first);
            assert_eq!(groups.lock().unwrap().len(), 2);
            drop((other, retry));
            assert!(groups.lock().unwrap().is_empty());
        }

        #[tokio::test]
        async fn keyspace_identity_rejects_a_legacy_response_before_rows_or_watermarks() {
            let mut scoped = request();
            scoped.keyspace = Some(identity("a", 1));
            let (error, frames, stats) = receive_for(scoped, vec![committed_frame(20)]).await;
            assert!(error.to_string().contains("keyspace identity"), "{error:#}");
            assert!(frames.is_empty());
            assert_eq!(stats.queued_bytes.load(Ordering::Relaxed), 0);
        }

        #[test]
        fn keyspace_identity_wire_omits_classic_and_preserves_zero_as_api_v2() {
            let legacy = serde_json::to_value(request()).unwrap();
            assert!(legacy.get("keyspace").is_none());
            assert!(serde_json::from_value::<Subscribe>(legacy.clone())
                .unwrap()
                .keyspace
                .is_none());
            let mut scoped = legacy;
            scoped["keyspace"] = json!({"name":"zero","id":0});
            let request: Subscribe = serde_json::from_value(scoped.clone()).unwrap();
            assert_eq!(request.keyspace, Some(identity("zero", 0)));
            assert_eq!(serde_json::to_value(request).unwrap(), scoped);
        }

        #[tokio::test]
        async fn keyspace_identity_header_is_required_and_must_match_on_every_connection() {
            for (scope, header, valid) in [
                (Some(1), Some("1"), true),
                (Some(0), Some("0"), true),
                (Some(1), Some("2"), false),
                (None, Some("1"), false),
                (Some(1), Some("01"), false),
            ] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let app = Router::new().route(
                    PATH,
                    post(move || async move {
                        let mut response = (
                            [
                                ("x-ticdc-rs-capture-id", "worker"),
                                ("x-ticdc-rs-event-protocol", "1"),
                            ],
                            Body::from(committed_frame(20)),
                        )
                            .into_response();
                        if let Some(header) = header {
                            response.headers_mut().insert(
                                "x-ticdc-rs-keyspace-id",
                                axum::http::HeaderValue::from_static(header),
                            );
                        }
                        response
                    }),
                );
                let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let mut subscription = request();
                subscription.keyspace = scope.map(|id| identity("test", id));
                let (sender, mut receiver) = mpsc::channel(8);
                let result = receive_remote(
                    address.to_string(),
                    subscription,
                    7,
                    sender,
                    drop_flow(),
                    Default::default(),
                )
                .await;
                let mut frames = Vec::new();
                while let Some(frame) = receiver.recv().await {
                    frames.push(frame.unwrap());
                }
                assert!(result.is_err());
                assert_eq!(frames.len(), usize::from(valid));
                if !valid {
                    assert!(result
                        .unwrap_err()
                        .to_string()
                        .contains("keyspace identity"));
                }
                server.abort();
                let _ = server.await;
            }
        }

        #[tokio::test]
        #[ignore = "requires a genuine owned NextGen PD/CSE/TiDB stack with PD etcd"]
        async fn native_scoped_managed_collector_and_retained_prefix() {
            use sqlx::{Connection, Executor};
            let result=tokio::time::timeout(Duration::from_secs(90),async {
        let endpoint=std::env::var("TICDC_TEST_NEXTGEN_PD").unwrap();
        let sql_uri=std::env::var("TICDC_TEST_NEXTGEN_SQL").unwrap();
        let mut sql=sqlx::MySqlConnection::connect(&sql_uri).await.unwrap();
        sql.execute("CREATE DATABASE x204_remote_probe").await.unwrap();
        sql.execute("CREATE TABLE x204_remote_probe.t (id INT PRIMARY KEY,v INT)").await.unwrap();
        let table=Table::load(&reqwest::Client::new(),"http://127.0.0.1:10080/schema/x204_remote_probe/t","x204_remote_probe","t").await.unwrap();
        let pd=Pd::connect(&endpoint).await.unwrap();
        let mut scoped=Pd::connect_keyspace(&endpoint,Default::default(),Some("keyspace1")).await.unwrap();
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let address=listener.local_addr().unwrap();
        let token=uuid::Uuid::new_v4().to_string();let cluster=format!("scoped-remote-{token}");
        let (failed,failure)=watch::channel(false);let (stop,stopped)=watch::channel(false);
        let mut presence=crate::presence::Presence::register(&endpoint,&cluster,&address.to_string(),failed).await.unwrap();
        assert!(presence.try_lead().await.unwrap());let authority=presence.authority().unwrap();
        let root=std::env::temp_dir().join(format!("native-scoped-remote-{token}"));
        let mut base=crate::worker::Config::from_env().unwrap();base.pd=endpoint.clone();base.upstream=sql_uri.clone();base.sorter=crate::sorter::Spec{memory_quota_bytes:8<<20,disk_quota_bytes:64<<20};
        let service=Service::new(base,presence.registration(),pd.clone(),root.join("service"),stopped,failure).unwrap();let inspect=service.clone();
        let server=tokio::spawn(async move{axum::serve(listener,service.router()).await.unwrap()});
        let (_cancel,mut control)=crate::worker::Control::new(sql_uri);
        control.downstream="mysql://root@127.0.0.1:4000".into();control.authority=Some(authority.clone());control.sorter_dir=root.join("client");control.sorter=crate::sorter::Spec{memory_quota_bytes:8<<20,disk_quota_bytes:64<<20};
        let now=scoped.tso().await.unwrap();let checkpoint=(now.0 as u64)<<18|now.1 as u64;
        let feed=format!("{}:managed:{token}:scoped",pd.cluster_id);
        let mut puller=Puller::connect(&mut scoped,&[&table],checkpoint,true,&feed,&mut control).await.unwrap();
        assert!(puller.collector.is_some()&&!puller.source_ranges.is_empty());
        sql.execute("INSERT INTO x204_remote_probe.t VALUES(1,10)").await.unwrap();
        let now=scoped.tso().await.unwrap();let first=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<first {puller.next(&mut control).await.unwrap();}
        assert_eq!(native_rows(&mut puller,first).await.len(),1);
        let scopes=inspect.sessions.lock().unwrap().values().map(|v|v["keyspace"].clone()).collect::<Vec<_>>();
        assert_eq!(scopes,vec![serde_json::to_value(scoped.keyspace_identity().unwrap()).unwrap()]);assert!(inspect.pd.keyspace_meta().is_none());
        // A forged name/ID pair is rejected before replacing the live producer.
        let mut forged=request();forged.source=pd.cluster_id;forged.capture=authority.capture_id.clone();forged.coordinator=authority.capture_id.clone();forged.epoch=authority.coordinator_epoch;forged.feed=feed.clone();forged.checkpoint=checkpoint;forged.tables=vec![serde_json::from_str(&table.fingerprint).unwrap()];forged.keyspace=Some(identity("keyspace1",2));
        let response=reqwest::Client::new().post(format!("http://{address}{PATH}")).json(&forged).send().await.unwrap();assert_eq!(response.status(),503);assert!(response.text().await.unwrap().contains("keyspace identity"));
        assert_eq!(inspect.sessions.lock().unwrap().len(),1);
        let resume=Resume::retain(puller,&[&table],&control).expect("complete managed prefix must be retained");let retained=resume.frontier();assert!(retained>=first);
        let mut puller=Puller::connect_cached(&mut scoped,&[&table],checkpoint,true,&feed,&mut control,Some(resume)).await.unwrap();
        assert_eq!(puller.cached_through,retained);assert_eq!(puller.pipeline.checkpoint,checkpoint);
        sql.execute("UPDATE x204_remote_probe.t SET v=11 WHERE id=1").await.unwrap();sql.execute("DELETE FROM x204_remote_probe.t WHERE id=1").await.unwrap();
        let now=scoped.tso().await.unwrap();let final_tso=(now.0 as u64)<<18|now.1 as u64;
        while puller.pipeline.frontier()<final_tso {puller.next(&mut control).await.unwrap();}
        let rows=native_rows(&mut puller,final_tso).await;assert_eq!(rows.len(),3);assert_eq!(rows.iter().map(|r|r.op_type).collect::<Vec<_>>(),vec![1,1,2]);
        assert_eq!(table.stored_values(&rows[0].key,&rows[0].value).unwrap(),vec!["1","10"]);assert_eq!(table.stored_values(&rows[1].key,&rows[1].value).unwrap(),vec!["1","11"]);assert_eq!(table.stored_values(&rows[1].key,&rows[1].old_value).unwrap(),vec!["1","10"]);assert_eq!(table.stored_values(&rows[2].key,&rows[2].old_value).unwrap(),vec!["1","11"]);
        assert!(rows.iter().all(|row|table.matches_key(&row.key)&&row.commit_ts>checkpoint));
        println!("NEXTGEN_MANAGED_REMOTE keyspace_id={:?} checkpoint={} retained={} final={} rows={} old_values_verified=true forged_scope_rejected=true",scoped.codec().id(),checkpoint,retained,final_tso,rows.len());
        drop(puller);stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(5),async{while !inspect.sessions.lock().unwrap().is_empty(){tokio::time::sleep(Duration::from_millis(20)).await;}}).await.unwrap();
        presence.close().await;server.abort();let _=server.await;drop(inspect);std::fs::remove_dir_all(root).unwrap();
    }).await;
            result.unwrap();
        }

        async fn native_rows(puller: &mut Puller, upper: u64) -> Vec<cdcpb::event::Row> {
            let mut rows = Vec::new();
            let mut stamp = puller.pipeline.store.first(upper).await.unwrap();
            while let Some(ts) = stamp {
                rows.extend(puller.pipeline.store.batch(ts, &[], None).await.unwrap());
                stamp = puller.pipeline.store.next_stamp(ts, upper).await.unwrap();
            }
            rows
        }
    }
}
