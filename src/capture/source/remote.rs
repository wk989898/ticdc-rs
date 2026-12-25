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

#[cfg(test)]
#[path = "remote/collector_default_tests.rs"]
mod collector_default_tests;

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
                &request,
                region,
                generation,
                &sender,
                &flow,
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
async fn receive_response<F, Fut>(
    mut response: reqwest::Response,
    request: &Subscribe,
    region: u64,
    generation: u64,
    sender: &mpsc::Sender<Result<Received>>,
    flow: &Flow,
    drop_event: &mut F,
    initializing: &mut Option<tokio::sync::OwnedSemaphorePermit>,
    link: Option<&local::Link>,
) -> Result<Option<u64>>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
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
        let resolved_ts = match &event { Event::ResolvedTs(tso) => Some(*tso), _ => None };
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
include!("remote/remote_inline_tests.rs");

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
    }).await;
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
            Some((extent, lease, !created))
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
        control.recovery = request.recovery.clone();
        control.encryption = service.base.encryption.clone();
        control.payload_cache = service.base.payload_cache.clone();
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
            if let Some((extent, lease, reused)) = shared {
                return sharing::serve(
                    &service,
                    &request,
                    &extent,
                    &id,
                    lease,
                    reused,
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
            loop {
                let resolved = puller
                    .next(&mut control)
                    .await?
                    .context("event service cancelled")?;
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
#[path = "remote/tests.rs"]
mod tests;
