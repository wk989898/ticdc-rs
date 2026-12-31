//! Bounded delivery streams with fenced table, range and transaction dispatchers.
use crate::{
    catalog::Catalog,
    codec::Table,
    presence::Authority,
    worker::{Config, Control},
};
use anyhow::{ensure, Context, Result};
use axum::{
    body::{Body, Bytes},
    extract::State,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use prost::Message;
mod local;
mod slow;
use crate::compat::collections::{BTreeMap, BTreeSet};
pub(crate) use local::Readers;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Connection;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_stream::{wrappers::ReceiverStream, Stream, StreamExt};

mod cohort;
mod ddl_batch;
pub(crate) mod operators;
mod progress_batch;
mod receipt;
mod receive;
mod recovery;
pub(crate) mod removal;
mod routing;
pub(crate) mod schema;
pub(crate) mod topology;
mod transactions;
pub(crate) use progress_batch::{empty_spans, progress_catalog, MAX_PROGRESS_BATCH};
pub(crate) use routing::{finish_move, wait_routing};

const PATH: &str = "/api/rust/dispatchers/apply";
const DDL_BATCH_PATH: &str = "/api/rust/dispatchers/ddl-batch";
const MAX_DDL_BATCH: usize = 8;
const MAX_FRAME: usize = 1 << 28;
const MAX_HEADER: usize = 8 << 20;
pub(crate) fn slot(feed: &str) -> String {
    format!("{feed}/dispatcher")
}
pub(crate) fn registry(feed: &str) -> String {
    crate::sql_session::Role::Registry.key(&slot(feed))
}
pub(crate) fn barrier(feed: &str) -> String {
    format!("{feed}/dispatcher/barrier")
}
pub(crate) fn hint(feed: &str, table: i64) -> String {
    format!("{feed}/placement/{table}")
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub capture: String,
    pub address: String,
}

/// The feed-wide routing revision must change in the very same PD
/// transaction as a table hint. Wide ordered MQ windows can then bracket
/// their bounded hint reads with this single durable routing fence.
pub(crate) async fn publish_table_move(
    authority: &Authority,
    feed: &str,
    table: i64,
    target: &Target,
) -> Result<u64> {
    let barrier = barrier(feed);
    let current = authority.assignment(&barrier).await?;
    ensure!(
        current.as_ref().is_none_or(|(value, _)| value != b"true"),
        "a table move is still draining"
    );
    let bound = authority
        .bind_assignment(
            &barrier,
            current.as_ref().map_or(0, |(_, revision)| *revision),
        )
        .await?;
    let members = Authority::assign_many(
        &[
            (
                bound.clone(),
                hint(feed, table),
                serde_json::to_vec(target)?,
            ),
            (bound, barrier, b"true".to_vec()),
        ],
        &target.capture,
    )
    .await?;
    Ok(members[0].epoch)
}

fn placement_index(table: i64, captures: usize) -> usize {
    use sha2::Digest;
    // TiDB allocates regularly spaced IDs. Raw modulo can place every even
    // table on one of two captures; mix the full ID before selecting a target.
    let digest = sha2::Sha256::digest(table.to_be_bytes());
    let hash = u64::from_be_bytes(digest[..8].try_into().unwrap());
    (hash % captures as u64) as usize
}

pub(crate) async fn target(authority: &Authority, feed: &str, table: i64) -> Result<(Target, u64)> {
    let captures = authority.captures().await?;
    target_in(authority, feed, table, &captures).await
}

/// Fresh unsplit work must use the same drain admission view as assignment.
pub(crate) async fn schedulable_target(
    authority: &Authority,
    source: u64,
    feed: &str,
    table: i64,
) -> Result<(Target, u64)> {
    let captures = authority.schedulable_captures(source).await?;
    target_in(authority, feed, table, &captures).await
}

/// Select fresh work from the caller's membership view. Keep the persisted
/// hint revision even if its capture is excluded, so a later move still fences
/// this selection. Existing actor/DDL lookups can retain the raw member view.
pub(crate) async fn target_in(
    authority: &Authority,
    feed: &str,
    table: i64,
    captures: &[(String, String)],
) -> Result<(Target, u64)> {
    ensure!(table > 0 && !captures.is_empty(), "invalid table placement");
    let preferred = authority.assignment(&hint(feed, table)).await?;
    select_target(captures, table, preferred.as_ref())
}

fn select_target(
    captures: &[(String, String)],
    table: i64,
    preferred: Option<&(Vec<u8>, u64)>,
) -> Result<(Target, u64)> {
    ensure!(table > 0 && !captures.is_empty(), "invalid table placement");
    if let Some((bytes, revision)) = preferred {
        let preferred: Target = serde_json::from_slice(bytes)?;
        if let Some((_, address)) = captures.iter().find(|(id, _)| *id == preferred.capture) {
            return Ok((
                Target {
                    address: address.clone(),
                    ..preferred
                },
                *revision,
            ));
        }
        // Keep the hint revision in the child assignment compare even when its
        // target has left. A later explicit move must beat this fallback.
        let (capture, address) = &captures[placement_index(table, captures.len())];
        return Ok((
            Target {
                capture: capture.clone(),
                address: address.clone(),
            },
            *revision,
        ));
    }
    let (capture, address) = &captures[placement_index(table, captures.len())];
    Ok((
        Target {
            capture: capture.clone(),
            address: address.clone(),
        },
        0,
    ))
}

pub(crate) async fn targets(
    authority: &Authority,
    feed: &str,
    tables: &[i64],
    captures: &[(String, String)],
) -> Result<BTreeMap<i64, (Target, u64)>> {
    let mut result = BTreeMap::new();
    for chunk in tables.chunks(128) {
        let keys = chunk
            .iter()
            .map(|table| hint(feed, *table))
            .collect::<Vec<_>>();
        let records = authority.assignments(&keys).await?;
        for (table, record) in chunk.iter().zip(records) {
            ensure!(
                result
                    .insert(*table, select_target(captures, *table, record.as_ref())?)
                    .is_none(),
                "duplicate table placement"
            );
        }
    }
    Ok(result)
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Operation {
    #[default]
    Rows,
    // Distinct wire type: a legacy Rows receiver would merge the commits.
    Transactions {
        writer: u32,
    },
    PulsarWindow {
        tables: Vec<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        placements: Vec<u64>,
    },
    KafkaWindow {
        tables: Vec<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        placements: Vec<u64>,
    },
    StorageWindow {
        tables: Vec<i64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        placements: Vec<u64>,
    },
    Span {
        route: crate::span_sink::Route,
        #[serde(default)]
        memory: u64,
        #[serde(default)]
        block: Option<bool>,
    },
    Parallel {
        writer: u32,
        commits: Vec<u64>,
        target: String,
        cache: u32,
        memory: u64,
    },
    Ddl {
        job: Value,
        witness: Option<crate::catalog::Witness>,
        replay: bool,
    },
}
impl Operation {
    fn ordered(&self) -> bool {
        matches!(self, Self::Transactions { .. })
    }

    fn permits_span_sink(&self, sink: Option<&crate::mq::Spec>, downstream: &str) -> bool {
        let Self::Span { block, .. } = self else {
            return false;
        };
        match sink {
            None => crate::sql_sink::is_sql(downstream),
            Some(crate::mq::Spec::Blackhole(_)) => false,
            Some(_) => block.is_some(),
        }
    }
    fn mq_rows(&self) -> bool {
        matches!(
            self,
            Self::Rows
                | Self::PulsarWindow { .. }
                | Self::KafkaWindow { .. }
                | Self::StorageWindow { .. }
        )
    }
    fn window_tables(&self) -> Option<&Vec<i64>> {
        match self {
            Self::PulsarWindow { tables, .. }
            | Self::KafkaWindow { tables, .. }
            | Self::StorageWindow { tables, .. } => Some(tables),
            _ => None,
        }
    }
    fn window_sink(&self, sink: Option<&crate::mq::Spec>) -> bool {
        matches!(
            (self, sink),
            (Self::PulsarWindow { .. }, Some(crate::mq::Spec::Pulsar(_)))
                | (Self::KafkaWindow { .. }, Some(crate::mq::Spec::Kafka(_)))
                | (
                    Self::StorageWindow { .. },
                    Some(crate::mq::Spec::Storage(_))
                )
        )
    }
    fn replication_starts(&self, starts: &BTreeMap<i64, u64>) -> BTreeMap<i64, u64> {
        if let Self::Span {
            route, block: None, ..
        } = self
        {
            // Row writers look up the logical table, including partitioned
            // ranges. DDL participants still require the full shared context.
            starts
                .get_key_value(&route.table)
                .map(|(&table, &ts)| (table, ts))
                .into_iter()
                .collect()
        } else {
            starts.clone()
        }
    }

    fn window_bindings(
        &self,
        feed: &str,
        primary: i64,
        revision: u64,
    ) -> Result<Vec<(String, u64)>> {
        let tables = self
            .window_tables()
            .context("operation has no catalog window")?;
        let index = tables
            .binary_search(&primary)
            .map_err(|_| anyhow::anyhow!("window primary absent"))?;
        let placements = match self {
            Self::StorageWindow { placements, .. }
            | Self::KafkaWindow { placements, .. }
            | Self::PulsarWindow { placements, .. }
                if !placements.is_empty() =>
            {
                ensure!(
                    placements.len() == tables.len(),
                    "incomplete MQ placement manifest"
                );
                placements.clone()
            }
            _ => vec![0; tables.len()],
        };
        ensure!(
            placements[index] == revision && placements.iter().all(|r| *r <= i64::MAX as u64),
            "window placement revision changed"
        );
        Ok(table_hints(feed, tables)
            .into_iter()
            .zip(placements)
            .collect())
    }
}

// Every ordered data connection has its own numeric, recoverable SQL role.
pub(crate) fn transaction_role(feed: &str, writer: u32, lane: u32) -> String {
    let writer = writer + lane * transactions::MAX_WRITERS;
    lane_key(feed, &Operation::Transactions { writer })
}

fn lane_key(feed: &str, operation: &Operation) -> String {
    match operation {
        Operation::Span { route, .. } => format!("{}/span/{}", slot(feed), route.id()),
        // Both kinds of worker use the existing per-writer recovery fence.
        Operation::Parallel { writer, .. } | Operation::Transactions { writer } => {
            format!("{}/parallel/{writer}", slot(feed))
        }
        _ => slot(feed),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Work {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keyspace: Option<crate::source::KeyspaceIdentity>,
    #[serde(default)]
    span_sinks: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    post_flush_progress: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_progress: Option<crate::server::SqlProgress>,
    #[serde(default)]
    region_split: Option<crate::source::regions::Split>,
    #[serde(default)]
    recovery: crate::ddl_ts::Startup,
    feed: String,
    parent: u64,
    #[serde(default)]
    parent_dispatcher: Option<u64>,
    coordinator: String,
    coordinator_epoch: u64,
    target: Target,
    source: u64,
    downstream: String,
    upstream: String,
    #[serde(default)]
    mq: Option<crate::mq::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kafka_identity: Option<crate::kafka::client_id::Identity>,
    #[serde(default)]
    operation: Operation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    routing: Option<(i64, u64, u64)>,
    sorter: crate::sorter::Spec,
    #[serde(default)]
    event_filter: crate::event_filter::Spec,
    #[serde(default)]
    output_raw_change_event: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    bdr_mode: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    collector_batch: Option<crate::source::collector_batch::Spec>,
    #[serde(default)]
    replicating_ts: u64,
    #[serde(default)]
    table_replicating_ts: BTreeMap<i64, u64>,
    integrity: crate::integrity::Spec,
    checkpoint_override: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    allow_missing_targets: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    allow_same_cluster: bool,
}
impl Work {
    fn verify_scope(&self) -> Result<()> {
        if let Some(batch) = self.collector_batch {
            batch.validate()?;
        }
        if let Some(scope) = &self.keyspace {
            scope.validate()?;
        }
        let root = self
            .feed
            .split('/')
            .next()
            .context("missing dispatcher feed")?;
        let identity = crate::ddl_ts::managed_changefeed(root, self.keyspace.as_ref())?;
        ensure!(
            self.keyspace.is_none() || identity.is_some(),
            "scoped dispatcher has no managed identity"
        );
        Ok(())
    }
    fn configure(&self, config: &mut Config) {
        config.keyspace = self.keyspace.clone();
        config.span_sinks = self.span_sinks;
        config.region_split = self.region_split.clone();
        config.gc_revision = Some(self.parent);
        config.downstream = self.downstream.clone();
        config.upstream = self.upstream.clone();
        config.sorter = self.sorter.clone();
        config.event_filter = self.event_filter.clone();
        config.output_raw_change_event = self.output_raw_change_event;
        config.bdr_mode = self.bdr_mode;
        config.collector_batch = self.collector_batch;
        config.redo_collector_batch_count = None;
        config.integrity = self.integrity.clone();
        config.checkpoint_override = self.checkpoint_override;
        config.allow_missing_targets = self.allow_missing_targets;
        config.mq = self.mq.clone();
        config.sql_progress = self.native_progress.clone();
        config.low_latency = self.native_progress.as_ref().is_some_and(|p| p.low_latency);
        config.kafka_identity = self.kafka_identity.clone();
    }
}
// A cohort's catalog is immutable. Share its parsed cache and schema values
// within that request while retaining the exact single-header wire object.
#[derive(Clone)]
pub(crate) struct SharedCatalog(Arc<Catalog>);
impl From<Catalog> for SharedCatalog {
    fn from(value: Catalog) -> Self {
        Self(Arc::new(value))
    }
}
impl std::ops::Deref for SharedCatalog {
    type Target = Catalog;
    fn deref(&self) -> &Catalog {
        &self.0
    }
}
impl Serialize for SharedCatalog {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.0.as_ref().serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for SharedCatalog {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Catalog::deserialize(deserializer).map(Into::into)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    feed: String,
    revision: u64,
    checkpoint: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<u64>,
    ts: u64,
    catalog: SharedCatalog,
    jobs: Value,
    // Per-request proof, separate from the reusable assignment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ordered_digest: Option<[u8; 32]>,
    #[serde(default)]
    operation: Operation,
}

impl Header {
    fn verify_ordered_rows(&self, store: &mut crate::sorter::Store, jobs: &[u8]) -> Result<usize> {
        let (digest, rows) = store.ordered_proof(self.checkpoint, self.ts, jobs)?;
        ensure!(
            self.ordered_digest == Some(digest),
            "ordered dispatcher row set differs from source"
        );
        Ok(rows)
    }
}

#[derive(Default)]
struct ReceiveOrder {
    commit: u64,
    last: Vec<u8>,
    scratch: Vec<u8>,
}

fn receive_order(row: &crate::cdcpb::event::Row, after: &mut ReceiveOrder) -> Result<()> {
    // Match the sender's sorter index, including start TSO and D/U/I order.
    // Mixed updates/inserts at one commit TSO need not have increasing keys.
    crate::sorter::order_key(row, &mut after.scratch);
    ensure!(
        (row.commit_ts, &after.scratch) > (after.commit, &after.last),
        "invalid dispatcher row order"
    );
    after.commit = row.commit_ts;
    std::mem::swap(&mut after.last, &mut after.scratch);
    Ok(())
}
fn encode(bytes: &[u8]) -> Result<Bytes> {
    ensure!(
        bytes.len() <= MAX_FRAME,
        "dispatcher frame exceeds transport limit"
    );
    let mut result = Vec::with_capacity(bytes.len() + 4);
    result.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    result.extend_from_slice(bytes);
    Ok(result.into())
}
/// The zero-length terminal frame and EOF are both required. No SQL work may
/// commit after a truncated request, even when it contains complete row frames.
pub(crate) struct Frames<S> {
    stream: S,
    chunk: Bytes,
    decoder: crate::messaging::FrameDecoder,
}
impl<S, E> Frames<S>
where
    S: Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: std::fmt::Display,
{
    pub(crate) fn new(stream: S) -> Self {
        Self {
            stream,
            chunk: Bytes::new(),
            decoder: Default::default(),
        }
    }
    pub(crate) async fn next(&mut self, limit: usize) -> Result<Bytes> {
        loop {
            if self.chunk.is_empty() {
                self.chunk = self
                    .stream
                    .next()
                    .await
                    .context("truncated dispatcher stream")?
                    .map_err(|e| anyhow::anyhow!("dispatcher body: {e}"))?;
            }
            if let Some(frame) = self
                .decoder
                .next(&mut self.chunk, 0..=limit)
                .map_err(|_| anyhow::anyhow!("dispatcher frame exceeds receive limit"))?
            {
                return Ok(frame);
            }
        }
    }
    pub(crate) async fn finish(&mut self) -> Result<()> {
        ensure!(self.chunk.is_empty(), "trailing dispatcher bytes");
        while let Some(chunk) = self.stream.next().await {
            ensure!(
                chunk
                    .map_err(|e| anyhow::anyhow!("dispatcher body: {e}"))?
                    .is_empty(),
                "trailing dispatcher frames"
            );
        }
        Ok(())
    }
}

const MQ_WINDOW_COMMITS: usize = 128;
const MQ_WINDOW_BYTES: usize = 1 << 20;
const INLINE_MQ_WINDOW_TABLES: usize = 64;
const MAX_MQ_WINDOW_TABLES: usize = 512;

/// Large catalogs are still one ordered feed-wide lane. Read every exact
/// present/absent hint in bounded PD cohorts; no row-table fallback is needed
/// merely because the catalog has >64 tables.
async fn window_placements(authority: &Authority, feed: &str, tables: &[i64]) -> Result<Vec<u64>> {
    let mut revisions = Vec::with_capacity(tables.len());
    for chunk in tables.chunks(128) {
        revisions.extend(
            authority
                .assignments(&table_hints(feed, chunk))
                .await?
                .into_iter()
                .map(|record| record.map_or(0, |(_, revision)| revision)),
        );
    }
    Ok(revisions)
}

/// The caller already owns the exact feed-wide barrier revision. Every
/// production hint mutation publishes that barrier atomically; checking it
/// after all cohorts makes their union a coherent snapshot and fences later
/// mutations without exceeding etcd's per-transaction compare limit.
/// Keep independent per-hint compares for the existing small catalog path.
async fn bind_window_revisions(bound: &Authority, hints: &[(String, u64)]) -> Result<Authority> {
    if hints.len() <= INLINE_MQ_WINDOW_TABLES {
        return bound.bind_assignment_revisions(hints).await;
    }
    ensure!(
        hints.len() <= MAX_MQ_WINDOW_TABLES,
        "MQ window catalog too wide"
    );
    for chunk in hints.chunks(128) {
        if !bound.assignments_unchanged(chunk).await? {
            return Err(crate::presence::AssignmentChanged.into());
        }
    }
    bound.check().await?;
    Ok(bound.clone())
}

fn mq_window_tables(config: &Config, tables: &[Table]) -> Option<Vec<i64>> {
    let parent = config.authority.as_ref()?;
    if parent.epoch == parent.coordinator_epoch
        || !matches!(
            config.mq.as_ref(),
            Some(
                crate::mq::Spec::Pulsar(_)
                    | crate::mq::Spec::Kafka(_)
                    | crate::mq::Spec::Storage(_)
            )
        )
    {
        return None;
    }
    catalog_window_ids(tables)
}

fn catalog_window_ids(tables: &[Table]) -> Option<Vec<i64>> {
    let mut ids = tables
        .iter()
        .filter(|t| t.present())
        .map(|t| t.id)
        .collect::<Vec<_>>();
    ids.sort_unstable();
    (!ids.is_empty()
        && ids.len() <= MAX_MQ_WINDOW_TABLES
        && ids.iter().all(|id| *id > 0)
        && ids.windows(2).all(|p| p[0] < p[1]))
    .then_some(ids)
}

fn table_hints(feed: &str, tables: &[i64]) -> Vec<String> {
    tables.iter().map(|id| hint(feed, *id)).collect()
}

/// A completed DDL, or a row outside both the known data and job table
/// ranges, is a hard barrier. An intermediate job update or job deletion
/// has no downstream event and must not force an extra broker transaction.
async fn mq_metadata_safe_end(
    tables: &[&Table],
    jobs: &Table,
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
) -> Result<u64> {
    let prefixes = tables
        .iter()
        .flat_map(|table| &table.physical)
        .map(|id| {
            let mut prefix = b"t".to_vec();
            prefix.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            prefix.extend_from_slice(b"_r");
            prefix
        })
        .collect::<Vec<_>>();
    if prefixes.is_empty() {
        return Ok(first);
    }
    let mut from = first;
    for _ in 0..MQ_WINDOW_COMMITS {
        let Some(stop) = store.first_outside(from, upper, &prefixes).await? else {
            return Ok(upper);
        };
        let mut after = Vec::new();
        loop {
            let rows = store.batch(stop, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            for row in rows {
                if prefixes.iter().any(|prefix| row.key.starts_with(prefix)) {
                    continue;
                }
                // Any parse error is also a barrier. The ordinary catalog
                // path must report it at that source timestamp, not skip it.
                if !row.key.starts_with(&jobs.prefix)
                    || !matches!(crate::ddl::read_job(&row, jobs), Ok(None))
                {
                    return Ok(if stop == first { first } else { stop - 1 });
                }
            }
        }
        if stop == upper {
            return Ok(upper);
        }
        from = stop + 1;
    }
    // Bound the number of metadata-only commits inspected in one call.
    Ok(from - 1)
}

/// Bound the input before checking metadata so later windows do not
/// repeatedly scan the entire remaining backlog for DDL barriers.
pub(crate) async fn mq_window_end(
    tables: &[&Table],
    jobs: Option<&Table>,
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
    limits: crate::sorter::WindowLimits,
) -> Result<u64> {
    let upper = store
        .window_end(first, upper, None, limits)?
        .unwrap_or(upper);
    match jobs {
        Some(jobs) => mq_metadata_safe_end(tables, jobs, first, upper, store).await,
        None => crate::sql_compaction::batch_end(tables, first, upper, store).await,
    }
}

pub(crate) const MQ_LIMITS: crate::sorter::WindowLimits = crate::sorter::WindowLimits {
    rows: 0,
    bytes: MQ_WINDOW_BYTES as u64,
    interval_ms: 0,
    commits: MQ_WINDOW_COMMITS as u64,
    row_overhead: 16,
};

/// Managed ordered MQ windows pin every table placement revision, including
/// absent hints. A source topology change retires the whole ordered window.
pub(crate) async fn batch_end(
    config: &Config,
    _feed: &str,
    catalog: &Catalog,
    jobs: Option<&Table>,
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
) -> Result<u64> {
    if config.ordered_transactions {
        return store.ordered_end(first, upper, jobs.map(|table| table.prefix.as_slice()));
    }
    let mut tables = catalog.tables()?;
    // Serial SQL (including worker-count=1) must stop before any ordered
    // table. Both local and remote windows already stop on foreign prefixes.
    if let Some(rules) = &config.txn_order_tables {
        tables.retain(|t| !rules.matches(&t.db, &t.name));
    }
    if mq_window_tables(config, &tables).is_some() {
        let mut limits = MQ_LIMITS;
        if matches!(config.mq, Some(crate::mq::Spec::Kafka(_))) {
            // Amortize Kafka assignment and topic setup over more small commits.
            // The streaming buffer and broker request limits remain independent.
            limits.bytes = (config.sorter.memory_quota_bytes / 16).clamp(limits.bytes, 8 << 20);
            limits.commits = 1024;
        }
        return mq_window_end(
            &tables.iter().collect::<Vec<_>>(),
            jobs,
            first,
            upper,
            store,
            limits,
        )
        .await;
    }
    if config
        .authority
        .as_ref()
        .is_none_or(|a| a.epoch == a.coordinator_epoch)
        && config.mq.is_none()
    {
        return crate::sql_compaction::batch_end(
            &tables.iter().collect::<Vec<_>>(),
            first,
            upper,
            store,
        )
        .await;
    }
    table_batch_end(&tables, first, upper, store).await
}

async fn table_batch_end(
    tables: &[Table],
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
) -> Result<u64> {
    let rows = store.batch(first, &[], None).await?;
    let Some(table) = rows
        .first()
        .and_then(|row| tables.iter().find(|table| table.matches_key(&row.key)))
    else {
        return Ok(first);
    };
    let prefixes = table
        .physical
        .iter()
        .map(|id| {
            let mut prefix = b"t".to_vec();
            prefix.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            prefix.extend_from_slice(b"_r");
            prefix
        })
        .collect::<Vec<_>>();
    Ok(store
        .first_outside(first, upper, &prefixes)
        .await?
        .map_or(upper, |stop| if stop == first { first } else { stop - 1 }))
}
/// Returns false for local legacy and empty resolved intervals. The
/// maintainer retains the ordering frontier and acknowledges committed work.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn flush(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    pipeline: &mut crate::pipeline::Pipeline,
    control: &mut Control,
) -> Result<bool> {
    let Some(parent) = &config.authority else {
        return Ok(false);
    };
    if parent.epoch == parent.coordinator_epoch {
        return Ok(false);
    }
    if config.ordered_transactions {
        return transactions::flush(config, feed, catalog, jobs, ts, pipeline, control).await;
    }
    let tables = catalog.tables()?;
    let mut after = Vec::new();
    let mut point = pipeline.store.first(ts).await?.unwrap_or(ts);
    let primary = loop {
        let rows = pipeline.store.batch(point, &after, None).await?;
        if rows.is_empty() {
            if let Some(next) = pipeline.store.next_stamp(point, ts).await? {
                point = next;
                after.clear();
                continue;
            }
            return Ok(false);
        }
        after = rows.last().unwrap().key.clone();
        if let Some(table) = rows
            .iter()
            .filter(|r| !r.key.starts_with(&jobs.prefix))
            .find_map(|r| tables.iter().find(|t| t.matches_key(&r.key)))
        {
            break table.id;
        }
    };
    let mut operation = Operation::Rows;
    if let Some(ids) = mq_window_tables(config, &tables) {
        if ids.len() > INLINE_MQ_WINDOW_TABLES {
            log::debug!(
                "wide ordered MQ catalog window feed={feed} tables={} checkpoint={} end={ts}",
                ids.len(),
                pipeline.checkpoint
            );
        }
        let placements = window_placements(parent, feed, &ids).await?;
        // Legacy zero-placement wire values remain valid. Explicit placement
        // is always transmitted as a complete exact-revision manifest.
        let placements = if placements.iter().all(|r| *r == 0) {
            Vec::new()
        } else {
            placements
        };
        operation = match config.mq.as_ref().unwrap() {
            crate::mq::Spec::Storage(_) => Operation::StorageWindow {
                tables: ids,
                placements,
            },
            crate::mq::Spec::Kafka(_) => Operation::KafkaWindow {
                tables: ids,
                placements,
            },
            crate::mq::Spec::Pulsar(_) => Operation::PulsarWindow {
                tables: ids,
                placements,
            },
            _ => unreachable!("catalog windows require a supported managed sink"),
        };
    }
    dispatch(
        config,
        feed,
        catalog.clone().into(),
        jobs,
        ts,
        Some(pipeline),
        primary,
        operation,
        None,
        control,
        None,
        None,
    )
    .await?;
    Ok(true)
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn ddl(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    job: &Value,
    witness: Option<crate::catalog::Witness>,
    replay: bool,
    pipeline: Option<&mut crate::pipeline::Pipeline>,
    control: &mut Control,
) -> Result<Option<Catalog>> {
    if config
        .authority
        .as_ref()
        .is_none_or(|a| a.epoch == a.coordinator_epoch)
    {
        return Ok(None);
    }
    let primary = if config.span_sinks {
        // Pending-intent replay runs before opening source streams. Refresh
        // dead range owners here too, so writer selection cannot wait forever
        // for the old capture ID after a writer process restarts.
        crate::span_sink::routes(config, feed, catalog).await?;
        crate::catalog::ddl_writer(catalog, job, ts)?
    } else if config.mq.is_some() {
        // MQ catalog changes use the same native table-trigger ownership as
        // SQL, while their metadata projection must remain Source-only.
        crate::catalog::source_ddl_writer(catalog, job, ts)?
    } else {
        crate::catalog::ddl_primary(catalog, job, ts, false)?
    };
    let value = dispatch(
        config,
        feed,
        catalog.clone().into(),
        jobs,
        ts,
        pipeline,
        primary,
        Operation::Ddl {
            job: job.clone(),
            witness,
            replay,
        },
        None,
        control,
        None,
        None,
    )
    .await?;
    Ok(Some(serde_json::from_value(value["catalog"].clone())?))
}
#[allow(clippy::too_many_arguments)]
fn make_work(
    config: &Config,
    feed: &str,
    operation: &Operation,
    target: &Target,
    routing: Option<(i64, u64, u64)>,
    replicating_ts: u64,
    table_replicating_ts: &BTreeMap<i64, u64>,
    recovery: crate::ddl_ts::Startup,
) -> Result<Work> {
    let parent = config
        .authority
        .as_ref()
        .context("dispatcher has no parent")?;
    let source = feed.split(':').next().context("invalid feed")?.parse()?;
    // Nested block participants share the feed's pool and GC generation,
    // while also being fenced by the particular DDL dispatcher that sent them.
    let root_parent = if matches!(operation, Operation::Span { block: Some(_), .. }) {
        let root = config
            .gc_revision
            .context("DDL participant has no maintainer epoch")?;
        ensure!(
            parent.epoch > parent.coordinator_epoch
                && root > parent.coordinator_epoch
                && root <= parent.epoch,
            "DDL participant requires an assigned maintainer and parent dispatcher"
        );
        root
    } else {
        parent.epoch
    };
    let work = Work {
        keyspace: config.keyspace.clone(),
        span_sinks: config.span_sinks,
        post_flush_progress: config.post_flush_progress(),
        native_progress: config.sql_progress.clone().filter(|_| config.native_sql()),
        region_split: config.region_split.clone(),
        recovery,
        feed: feed.into(),
        parent: root_parent,
        parent_dispatcher: (root_parent != parent.epoch).then_some(parent.epoch),
        coordinator: parent.capture_id.clone(),
        coordinator_epoch: parent.coordinator_epoch,
        target: target.clone(),
        source,
        downstream: config.downstream.clone(),
        upstream: config.upstream.clone(),
        mq: config.mq.clone(),
        kafka_identity: config.kafka_identity.clone(),
        operation: operation.clone(),
        routing,
        sorter: config.sorter.clone(),
        event_filter: config.event_filter.clone(),
        output_raw_change_event: config.output_raw_change_event,
        bdr_mode: config.bdr_mode,
        collector_batch: config.collector_batch,
        replicating_ts,
        table_replicating_ts: operation.replication_starts(table_replicating_ts),
        integrity: config.integrity.clone(),
        checkpoint_override: config.checkpoint_override,
        allow_missing_targets: config.allow_missing_targets,
        allow_same_cluster: config.isolation.is_some(),
    };
    work.verify_scope()?;
    Ok(work)
}
async fn assign(
    config: &Config,
    feed: &str,
    primary: i64,
    operation: &Operation,
    replicating_ts: u64,
    table_replicating_ts: &BTreeMap<i64, u64>,
    recovery: crate::ddl_ts::Startup,
) -> Result<(Authority, Target)> {
    let parent = config
        .authority
        .as_ref()
        .context("dispatcher has no parent")?;
    let (target, hint_revision) = if let Operation::Transactions { writer } = operation {
        let captures = parent
            .schedulable_captures(config.source_pd().await?.cluster_id)
            .await?;
        (transactions::target(captures, *writer)?, 0)
    } else if let Operation::Span { route, .. } = operation {
        let address = parent
            .captures()
            .await?
            .into_iter()
            .find(|(id, _)| *id == route.capture)
            .context("sink span capture disappeared")?
            .1;
        (
            Target {
                capture: route.capture.clone(),
                address,
            },
            route.hint_revision.unwrap_or(0),
        )
    } else if primary > 0 {
        let source = config.connect_pd().await?.cluster_id;
        let (fallback, hint_revision) = schedulable_target(parent, source, feed, primary).await?;
        if config.span_sinks && matches!(operation, Operation::Ddl { .. }) {
            let (plan, _) = crate::source::layout::Plan::load(parent, feed).await?;
            let capture = plan
                .tables
                .get(&primary)
                .and_then(|layout| layout.spans.first())
                .map(|replica| &replica.capture);
            let target = match capture {
                Some(capture) => {
                    let address = parent
                        .captures()
                        .await?
                        .into_iter()
                        .find(|(id, _)| id == capture)
                        .context("DDL writer range capture disappeared")?
                        .1;
                    Target {
                        capture: capture.clone(),
                        address,
                    }
                }
                None => fallback,
            };
            (target, hint_revision)
        } else {
            (fallback, hint_revision)
        }
    } else {
        let address = parent
            .captures()
            .await?
            .into_iter()
            .find(|(id, _)| *id == parent.capture_id)
            .context("coordinator capture absent")?
            .1;
        (
            Target {
                capture: parent.capture_id.clone(),
                address,
            },
            0,
        )
    };
    let barrier = parent.assignment(&barrier(feed)).await?;
    if let Operation::Parallel {
        target: expected, ..
    } = operation
    {
        if &target.capture != expected {
            parent.check().await?;
            return Err(crate::source::remote::Reconfigure(
                "parallel cache target changed; rebuild from the acknowledged prefix",
            )
            .into());
        }
    }
    let barrier_revision = barrier.as_ref().map_or(0, |(_, r)| *r);
    if barrier.as_ref().is_some_and(|(bytes, _)| bytes == b"true") {
        parent.check().await?;
        return Err(crate::source::remote::Reconfigure(
            "dispatcher routing is draining; rebuild from the acknowledged prefix",
        )
        .into());
    }
    let mut bindings = vec![(self::barrier(feed), barrier_revision)];
    if let Operation::Span { route, .. } = operation {
        bindings.extend([
            (crate::source::layout::key(feed), route.layout_revision),
            (crate::span_sink::catalog_key(feed), route.catalog_revision),
        ]);
        if let Some(revision) = route.hint_revision {
            bindings.push((hint(feed, primary), revision));
        }
    } else if !matches!(operation, Operation::Transactions { .. }) {
        bindings.push((hint(feed, primary), hint_revision));
    }
    let mut bound = match parent.bind_assignments(&bindings).await {
        Ok(bound) => bound,
        Err(error) if error.is::<crate::presence::AssignmentChanged>() => {
            // A stale routing snapshot can retire this batch only while the
            // maintainer itself still owns the feed. Ownership and RPC errors
            // retain their existing failure path.
            parent.check().await?;
            return Err(crate::source::remote::Reconfigure(
                "dispatcher routing changed; rebuild from the acknowledged prefix",
            )
            .into());
        }
        Err(error) => return Err(error),
    };
    if let Some(tables) = operation.window_tables() {
        ensure!(
            operation.window_sink(config.mq.as_ref())
                && !tables.is_empty()
                && tables.len() <= MAX_MQ_WINDOW_TABLES
                && tables.iter().all(|id| *id > 0)
                && tables.windows(2).all(|pair| pair[0] < pair[1])
                && tables.binary_search(&primary).is_ok(),
            "invalid MQ catalog window"
        );
        let bindings = match operation.window_bindings(feed, primary, hint_revision) {
            Ok(bindings) => bindings,
            Err(_) => {
                parent.check().await?;
                return Err(crate::source::remote::Reconfigure(
                    "MQ placement changed; rebuild from the acknowledged prefix",
                )
                .into());
            }
        };
        let binding = bind_window_revisions(&bound, &bindings).await;
        bound = match binding {
            Ok(bound) => bound,
            Err(error) if error.is::<crate::presence::AssignmentChanged>() => {
                parent.check().await?;
                return Err(crate::source::remote::Reconfigure(
                    "MQ catalog placement changed; rebuild from the acknowledged prefix",
                )
                .into());
            }
            Err(error) => return Err(error),
        };
    }
    let work = make_work(
        config,
        feed,
        operation,
        &target,
        matches!(
            operation,
            Operation::Parallel { .. }
                | Operation::Transactions { .. }
                | Operation::Span { .. }
                | Operation::PulsarWindow { .. }
                | Operation::KafkaWindow { .. }
                | Operation::StorageWindow { .. }
        )
        .then_some((primary, hint_revision, barrier_revision)),
        replicating_ts,
        table_replicating_ts,
        recovery,
    )?;
    let role = lane_key(feed, operation);
    let bytes = serde_json::to_vec(&work)?;
    if matches!(operation, Operation::Span { .. }) || operation.ordered() {
        if let Some((saved, revision)) = parent.assignment(&role).await? {
            if saved == bytes {
                let assigned = bound
                    .bind_capture(&target.capture)
                    .await?
                    .assigned(
                        &role,
                        revision,
                        &parent.capture_id,
                        parent.coordinator_epoch,
                    )
                    .await?;
                return Ok((assigned, target));
            }
        }
    }
    let assigned = if matches!(operation, Operation::Transactions { .. }) {
        bound
            .assign_schedulable(work.source, &role, bytes, &target.capture)
            .await?
    } else {
        bound.assign(&role, bytes, &target.capture).await?
    };
    Ok((assigned, target))
}

/// An interrupted request can still hold server-side locks before its intent
/// becomes visible. Drain the ordered slot before retry reads the checkpoint;
/// a later empty resolved interval would otherwise wait on that same lock.
pub(crate) async fn recover(config: &Config, feed: &str, source: u64) -> Result<()> {
    if config.native_sql() {
        let mut down = crate::sql_sink::connect(&config.downstream).await?;
        return crate::catalog::native::drain(&mut down, config.authority.as_ref().unwrap(), feed)
            .await;
    }
    recover_parallel(config, feed, source).await?;
    recover_spans(config, feed, source).await?;
    let Some(parent) = &config.authority else {
        return Ok(());
    };
    if parent.epoch == parent.coordinator_epoch || parent.assignment(&slot(feed)).await?.is_none() {
        return Ok(());
    }
    let (assigned, _) = assign(
        config,
        feed,
        0,
        &Operation::Rows,
        0,
        &BTreeMap::new(),
        Default::default(),
    )
    .await?;
    let mut down = crate::sql_sink::connect(&config.downstream).await?;
    crate::configure_session(&mut down).await?;
    crate::sql_session::claim(
        &mut down,
        Some(&assigned),
        &slot(feed),
        config.sql_source(source),
    )
    .await?;
    if config.mq.is_some() {
        crate::sql_session::claim(&mut down, Some(&assigned), &registry(feed), None).await?;
    }
    down.close().await?;
    assigned.check().await?;
    log::info!(
        "dispatcher recovered feed={feed} revision={}",
        assigned.epoch
    );
    Ok(())
}

pub(crate) async fn recover_parallel(config: &Config, feed: &str, source: u64) -> Result<()> {
    if config.native_sql() {
        return Ok(());
    }
    let Some(_) = &config.authority else {
        return Ok(());
    };
    let mut down = crate::sql_sink::connect(&config.downstream).await?;
    let prefix = format!("{}/parallel/", slot(feed));
    let roles: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(feed AS CHAR) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
    )
    .bind(prefix.len() as u64)
    .bind(&prefix)
    .fetch_all(&mut down)
    .await?;
    down.close().await?;
    let writers = roles
        .iter()
        .map(|role| {
            role.strip_prefix(&prefix)
                .context("invalid parallel SQL role")?
                .parse::<u32>()
                .map_err(Into::into)
        })
        .collect::<Result<Vec<_>>>()?;
    fence_parallel(config, feed, source, &writers).await
}

pub(crate) async fn recover_spans(config: &Config, feed: &str, source: u64) -> Result<()> {
    if config.native_sql() {
        return Ok(());
    }
    let Some(parent) = &config.authority else {
        return Ok(());
    };
    let mut down = crate::sql_sink::connect(&config.downstream).await?;
    let prefix = format!("{}/span/", slot(feed));
    let mut roles: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(feed AS CHAR) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
    )
    .bind(prefix.len() as u64)
    .bind(prefix)
    .fetch_all(&mut down)
    .await?;
    roles.sort();
    if roles.len() <= 1 {
        recovery::drain(&mut down, parent, &roles, config.sql_source(source)).await?;
    } else {
        // Independent roles may drain concurrently. Two connections bound SQL
        // pressure while each keeps its original fresh admission and witness.
        let (left, right) = roles.split_at(roles.len().div_ceil(2));
        let mut peer = crate::sql_sink::connect(&config.downstream).await?;
        tokio::try_join!(
            recovery::drain(&mut down, parent, left, config.sql_source(source)),
            recovery::drain(&mut peer, parent, right, config.sql_source(source)),
        )?;
        peer.close().await?;
    }
    down.close().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn span(
    config: &Config,
    feed: &str,
    catalog: SharedCatalog,
    jobs: &Table,
    ts: u64,
    pipeline: &mut crate::pipeline::Pipeline,
    route: crate::span_sink::Route,
    after: u64,
    control: &mut Control,
    client: Option<&reqwest::Client>,
) -> Result<u64> {
    let primary = route.table;
    let result = dispatch(
        config,
        feed,
        catalog,
        jobs,
        ts,
        Some(pipeline),
        primary,
        Operation::Span {
            route,
            memory: control.sorter.memory_quota_bytes,
            block: None,
        },
        Some(after),
        control,
        client,
        None,
    )
    .await?;
    Ok(result["bytes"].as_u64().unwrap_or(0))
}

/// The durable catalog intent drains earlier data, including DML at the DDL
/// timestamp. Every affected range accepts its own pass action before the root
/// publishes the completed DDL.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn ddl_passes(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    physical: &[i64],
    pass: bool,
    control: &Control,
) -> Result<()> {
    let routes = ddl_participants(config, feed, catalog, physical).await?;
    ddl_passes_selected(config, feed, catalog, jobs, ts, routes, pass, control).await
}

pub(crate) async fn ddl_participants(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    physical: &[i64],
) -> Result<Vec<crate::span_sink::Route>> {
    if (!config.span_sinks && config.mq.is_none()) || config.authority.is_none() {
        return Ok(Vec::new());
    }
    Ok(crate::span_sink::routes(config, feed, catalog)
        .await?
        .into_iter()
        .filter(|route| physical.contains(&route.span.table_id))
        .collect())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn ddl_passes_selected(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    ts: u64,
    routes: Vec<crate::span_sink::Route>,
    pass: bool,
    control: &Control,
) -> Result<()> {
    let mut groups = BTreeMap::<String, Vec<crate::span_sink::Route>>::new();
    for route in routes {
        groups.entry(route.capture.clone()).or_default().push(route);
    }
    let mut tasks = tokio::task::JoinSet::new();
    for routes in groups.into_values() {
        for chunk in routes.chunks(MAX_DDL_BATCH) {
            let (config, feed, catalog, jobs, routes) = (
                config.clone(),
                feed.to_owned(),
                catalog.clone(),
                jobs.clone(),
                chunk.to_vec(),
            );
            let child = control.fork(&config, 4096);
            tasks.spawn(async move {
                ddl_batch::send(&config, &feed, &catalog, &jobs, ts, routes, pass, &child).await
            });
        }
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    Ok(())
}

pub(crate) async fn fence_parallel(
    config: &Config,
    feed: &str,
    source: u64,
    writers: &[u32],
) -> Result<()> {
    let Some(parent) = &config.authority else {
        return Ok(());
    };
    let mut down = crate::sql_sink::connect(&config.downstream).await?;
    if config.native_sql() {
        return crate::catalog::native::drain(&mut down, parent, feed).await;
    }
    for writer in writers {
        let role = lane_key(
            feed,
            &Operation::Parallel {
                writer: *writer,
                commits: Vec::new(),
                target: String::new(),
                cache: 0,
                memory: 0,
            },
        );
        let mut admission = parent.admit(&role).await?;
        let result = async {
            crate::sql_session::claim(
                &mut down,
                Some(&admission.authority),
                &role,
                config.sql_source(source),
            )
            .await?;
            crate::sql_session::release(&mut down, &role).await
        }
        .await;
        admission.close().await;
        result?;
    }
    down.close().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn parallel(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    jobs: &Table,
    commits: &[u64],
    target: &str,
    cache: u32,
    pipeline: &mut crate::pipeline::Pipeline,
    primary: i64,
    writer: u32,
    control: &mut Control,
    client: &reqwest::Client,
) -> Result<()> {
    dispatch(
        config,
        feed,
        catalog.clone().into(),
        jobs,
        *commits.last().context("empty parallel flush")?,
        Some(pipeline),
        primary,
        Operation::Parallel {
            writer,
            commits: commits.to_vec(),
            target: target.to_owned(),
            cache,
            memory: control.sorter.memory_quota_bytes,
        },
        None,
        control,
        Some(client),
        None,
    )
    .await?;
    Ok(())
}

pub(crate) fn http_client(tls: &crate::tls::Transport) -> Result<reqwest::Client> {
    Ok(tls
        .http()
        .connect_timeout(Duration::from_secs(2))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

#[allow(clippy::too_many_arguments)]
async fn dispatch(
    config: &Config,
    feed: &str,
    catalog: SharedCatalog,
    jobs: &Table,
    ts: u64,
    pipeline: Option<&mut crate::pipeline::Pipeline>,
    primary: i64,
    operation: Operation,
    after: Option<u64>,
    control: &mut Control,
    client: Option<&reqwest::Client>,
    predecessor: Option<transactions::Handoff>,
) -> Result<Value> {
    let stage = match &operation {
        Operation::Ddl { .. } => "dispatcher_ddl",
        _ => "dispatcher_write",
    };
    let started = std::time::Instant::now();
    let result = dispatch_bound(
        config,
        feed,
        catalog,
        jobs,
        ts,
        pipeline,
        primary,
        operation,
        after,
        control,
        client,
        predecessor,
    )
    .await;
    let result = reconfigured(config, result).await;
    if !result.as_ref().is_err_and(|error| {
        error.is::<crate::worker::Stopped>() || error.is::<crate::source::remote::Reconfigure>()
    }) {
        let rows = result
            .as_ref()
            .ok()
            .and_then(|value| value["rows"].as_u64())
            .unwrap_or(0);
        let bytes = result
            .as_ref()
            .ok()
            .and_then(|value| value["bytes"].as_u64())
            .unwrap_or(0);
        control
            .stats
            .telemetry
            .record(stage, started.elapsed(), result.is_ok(), rows, bytes);
    }
    result
}

async fn reconfigured<T>(config: &Config, result: Result<T>) -> Result<T> {
    if let Err(error) = &result {
        if !crate::retry::terminal(error)
            && !error.is::<crate::worker::Stopped>()
            && !error.is::<crate::worker::Finished>()
            && (error.is::<crate::presence::AssignmentChanged>()
                || error.is::<crate::presence::OwnershipChanged>())
        {
            if let Some(parent) = &config.authority {
                parent.check().await?;
                return Err(crate::source::remote::Reconfigure(
                    "dispatcher child ownership changed; rebuild from the acknowledged prefix",
                )
                .into());
            }
        }
    }
    result
}

// Owned by one fixed-layout SQL delivery pump. Its config, maintainer,
// feed and catalog cannot change while this map exists. Only the operation
// and recovery/replication boundaries vary between sends.
#[derive(Default)]
pub(crate) struct SpanAssignments(Mutex<BTreeMap<String, Arc<SpanBinding>>>);

struct SpanBinding {
    input: [u8; 32],
    assigned: Authority,
    target: Target,
}

async fn delivery_assignment(
    config: &Config,
    feed: &str,
    primary: i64,
    operation: &Operation,
    control: &Control,
) -> Result<(Authority, Target)> {
    let fresh = || {
        assign(
            config,
            feed,
            primary,
            operation,
            control.replicating_ts,
            &control.table_replicating_ts,
            control.recovery.clone(),
        )
    };
    let (Some(cache), Operation::Span { block: None, .. }) = (&control.span_assignments, operation)
    else {
        return fresh().await;
    };
    use sha2::Digest;
    let role = lane_key(feed, operation);
    let input: [u8; 32] = sha2::Sha256::digest(serde_json::to_vec(&(
        primary,
        operation,
        control.replicating_ts,
        operation.replication_starts(&control.table_replicating_ts),
        &control.recovery,
    ))?)
    .into();
    let prior = cache.0.lock().unwrap().get(&role).cloned();
    if let Some(binding) = prior.filter(|v| v.input == input) {
        // Recheck all comparisons in one live PD transaction. This includes
        // the parent, capture lease, lane revision and value, routing barrier,
        // layout, catalog and placement. No cached ownership decisions.
        binding.assigned.check().await?;
        return Ok((binding.assigned.clone(), binding.target.clone()));
    }
    let (assigned, target) = fresh().await?;
    let mut entries = cache.0.lock().unwrap();
    // Bound retained assignment values even for feeds with many spans.
    if entries.len() < 64 || entries.contains_key(&role) {
        entries.insert(
            role,
            Arc::new(SpanBinding {
                input,
                assigned: assigned.clone(),
                target: target.clone(),
            }),
        );
    }
    Ok((assigned, target))
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_bound(
    config: &Config,
    feed: &str,
    catalog: SharedCatalog,
    jobs: &Table,
    ts: u64,
    mut pipeline: Option<&mut crate::pipeline::Pipeline>,
    primary: i64,
    operation: Operation,
    after: Option<u64>,
    control: &mut Control,
    client: Option<&reqwest::Client>,
    mut predecessor: Option<transactions::Handoff>,
) -> Result<Value> {
    let (assigned, target) =
        delivery_assignment(config, feed, primary, &operation, control).await?;
    let ordered_digest = if operation.ordered() {
        let source = pipeline
            .as_deref_mut()
            .context("ordered dispatcher has no pipeline")?;
        Some(
            source
                .store
                .ordered_digest(source.checkpoint, ts, &jobs.prefix)?,
        )
    } else {
        None
    };
    let header = Header {
        ordered_digest,
        feed: feed.into(),
        revision: assigned.epoch,
        checkpoint: if matches!(
            operation,
            Operation::Ddl { .. } | Operation::Span { block: Some(_), .. }
        ) {
            ts.checked_sub(1).context("invalid DDL TSO")?
        } else {
            pipeline
                .as_ref()
                .context("row dispatcher has no pipeline")?
                .checkpoint
        },
        ts,
        after,
        catalog,
        jobs: serde_json::from_str(&jobs.fingerprint)?,
        operation,
    };
    let bytes = serde_json::to_vec(&header)?;
    ensure!(
        bytes.len() <= MAX_HEADER,
        "dispatcher catalog exceeds header limit"
    );
    let offer = match pipeline.as_deref() {
        Some(input)
            if config.node_store.is_some()
                && target.capture == assigned.local_capture_id
                && config.mq.is_none()
                && matches!(
                    header.operation,
                    Operation::Rows
                        | Operation::Parallel { .. }
                        | Operation::Span { block: None, .. }
                        | Operation::Transactions { .. }
                ) =>
        {
            let reader = input.reader(control.sorter.memory_quota_bytes).await?;
            Some(config.local_readers.offer(&bytes, reader))
        }
        _ => None,
    };
    let mut stopping = control.stop_receiver();
    let remote_span = target.capture != assigned.local_capture_id
        && matches!(header.operation, Operation::Span { block: None, .. });
    let delivery = remote_span.then(uuid::Uuid::new_v4);
    let mut retries = 0;
    loop {
        let (sender, receiver) = mpsc::channel::<std::io::Result<Bytes>>(1);
        let produce = async {
            sender.send(Ok(encode(&bytes)?)).await?;
            if let Some(local) = &offer {
                sender.send(Ok(local.frame()?)).await?;
            } else if let Some(pipeline) = pipeline.as_deref_mut() {
                let mut pages = local::Pages::default();
                while let Some(entries) = pages.next(pipeline, &header, jobs, control).await? {
                    sender
                        .send(Ok(encode(
                            &crate::cdcpb::event::Entries { entries }.encode_to_vec(),
                        )?))
                        .await?;
                }
            }
            if let Some(handoff) = predecessor.take() {
                if let Some(marker) = handoff.marker {
                    sender.send(Ok(marker)).await?;
                }
                // A failed predecessor never sends the zero-length commit permit.
                if let Some(wait) = handoff.wait {
                    wait.await
                        .context("previous transaction dispatcher did not acknowledge")?;
                }
            }
            sender.send(Ok(encode(&[])?)).await?;
            drop(sender);
            Ok::<(), anyhow::Error>(())
        };
        let send = async {
            let client = match client {
                Some(client) => client.clone(),
                None => http_client(&config.tls)?,
            };
            let outgoing = client
                .post(config.tls.uri(&target.address, PATH))
                .body(reqwest::Body::wrap_stream(ReceiverStream::new(receiver)));
            let outgoing = match delivery {
                Some(id) => outgoing.header(receipt::HEADER, id.to_string()),
                None => outgoing,
            };
            let response =
                crate::messaging::request(outgoing, &assigned, &target.capture, "dispatcher/apply")
                    .await?
                    .send()
                    .await?;
            let success = response.status().is_success();
            let reply = if config.mq.is_some() && header.operation.mq_rows() {
                crate::messaging::Reply::read_small(response).await
            } else {
                crate::messaging::Reply::read(response).await
            };
            let value: Value = match (reply, delivery) {
                (Ok(response), _) => response.json()?,
                (Err(error), Some(id)) if success && error.is::<crate::messaging::LostReply>() => {
                    receipt::recover(&client, &assigned, &target, &header, id).await?
                }
                (Err(error), _) => return Err(error),
            };
            if !success {
                assigned.check().await?;
                return Err(remote_error(&value));
            }
            ensure!(
                value["revision"] == assigned.epoch && value["checkpoint"] == ts,
                "invalid dispatcher acknowledgement"
            );
            if let Some(last) = value["last_synced_tso"].as_u64() {
                ensure!(
                    last <= ts,
                    "dispatcher event evidence exceeds its acknowledged boundary"
                );
                control
                    .stats
                    .last_synced_ts
                    .fetch_max(last, std::sync::atomic::Ordering::Relaxed);
            }
            Ok::<Value, anyhow::Error>(value)
        };
        let monitor = async {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                assigned.check().await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let result: Result<Value> = tokio::select! {biased;
            _=crate::presence::fenced(&mut stopping)=>Err(crate::worker::Stopped.into()),
            result=monitor=>{result?;anyhow::bail!("dispatcher assignment monitor stopped")},
            result=async {tokio::try_join!(produce,send)}=>result.map(|(_, value)| value),
        };
        if let Err(error) = &result {
            if error.is::<crate::messaging::LostReply>()
                && retries < 2
                && matches!(
                    &header.operation,
                    Operation::Ddl { .. } | Operation::Span { block: Some(_), .. }
                )
            {
                // Only DDL has a durable intent. Unconfirmed DML requires a
                // fresh writer fence and safe-mode replay from confirmed progress.
                assigned.check().await?;
                retries += 1;
                log::info!("retry dispatcher acknowledgement feed={feed} revision={} checkpoint={ts} attempt={retries}", assigned.epoch);
                continue;
            }
        }
        return result;
    }
}

#[derive(Clone)]
pub(crate) struct Service {
    base: Config,
    registration: Authority,
    source: u64,
    directory: PathBuf,
    stopped: watch::Receiver<bool>,
    failed: watch::Receiver<bool>,
    sessions: Arc<Mutex<BTreeMap<String, Value>>>,
    lanes: Arc<Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>>,
    sql_windows: crate::sql_writer::Windows,
    mq_transports: Arc<Mutex<BTreeMap<String, MqTransport>>>,
    sql_pools: crate::sql_pool::Registry,
    span_actors: Arc<Mutex<SpanRegistry>>,
    maintainer_epochs: Arc<Mutex<MaintainerEpochs>>,
    drain: crate::presence::drain::Local,
}

#[derive(Default)]
struct MaintainerEpochs(BTreeMap<String, u64>);
impl MaintainerEpochs {
    fn accept(&mut self, feed: &str, epoch: u64) -> Result<()> {
        ensure!(
            epoch > 0 && epoch <= i64::MAX as u64,
            "invalid maintainer epoch"
        );
        self.check(feed, epoch)?;
        self.0.insert(feed.to_owned(), epoch);
        Ok(())
    }
    fn check(&self, feed: &str, epoch: u64) -> Result<()> {
        if self.0.get(feed).is_some_and(|current| *current > epoch) {
            return Err(crate::presence::AssignmentChanged.into());
        }
        Ok(())
    }
}
struct MqTransport {
    parent: u64,
    spec: String,
    transport: crate::mq::Transport,
}
struct Prepared {
    header: Header,
    role: String,
    revision: u64,
    work: Work,
    authority: Authority,
    config: Config,
    tables: Arc<Vec<Arc<Table>>>,
    span_actor: Option<Arc<Mutex<Value>>>,
    jobs: Table,
    namespace: String,
}
struct SpanActor {
    receipt: Option<receipt::Receipt>,
    revision: u64,
    instance: u64,
    update: watch::Sender<operators::Factory>,
    status: Arc<Mutex<Value>>,
    task: tokio::task::JoinHandle<()>,
}
#[derive(Default)]
struct SpanRegistry {
    actors: BTreeMap<String, SpanActor>,
    journal: operators::Journal,
    creations: BTreeMap<String, operators::Creation>,
    removals: BTreeMap<String, removal::Removal>,
    retired: BTreeMap<String, u64>,
    routing: BTreeMap<String, RoutingFence>,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
struct RoutingFence {
    parent: u64,
    revision: u64,
    frozen: bool,
}
impl RoutingFence {
    fn check(&self, parent: u64, revision: u64) -> Result<()> {
        if self.parent > parent
            || self.parent == parent
                && (self.revision > revision || self.frozen && self.revision == revision)
        {
            return Err(crate::presence::AssignmentChanged.into());
        }
        Ok(())
    }
}
impl Drop for SpanActor {
    fn drop(&mut self) {
        self.task.abort();
    }
}
struct Session {
    sessions: Arc<Mutex<BTreeMap<String, Value>>>,
    id: String,
}
impl Drop for Session {
    fn drop(&mut self) {
        self.sessions.lock().unwrap().remove(&self.id);
    }
}
pub(crate) struct DispatcherProgress {
    pub count: usize,
    pub checkpoint: u64,
    pub resolved: Option<u64>,
    pub slowest_checkpoint: Option<(u64, i64)>,
    pub slowest_resolved: Option<(u64, i64)>,
}

#[derive(Default)]
pub(crate) struct DispatcherMetrics {
    pub feeds: BTreeMap<(String, u32, String), DispatcherProgress>,
    pub pending: BTreeMap<(u32, String, &'static str), usize>,
}

impl Service {
    pub(crate) fn local_dispatcher_metrics(&self) -> DispatcherMetrics {
        let registry = self.span_actors.lock().unwrap();
        let mut metrics = DispatcherMetrics::default();
        for request in registry.journal.iter() {
            let Some((_, runtime)) = request.feed.split_once(":managed:") else {
                continue;
            };
            let Some((_, identity)) = runtime.split_once(':') else {
                continue;
            };
            let (keyspace_id, name) = if let Some(scoped) = identity.strip_prefix("keyspace:") {
                let Some((id, name)) = scoped.split_once(':') else {
                    continue;
                };
                let Ok(id) = id.parse() else { continue };
                (id, name)
            } else {
                (0, identity)
            };
            let action = match request.action {
                operators::Action::Create => "create",
                operators::Action::Remove => "remove",
                operators::Action::Merge => "merge",
            };
            *metrics
                .pending
                .entry((keyspace_id, name.to_owned(), action))
                .or_default() += 1;
        }
        for actor in registry
            .actors
            .values()
            .filter(|actor| !actor.task.is_finished())
        {
            let keyspace = actor.update.borrow().keyspace.clone();
            let status = actor.status.lock().unwrap();
            if matches!(
                status["state"].as_str(),
                Some("preparing" | "closing" | "stopped" | "fenced")
            ) {
                continue;
            }
            let Some((name, scoped)) = status["feed"]
                .as_str()
                .and_then(crate::ticdc_metrics::managed_name)
            else {
                continue;
            };
            if scoped && keyspace.is_none() {
                continue;
            }
            let (space, id) =
                keyspace.map_or_else(|| ("default".into(), 0), |space| (space.name, space.id));
            let Some(ts) = status["checkpoint"].as_u64() else {
                continue;
            };
            let resolved = status["resolved_ts"]
                .as_u64()
                .map(|resolved| resolved.max(ts));
            let progress =
                metrics
                    .feeds
                    .entry((space, id, name.to_owned()))
                    .or_insert(DispatcherProgress {
                        count: 0,
                        checkpoint: ts,
                        resolved,
                        slowest_checkpoint: None,
                        slowest_resolved: None,
                    });
            progress.count += 1;
            progress.checkpoint = progress.checkpoint.min(ts);
            progress.resolved = progress.resolved.zip(resolved).map(|(a, b)| a.min(b));
            if let Some(table) = status["table"].as_i64().filter(|table| *table > 0) {
                if ts != 0
                    && progress
                        .slowest_checkpoint
                        .is_none_or(|current| (ts, table) < current)
                {
                    progress.slowest_checkpoint = Some((ts, table));
                }
                if let Some(ts) = status["resolved_ts"].as_u64().filter(|ts| *ts != 0) {
                    if progress
                        .slowest_resolved
                        .is_none_or(|current| (ts, table) < current)
                    {
                        progress.slowest_resolved = Some((ts, table));
                    }
                }
            }
        }
        for (_, id, name) in metrics.feeds.keys() {
            for action in ["create", "remove", "merge"] {
                metrics
                    .pending
                    .entry((*id, name.clone(), action))
                    .or_default();
            }
        }
        metrics
    }

    pub(crate) fn accept_maintainer(
        &self,
        feed: &str,
        epoch: u64,
        revision: u64,
        frozen: bool,
    ) -> Result<Value> {
        self.maintainer_epochs.lock().unwrap().accept(feed, epoch)?;
        let mut registry = self.span_actors.lock().unwrap();
        let next = RoutingFence {
            parent: epoch,
            revision,
            frozen,
        };
        let current = registry.routing.entry(feed.into()).or_default();
        if (next.parent, next.revision) >= (current.parent, current.revision) {
            *current = next;
        }
        let control_parent = current.parent;
        for actor in registry.actors.values() {
            let mut status = actor.status.lock().unwrap();
            if status["feed"] == feed {
                status["control_parent"] = json!(control_parent);
            }
        }
        drop(registry);
        Ok(self.bootstrap_snapshot(feed))
    }
    pub(crate) fn bootstrap_snapshot(&self, feed: &str) -> Value {
        let mut actors = self.span_actors.lock().unwrap();
        actors.actors.retain(|_, actor| !actor.task.is_finished());
        let spans = actors
            .actors
            .values()
            .map(|a| a.status.lock().unwrap().clone())
            .filter(|v| v["feed"] == feed)
            .collect::<Vec<_>>();
        let items = self
            .sessions
            .lock()
            .unwrap()
            .values()
            .filter(|v| v["feed"] == feed)
            .cloned()
            .collect::<Vec<_>>();
        json!({"capture_id":self.registration.capture_id,"items":items,"spans":spans,"operators":actors.journal.snapshot(feed),"routing":actors.routing.get(feed)})
    }

    pub(crate) async fn wait_closed(&self) -> Result<()> {
        self.sql_pools.wait_closed().await
    }
    pub(crate) async fn release_idle_span_roles(&self, feed: &str, parent: u64) {
        // A slow or unavailable sink is still handled by the existing
        // recovery drain. Keep this optimization within the bootstrap RPC.
        match tokio::time::timeout(
            Duration::from_secs(1),
            self.sql_pools.release_idle_roles(feed, parent),
        )
        .await
        {
            Ok(Ok(0)) => {}
            Ok(Ok(released)) => {
                log::info!(
                    "released idle SQL span roles feed={feed} parent={parent} roles={released}"
                );
            }
            Ok(Err(error)) => log::debug!("release idle SQL span roles feed={feed}: {error:#}"),
            Err(_) => log::debug!("release idle SQL span roles timed out feed={feed}"),
        }
    }
    pub(crate) fn new(
        base: Config,
        registration: Authority,
        source: u64,
        directory: PathBuf,
        stopped: watch::Receiver<bool>,
        failed: watch::Receiver<bool>,
    ) -> Self {
        Self {
            drain: crate::presence::drain::Local::new(&registration),
            sql_pools: crate::sql_pool::Registry::new(
                registration.clone(),
                stopped.clone(),
                failed.clone(),
            ),
            base,
            registration,
            source,
            directory,
            stopped,
            failed,
            sessions: Arc::default(),
            mq_transports: Arc::default(),
            lanes: Arc::default(),
            sql_windows: Default::default(),
            span_actors: Arc::default(),
            maintainer_epochs: Arc::default(),
        }
    }
    pub(crate) fn with_drain(mut self, drain: crate::presence::drain::Local) -> Self {
        self.drain = drain;
        self
    }
    async fn refresh_drain(&self) -> Result<()> {
        self.drain
            .observe(&self.registration.drain_target(self.source).await?)?;
        Ok(())
    }
    fn lane(&self, feed: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut lanes = self.lanes.lock().unwrap();
        lanes.retain(|_, lane| lane.strong_count() != 0);
        if let Some(lane) = lanes.get(feed).and_then(Weak::upgrade) {
            return lane;
        }
        let lane = Arc::new(tokio::sync::Mutex::new(()));
        lanes.insert(feed.into(), Arc::downgrade(&lane));
        lane
    }
    pub(crate) fn router(self) -> Router {
        let local = self.registration.local_capture_id.clone();
        Router::new()
            .route(PATH, post(apply))
            .route(
                receipt::PATH,
                post(receipt::receive).layer(axum::extract::DefaultBodyLimit::max(4096)),
            )
            .route(DDL_BATCH_PATH, post(ddl_batch::apply))
            .route(progress_batch::PATH, post(progress_batch::apply))
            .route(removal::PATH, post(removal::receive))
            .route(schema::PATH, post(schema::receive))
            .route(topology::merge::PATH, post(topology::merge::receive))
            .route("/api/rust/dispatchers", get(list))
            .layer(axum::extract::DefaultBodyLimit::disable())
            .with_state(self)
            .layer(axum::middleware::from_fn_with_state(
                local,
                crate::messaging::reply,
            ))
    }
    fn validate_work(&self, header: &Header, work: &Work) -> Result<()> {
        work.verify_scope()?;
        if work.mq.is_none() && !matches!(header.operation, Operation::Ddl { .. }) {
            ensure!(
                header.operation.ordered() == crate::sorter::SORTER_TXN,
                "SQL dispatcher does not match the sorter-txn build feature"
            );
        }
        // DDL participants are dispatched by the DDL writer. They carry
        // the barrier token instead of a DML progress assignment.
        ensure!(
            work.post_flush_progress
                || matches!(
                    header.operation,
                    Operation::Ddl { .. } | Operation::Span { block: Some(_), .. }
                ),
            "dispatcher requires a maintainer with post-flush progress"
        );
        ensure!(
            header.ts > header.checkpoint && header.checkpoint > 0,
            "invalid dispatcher frontier"
        );
        ensure!(
            header.after.is_none()
                || matches!(header.operation, Operation::Span { .. })
                    && header
                        .after
                        .is_some_and(|after| after >= header.checkpoint && after < header.ts),
            "invalid sink range input prefix"
        );
        ensure!(
            work.source == self.source
                && work.feed == header.feed
                && header
                    .feed
                    .starts_with(&format!("{}:managed:", self.source))
                && header.feed.len() <= 400
                && work.target.capture == self.registration.capture_id
                && work.parent > work.coordinator_epoch
                && work.operation == header.operation
                && header.ordered_digest.is_some() == header.operation.ordered(),
            "invalid dispatcher assignment"
        );
        self.maintainer_epochs
            .lock()
            .unwrap()
            .check(&work.feed, work.parent)?;
        Ok(())
    }
    fn bindings(
        &self,
        header: &Header,
        work: &Work,
        tables: &[Arc<Table>],
    ) -> Result<Vec<(String, u64)>> {
        let mut bindings = vec![(header.feed.clone(), work.parent)];
        if let Some(parent) = work.parent_dispatcher {
            bindings.push((slot(&header.feed), parent));
        }
        if let Some(ids) = header.operation.window_tables() {
            let mut catalog_ids = tables
                .iter()
                .filter(|table| table.present())
                .map(|table| table.id)
                .collect::<Vec<_>>();
            catalog_ids.sort_unstable();
            let (primary, hint_revision, barrier_revision) =
                work.routing.context("MQ window has no routing fence")?;
            ensure!(
                header.operation.window_sink(work.mq.as_ref())
                    && work.parent_dispatcher.is_none()
                    && !ids.is_empty()
                    && ids.len() <= MAX_MQ_WINDOW_TABLES
                    && ids.iter().all(|id| *id > 0)
                    && ids.windows(2).all(|pair| pair[0] < pair[1])
                    && *ids == catalog_ids
                    && ids.binary_search(&primary).is_ok(),
                "invalid MQ window catalog or placement manifest"
            );
            bindings.push((barrier(&header.feed), barrier_revision));
            bindings.extend(header.operation.window_bindings(
                &header.feed,
                primary,
                hint_revision,
            )?);
        }
        if let Operation::Transactions { writer } = header.operation {
            let (primary, hint_revision, barrier_revision) = work
                .routing
                .context("ordered dispatcher has no routing fence")?;
            ensure!(
                work.mq.is_none()
                    && !work.span_sinks
                    && work.parent_dispatcher.is_none()
                    && crate::sql_sink::is_sql(&work.downstream),
                "invalid ordered SQL assignment"
            );
            bindings.push((barrier(&header.feed), barrier_revision));
            let transport = crate::sql_transport::Spec::parse(&work.downstream)?;
            ensure!(
                writer < transport.transaction_dispatchers && primary == 0 && hint_revision == 0,
                "invalid transaction dispatcher"
            );
        }
        if matches!(header.operation, Operation::Parallel { .. }) {
            if let Operation::Parallel {
                commits, target, ..
            } = &header.operation
            {
                ensure!(
                    !commits.is_empty()
                        && commits.len() <= 65536
                        && commits.windows(2).all(|w| w[0] < w[1])
                        && commits[0] > header.checkpoint
                        && commits.last() == Some(&header.ts)
                        && target == &work.target.capture,
                    "invalid parallel flush manifest"
                );
            }
            let (primary, hint_revision, barrier_revision) = work
                .routing
                .context("parallel dispatcher has no routing revisions")?;
            bindings.extend([
                (barrier(&header.feed), barrier_revision),
                (hint(&header.feed, primary), hint_revision),
            ]);
        }
        if let Operation::Span { route, .. } = &header.operation {
            ensure!(
                header
                    .operation
                    .permits_span_sink(work.mq.as_ref(), &work.downstream),
                "range rows require SQL; MQ ranges accept only empty DDL participants"
            );
            let (_, _, barrier_revision) =
                work.routing.context("sink span has no routing fence")?;
            bindings.extend([
                (barrier(&header.feed), barrier_revision),
                (
                    crate::source::layout::key(&header.feed),
                    route.layout_revision,
                ),
                (
                    crate::span_sink::catalog_key(&header.feed),
                    route.catalog_revision,
                ),
            ]);
            if let Some(revision) = route.hint_revision {
                bindings.push((hint(&header.feed, route.table), revision));
            }
            let table = tables
                .iter()
                .find(|t| t.id == route.table)
                .context("sink span table is absent")?;
            ensure!(
                route.capture == work.target.capture
                    && table.physical.contains(&route.span.table_id)
                    && table
                        .spans()
                        .iter()
                        .any(|(start, end)| *start <= route.span.start && route.span.end <= *end)
                    && route.span.start < route.span.end,
                "invalid sink span assignment"
            );
        }
        Ok(bindings)
    }
    fn prepare_bound(
        &self,
        header: Header,
        mut work: Work,
        authority: Authority,
        tables: Arc<Vec<Arc<Table>>>,
        jobs: Table,
    ) -> Result<Prepared> {
        work.verify_scope()?;
        let role = lane_key(&header.feed, &header.operation);
        let revision = header.revision;
        let mut config = self.base.clone();
        config.authority = Some(authority.clone());
        work.configure(&mut config);
        config.force_replicate = header.catalog.force_replicate;
        config.table_route = header.catalog.table_route.clone();
        config.isolation = work
            .allow_same_cluster
            .then(|| {
                crate::table_route::Isolation::validate(&header.catalog.filter, &config.table_route)
            })
            .transpose()?;
        config.sorter_dir = Some(self.directory.join("dispatchers"));
        config.validate()?;
        crate::sink_plugin::require_for_config(&config)?;
        if let Operation::Span { route, block, .. } = &header.operation {
            work.recovery = work.recovery.for_range(
                route.table,
                &route.replica,
                &route.span,
                header.checkpoint,
            );
            ensure!(
                block.is_some()
                    || !tables
                        .iter()
                        .any(|table| table.id == route.table && table.global_unique),
                "global unique indexes require ordered SQL delivery"
            );
        }
        ensure!(
            jobs.db == "mysql"
                && jobs.name == "tidb_ddl_job"
                && !tables
                    .iter()
                    .any(|table| table.physical.iter().any(|id| jobs.physical.contains(id))),
            "invalid dispatcher DDL span"
        );
        // Reuse a stable scratch namespace per dispatcher across revisions.
        let namespace = match &header.operation {
            Operation::Parallel { cache, .. } => format!("{}/cache/{cache}", slot(&header.feed)),
            _ => role.clone(),
        };
        Ok(Prepared {
            header,
            role,
            revision,
            work,
            authority,
            config,
            tables,
            span_actor: None,
            jobs,
            namespace,
        })
    }
    async fn prepare(&self, header: Header) -> Result<Prepared> {
        let role = lane_key(&header.feed, &header.operation);
        let (authority, work) = self
            .registration
            .assigned_with(&role, header.revision, |bytes| {
                let work: Work = serde_json::from_slice(bytes)?;
                self.validate_work(&header, &work)?;
                Ok((work.coordinator.clone(), work.coordinator_epoch, work))
            })
            .await?;
        let tables = Arc::new(header.catalog.shared_tables()?);
        let jobs = Table::from_value(&header.jobs, "", "")?;
        let bindings = self.bindings(&header, &work, &tables)?;
        let authority = if header.operation.window_tables().is_some() {
            let hint_count = header.operation.window_tables().unwrap().len();
            let (parents, hints) = bindings.split_at(bindings.len() - hint_count);
            let bound = authority.bind_assignments(parents).await?;
            bind_window_revisions(&bound, hints).await?
        } else {
            authority.bind_assignments(&bindings).await?
        };
        self.prepare_bound(header, work, authority, tables, jobs)
    }
    async fn prepare_mq(
        &self,
        config: &Config,
        feed: &str,
        parent: u64,
        authority: &Authority,
        control: &mut Control,
    ) -> Result<()> {
        if let Some(spec) = &config.mq {
            let registry =
                crate::sql_session::registry_pool(&config.downstream, &slot(feed), Some(authority))
                    .await?;
            let identity = serde_json::to_string(spec)?;
            let transport = {
                let cached = self.mq_transports.lock().unwrap();
                cached
                    .get(feed)
                    .filter(|entry| entry.parent == parent && entry.spec == identity)
                    .map(|entry| entry.transport.clone())
            };
            let sink = crate::mq::Sink::with_registry_using_transport(
                spec.for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())?,
                feed,
                registry,
                transport,
            )
            .await?;
            if let Some(transport) = sink.transport() {
                self.mq_transports.lock().unwrap().insert(
                    feed.to_owned(),
                    MqTransport {
                        parent,
                        spec: identity,
                        transport,
                    },
                );
            } else {
                self.mq_transports.lock().unwrap().remove(feed);
            }
            control.mq = Some(sink);
        }
        Ok(())
    }

    async fn apply(&self, body: Body, delivery: Option<uuid::Uuid>) -> Result<Value> {
        let started = std::time::Instant::now();
        ensure!(
            !*self.failed.borrow() && !*self.stopped.borrow(),
            "capture stopping"
        );
        let mut frames = Frames::new(body.into_data_stream());
        let header_frame = frames.next(MAX_HEADER).await?;
        let header: Header = serde_json::from_slice(&header_frame)?;
        let mut member = self.prepare(header).await?;
        self.refresh_drain().await?;
        let _delivery = self.drain.enter_existing(self.source)?;
        self.create_after_drain_check(std::slice::from_mut(&mut member))
            .await?;
        let Prepared {
            header,
            role,
            revision,
            work,
            authority,
            config,
            tables,
            span_actor,
            jobs,
            namespace,
        } = member;
        let prepared_at = started.elapsed();
        let lane = self.lane(&namespace);
        let _lane = lane.lock().await;
        let admitted_at = started.elapsed();
        let authority = authority.monitor_dml();
        let mut config = config;
        config.authority = Some(authority.clone());
        authority.check().await?;
        ensure_delivering(span_actor.as_ref())?;
        let (stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        if let Operation::Span { route, .. } = &header.operation {
            control.target_validation_table = Some(route.table);
        }
        control.recovery = work.recovery;
        control.replicating_ts = work.replicating_ts;
        control.table_replicating_ts = work.table_replicating_ts;
        control.sql_writer.windows = self.sql_windows.clone();
        control.sql_writer.scope = Some(format!("{}:{}", namespace, work.parent));
        control.sql_writer.role = Some(role.clone());
        let id = uuid::Uuid::new_v4().to_string();
        let memory = match &header.operation {
            Operation::Parallel { memory, .. } => Some(*memory),
            Operation::Span { memory, .. } => Some(if *memory == 0 {
                config.sorter.memory_quota_bytes
            } else {
                *memory
            }),
            _ => None,
        };
        if let Some(memory) = memory {
            ensure!(
                (4096..=config.sorter.memory_quota_bytes).contains(&memory),
                "invalid parallel memory budget"
            );
            control.sorter.memory_quota_bytes = memory;
        }
        let _session = Session {
            sessions: self.sessions.clone(),
            id: id.clone(),
        };
        let placements = match &header.operation {
            Operation::StorageWindow { placements, .. }
            | Operation::KafkaWindow { placements, .. }
            | Operation::PulsarWindow { placements, .. } => {
                placements.iter().filter(|r| **r > 0).count()
            }
            _ => 0,
        };
        let storage = matches!(header.operation, Operation::StorageWindow { .. });
        let mut session = json!({
            "feed": header.feed, "revision": revision, "checkpoint": header.checkpoint,
            "ts": header.ts, "rows": 0, "state": "receiving", "capture": work.target.capture,
            "pulsar_window": matches!(header.operation, Operation::PulsarWindow { .. }),
            "kafka_window": matches!(header.operation, Operation::KafkaWindow { .. }),
            "storage_window": storage,
            "storage_explicit_placements": if storage { placements } else { 0 },
            "MQ_explicit_placements": placements,
        });
        if let Operation::Transactions { writer } = header.operation {
            session["transaction_writer"] = json!(writer);
        }
        self.sessions.lock().unwrap().insert(id.clone(), session);
        let run = async {
            let first = frames.next(MAX_FRAME).await?;
            if first.is_empty() && matches!(header.operation, Operation::Span { block: None, .. }) {
                frames.finish().await?;
                slow::event(&role, revision, slow::Event::Resolved(header.ts)).await;
                authority.check().await?;
                // An empty resolved prefix can skip opening a sorter and writing rows.
                // The maintainer includes this acknowledgement in the minimum across lanes.
                return Ok(json!({"revision":revision,"checkpoint":header.ts,"rows":0,"bytes":0}));
            }
            if let Operation::Span {
                route,
                block: Some(pass),
                ..
            } = &header.operation
            {
                ensure!(first.is_empty(), "DDL pass contains data rows");
                frames.finish().await?;
                authority.check().await?;
                if !*pass {
                    slow::event(&role, revision, slow::Event::Ddl(header.ts)).await;
                    authority.check().await?;
                }
                let member = ddl_batch::Participant {
                    role: &role,
                    route,
                    actor: span_actor.as_ref(),
                };
                self.ddl_action(
                    ddl_batch::Action {
                        header: &header,
                        config: &config,
                        authority: &authority,
                        parent: work.parent,
                        pass: *pass,
                    },
                    &[member],
                    &mut control,
                )
                .await?;
                return Ok(json!({"revision":revision,"checkpoint":header.ts,"rows":0}));
            }
            let ordered = header.operation.ordered();
            let local_reader = config.local_readers.take(&header_frame, &first)?;
            let local = local_reader.is_some();
            let cached = if ordered && !local {
                self.sql_pools
                    .take_ordered(&header.feed, work.parent, &role)
                    .filter(|p| p.store.spec == config.sorter && p.checkpoint <= header.checkpoint)
            } else {
                None
            };
            let mut pipeline = if let Some(mut reader) = local_reader {
                self.sessions.lock().unwrap().get_mut(&id).unwrap()["local_reader"] = json!(true);
                reader.store.spec = config.sorter.clone();
                reader.checkpoint = header.checkpoint;
                reader
            } else if let Some(mut cached) = cached {
                cached.checkpoint = header.checkpoint;
                control.stats = cached.store.stats.clone();
                *cached
            } else {
                // DDL shares the same fenced role but needs its own scratch
                // directory while an empty ordered sorter remains cached.
                let scratch = if ordered {
                    format!("{namespace}/ordered")
                } else {
                    namespace.clone()
                };
                let mut pipeline = crate::pipeline::Pipeline::new_shared(
                    [],
                    header.checkpoint,
                    &scratch,
                    &control,
                    config.sorter.clone(),
                )
                .await?;
                let codec = config
                    .keyspace
                    .as_ref()
                    .map(|scope| crate::keyspace::Codec::txn(scope.id))
                    .transpose()?
                    .unwrap_or_default();
                let span = match &header.operation {
                    Operation::Span { route, .. } => Some(&route.span),
                    _ => None,
                };
                pipeline.store.bind_spans(codec, span.into_iter())?;
                if let Some(manager) = &config.encryption {
                    pipeline
                        .store
                        .enable_encryption(manager, &config.source_pd().await?)
                        .await?;
                }
                pipeline
            };
            pipeline.feed = header.feed.clone();
            if let Some(memory) = memory {
                pipeline.store.memory_budget(memory).await?;
            }
            let receive::ReceivedRows {
                count,
                traffic_bytes,
                stamps,
                touched,
                physical,
                schedule,
                inserts,
                prepare,
            } = receive::Receiver {
                header: &header,
                tables: &tables,
                jobs: &jobs,
                config: &config,
            }
            .rows(
                &mut frames,
                (!local).then_some(first),
                &mut pipeline,
                &mut control,
            )
            .await?;
            if local
                && count == 0
                && matches!(header.operation, Operation::Span { block: None, .. })
            {
                authority.check().await?;
                slow::event(&role, revision, slow::Event::Resolved(header.ts)).await;
                authority.check().await?;
                return Ok(json!({"revision":revision,"checkpoint":header.ts,"rows":0,"bytes":0}));
            }
            let received_at = started.elapsed();
            let terminal = if matches!(header.operation, Operation::Ddl { .. }) {
                slow::Event::Ddl(header.ts)
            } else {
                slow::Event::Resolved(header.ts)
            };
            slow::rows(&mut pipeline.store, header.ts, &role, revision, terminal).await?;
            if config.native_sql()
                && matches!(header.operation, Operation::Span { block: None, .. })
            {
                // Admission established the monitored proof. We still read
                // ownership after acquiring the downstream session lock.
                authority.check_dml().await?;
            } else {
                authority.check().await?;
            }
            if let Some(actor) = &span_actor {
                let mut status = actor.lock().unwrap();
                if status["revision"].as_u64() == Some(revision) {
                    status["resolved_ts"] =
                        json!(header.ts.max(status["resolved_ts"].as_u64().unwrap_or(0)));
                }
            }
            let shared_pools = if config.mq.is_none() {
                let setup = self.lane(&header.feed);
                let _setup = setup.lock().await;
                Some(
                    self.sql_pools
                        .get(&header.feed, work.parent, &config.downstream)
                        .await?,
                )
            } else {
                None
            };
            control.sql_control = shared_pools.as_ref().map(|pools| pools.control.clone());
            let shared_pool = shared_pools.as_ref().map(|pools| pools.dml.clone());
            let retain_role = (ordered || matches!(header.operation, Operation::Span { .. }))
                && shared_pool.is_some();
            let native = config.native_sql();
            let native_span =
                native && matches!(header.operation, Operation::Span { block: None, .. });
            let mut reused = None;
            let (mut down, data_slot, held_role) = if let Some(pool) = &shared_pool {
                control.sql_transport.attach_pool(pool.clone());
                let resumed = if native_span {
                    pool.resume_lane(
                        &authority,
                        &header.feed,
                        &role,
                        revision,
                        config.sql_source(self.source),
                    )
                    .await?
                } else {
                    None
                };
                if let Some((socket, slot, id, since)) = resumed {
                    reused = Some((id, since));
                    (socket, Some(slot), None)
                } else {
                    let (connection, permit, held) = pool
                        .take_role(retain_role.then_some(role.as_str()))
                        .await?
                        .into_role_parts();
                    (connection, Some(permit), held)
                }
            } else {
                let mut connection = crate::sql_sink::connect(&config.downstream).await?;
                crate::configure_session(&mut connection).await?;
                (connection, None, None)
            };
            let connection = if let Some((id, _)) = reused {
                id
            } else if native {
                crate::catalog::native::claim_lane(
                    &mut down,
                    &authority,
                    &header.feed,
                    &role,
                    config.sql_source(self.source),
                )
                .await?
            } else if retain_role {
                crate::sql_session::claim_retained(
                    &mut down,
                    &authority,
                    &role,
                    config.sql_source(self.source),
                    held_role,
                )
                .await?
            } else {
                crate::sql_session::claim_with_id(
                    &mut down,
                    Some(&authority),
                    &role,
                    config.sql_source(self.source),
                )
                .await?
                .context("managed dispatcher has no claimed SQL connection")?
            };
            if !native {
                crate::mq::bind(&mut down, &header.feed, config.mq.as_ref()).await?;
            }
            let lane_since = reused
                .map(|(_, since)| since)
                .unwrap_or_else(tokio::time::Instant::now);
            let claimed_at = started.elapsed();
            self.prepare_mq(&config, &header.feed, work.parent, &authority, &mut control)
                .await?;
            let mq_ready_at = started.elapsed();
            {
                let mut sessions = self.sessions.lock().unwrap();
                let session = sessions
                    .get_mut(&id)
                    .context("dispatcher session disappeared")?;
                session["state"] = json!("applying");
                session["session_id"] = json!(connection);
                session["rows"] = json!(count);
                session["commits"] = json!(stamps.len());
                session["tables"] = json!(touched);
            }
            control.catalog(&header.catalog)?;
            let mut pd = config.source_pd().await?;
            control.bind_source(&pd)?;
            let pd_ready_at = started.elapsed();
            if let Operation::Span { route, .. } = &header.operation {
                if let Some(actor) = &span_actor {
                    set_actor_state(actor, "applying");
                }
                use sha2::Digest;
                let hash = sha2::Sha256::digest(serde_json::to_vec(&header.catalog)?).into();
                let refs = tables.iter().map(Arc::as_ref).collect::<Vec<_>>();
                let commits = stamps;
                if commits.len() > 1 {
                    control.sql_writer.local_inserts = inserts;
                }
                let mut batch = crate::sql_writer::Rows {
                    children: Some(&commits),
                    feed: &header.feed,
                    checkpoint: header.checkpoint,
                    end: header.ts,
                    tables: &refs,
                    jobs: &jobs,
                    pipeline: &mut pipeline,
                    catalog: Some(&header.catalog),
                    snapshot: config.snapshot,
                    catalog_check: crate::sql_writer::CatalogCheck::PostFlush {
                        check_catalog: true,
                    },
                };
                if !batch
                    .try_span_inserts(
                        &mut down,
                        &mut control,
                        &mut pd,
                        &config,
                        tables.clone(),
                        &route.span,
                    )
                    .await?
                {
                    crate::sql_writer::transact(
                        &mut down,
                        &mut batch,
                        crate::sql_writer::Session {
                            feed: &header.feed,
                            checkpoint: header.checkpoint,
                            end: Some(header.ts),
                            child_hash: Some(hash),
                        },
                        &mut control,
                        &mut pd,
                    )
                    .await?;
                }
                let applied_at = started.elapsed();
                if !local {
                    pipeline.store.acknowledge(header.ts).await?;
                }
                authority.check().await?;
                control.sql_transport.close(&mut down).await?;
                let pool = shared_pool.context("sink span has no SQL pool")?;
                let slot = data_slot.unwrap();
                if native {
                    // Only a whole-table lane can retain a multi-commit
                    // burst. Split spans compete for the same pool slots.
                    let park_lane = (config.low_latency && count == 1 && commits.len() == 1)
                        || (commits.len() > 1
                            && matches!(refs.as_slice(), [table] if table.spans().iter()
                            .any(|(lo, hi)| *lo == route.span.start && *hi == route.span.end)));
                    pool.finish_lane(
                        down,
                        slot,
                        &header.feed,
                        &role,
                        revision,
                        park_lane.then_some(lane_since),
                    )
                    .await?;
                } else {
                    let held = crate::sql_session::retain(&mut down, &authority, &role).await?;
                    pool.put_role(down, slot, Some(held)).await?;
                }
                log::debug!(
                    "dispatcher SQL timing feed={} revision={revision} rows={count} commits={} ts={} prepared_us={} queued_us={} receive_us={} claim_us={} setup_us={} apply_us={} release_us={}",
                    header.feed, commits.len(), header.ts, prepared_at.as_micros(),
                    (admitted_at - prepared_at).as_micros(), (received_at - admitted_at).as_micros(),
                    (claimed_at - received_at).as_micros(), (pd_ready_at - claimed_at).as_micros(),
                    (applied_at - pd_ready_at).as_micros(), (started.elapsed() - applied_at).as_micros()
                );
                return Ok(
                    json!({"revision":revision,"checkpoint":header.ts,"rows":count,"bytes":traffic_bytes,"last_synced_tso":control.synced_ts}),
                );
            }
            if let Operation::Ddl {
                job,
                witness,
                replay,
            } = &header.operation
            {
                {
                    let mut sessions = self.sessions.lock().unwrap();
                    let session = sessions
                        .get_mut(&id)
                        .context("missing dispatcher session")?;
                    session["state"] = json!("ddl");
                    session["job_id"] = job["id"].clone();
                }
                if config.mq.is_none() {
                    crate::worker::cancel_stale_ddl(&mut down, &header.feed, Some(&authority))
                        .await?;
                }
                let state: (u64, String) =
                    sqlx::query_as("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&header.feed)
                        .fetch_one(&mut down)
                        .await?;
                let recovered_ack = state.0 == header.ts;
                let (after, mut down) = if recovered_ack {
                    // prepare() checked this exact DDL operation and assignment
                    // revision. The same role's lane is held, and its completed
                    // checkpoint/catalog is the durable response to a retry.
                    let after: Catalog = serde_json::from_str(&state.1)?;
                    (after, down)
                } else {
                    ensure!(
                        state.0 == header.checkpoint
                            && serde_json::from_str::<Value>(&state.1)?
                                == serde_json::to_value(&header.catalog)?,
                        "dispatcher DDL catalog changed"
                    );
                    crate::catalog::Multi::apply_dispatched(
                        config.clone(),
                        header.feed.clone(),
                        down,
                        pd,
                        jobs,
                        &header.catalog,
                        header.ts,
                        job.clone(),
                        witness.clone(),
                        *replay,
                        Some(&mut pipeline),
                        &mut control,
                    )
                    .await?
                };
                authority.check().await?;
                if !local {
                    pipeline.store.acknowledge(header.ts).await?;
                }
                control.sql_transport.close(&mut down).await?;
                if let Some(pool) = shared_pool {
                    crate::sql_session::release(&mut down, &slot(&header.feed)).await?;
                    pool.put(down, data_slot.unwrap()).await?;
                } else {
                    down.close().await?;
                }
                if recovered_ack {
                    log::info!("dispatcher DDL acknowledgement recovered feed={} revision={revision} checkpoint={} job={}",header.feed,header.ts,job["id"]);
                } else {
                    log::info!(
                        "dispatcher DDL committed feed={} revision={revision} checkpoint={} job={}",
                        header.feed,
                        header.ts,
                        job["id"]
                    );
                }
                return Ok(
                    json!({"revision":revision,"checkpoint":header.ts,"rows":count,"catalog":after}),
                );
            }
            if control.mq.is_none() {
                let children = match &header.operation {
                    Operation::Parallel { commits, .. } => Some(commits.as_slice()),
                    _ => None,
                };
                use sha2::Digest;
                let hash: [u8; 32] =
                    sha2::Sha256::digest(serde_json::to_vec(&header.catalog)?).into();
                let refs = tables.iter().map(Arc::as_ref).collect::<Vec<_>>();
                let mut batch = crate::sql_writer::Rows {
                    children,
                    feed: &header.feed,
                    checkpoint: if let Some(commits) = children {
                        commits[0] - 1
                    } else {
                        header.checkpoint
                    },
                    end: header.ts,
                    tables: &refs,
                    jobs: &jobs,
                    pipeline: &mut pipeline,
                    catalog: Some(&header.catalog),
                    snapshot: config.snapshot,
                    catalog_check: crate::sql_writer::CatalogCheck::PostFlush {
                        check_catalog: true,
                    },
                };
                if let Some(mut schedule) = schedule {
                    let permit = if let Some(prepare) = prepare {
                        ensure!(
                            control.sql_transport.transaction_dispatchers() > 1,
                            "unexpected cross-dispatcher prepare marker"
                        );
                        let (release, wait) = watch::channel(false);
                        schedule.stage(prepare.lanes, &prepare.tables, &physical, wait)?;
                        Some(release)
                    } else {
                        None
                    };
                    let capacity = shared_pool
                        .as_ref()
                        .context("missing transaction pool")?
                        .capacity();
                    let budget = schedule.width(capacity, config.sorter.memory_quota_bytes);
                    self.sessions.lock().unwrap().get_mut(&id).unwrap()
                        ["transaction_lane_budget"] = json!(budget);
                    // Poll the body while SQL runs so a truncated stream cancels
                    // outstanding DML, including a transaction blocked on a lock.
                    let authorize = async {
                        if let Some(release) = permit {
                            frames.next(0).await?;
                            frames.finish().await?;
                            release.send_replace(true);
                        }
                        Ok::<_, anyhow::Error>(())
                    };
                    tokio::try_join!(
                        authorize,
                        batch.transact_scheduled(
                            &mut down,
                            &mut control,
                            &mut pd,
                            &config,
                            schedule,
                            tables.clone()
                        )
                    )?;
                } else if ordered {
                    batch
                        .transact_ordered(&mut down, &mut control, &mut pd)
                        .await?;
                } else {
                    crate::sql_writer::transact(
                        &mut down,
                        &mut batch,
                        crate::sql_writer::Session {
                            child_hash: children.is_some().then_some(hash),
                            feed: &header.feed,
                            checkpoint: header.checkpoint,
                            end: Some(header.ts),
                        },
                        &mut control,
                        &mut pd,
                    )
                    .await?;
                }
                // Keep source frames until the SQL COMMIT is known durable.
                if !local {
                    pipeline.store.acknowledge(header.ts).await?;
                }
                authority.check().await?;
                control.sql_transport.close(&mut down).await?;
                if ordered {
                    let held = if native {
                        crate::catalog::native::release_lane(&mut down, &header.feed, &role)
                            .await?;
                        None
                    } else {
                        Some(crate::sql_session::retain(&mut down, &authority, &role).await?)
                    };
                    shared_pool
                        .context("ordered dispatcher has no SQL pool")?
                        .put_role(down, data_slot.unwrap(), held)
                        .await?;
                    // Only a fully committed, retired window is reusable.
                    // Cancellation or any error above drops its private sorter.
                    if !local {
                        pipeline.checkpoint = header.ts;
                        self.sql_pools
                            .put_ordered(work.parent, role.clone(), Box::new(pipeline));
                    }
                } else if let Some(pool) = shared_pool {
                    if native {
                        crate::catalog::native::release_lane(&mut down, &header.feed, &role)
                            .await?;
                    } else {
                        crate::sql_session::release(&mut down, &role).await?;
                    }
                    pool.put(down, data_slot.unwrap()).await?;
                } else {
                    down.close().await?;
                }
                return Ok(
                    json!({"revision":revision,"checkpoint":header.ts,"rows":count,"last_synced_tso":control.synced_ts}),
                );
            }
            let (checkpoint, schema): (u64, String) =
                sqlx::query_as("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&header.feed)
                    .fetch_one(&mut down)
                    .await?;
            let locked_at = started.elapsed();
            ensure!(
                serde_json::from_str::<Value>(&schema)? == serde_json::to_value(&header.catalog)?,
                "dispatcher catalog changed"
            );
            ensure!(
                checkpoint <= header.checkpoint,
                "dispatcher is behind a schema barrier"
            );
            authority.check().await?;
            control.sql_writer.child = true;
            crate::mq_stream::stream(
                &tables.iter().map(Arc::as_ref).collect::<Vec<_>>(),
                &jobs,
                &mut pipeline,
                header.checkpoint,
                header.ts,
                &mut control,
                &mut pd,
            )
            .await?;
            let published_at = started.elapsed();
            pipeline.store.acknowledge(header.ts).await?;
            if let Some(mq) = &control.mq {
                let names = crate::mq::checkpoint::names(
                    &tables.iter().map(Arc::as_ref).collect::<Vec<_>>(),
                );
                mq.resolved(header.ts, &names).await?;
            }
            let resolved_at = started.elapsed();
            authority.check().await?;
            log::info!("dispatcher committed feed={} revision={revision} checkpoint={} rows={count} session={connection}",header.feed,header.ts);
            let committed_at = started.elapsed();
            down.close().await?;
            log::debug!("dispatcher MQ timing feed={} revision={revision} rows={count} prepared_ms={} admitted_ms={} input_ms={} claimed_ms={} mq_ready_ms={} pd_ready_ms={} locked_ms={} published_ms={} resolved_ms={} committed_ms={} closed_ms={}", header.feed, prepared_at.as_millis(), admitted_at.as_millis(), received_at.as_millis(), claimed_at.as_millis(), mq_ready_at.as_millis(), pd_ready_at.as_millis(), locked_at.as_millis(), published_at.as_millis(), resolved_at.as_millis(), committed_at.as_millis(), started.elapsed().as_millis());
            Ok(
                json!({"revision":revision,"checkpoint":header.ts,"rows":count,"last_synced_tso":control.synced_ts}),
            )
        };
        let mut failed = self.failed.clone();
        let mut stopped = self.stopped.clone();
        let monitor = async {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                authority.check().await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let result = tokio::select! {biased;
            _=crate::presence::fenced(&mut failed)=>Err(anyhow::anyhow!("capture lost registration")),
            _=crate::presence::fenced(&mut stopped)=>Err(anyhow::anyhow!("capture stopping")),
            result=monitor=>{result?;anyhow::bail!("dispatcher monitor stopped")},
            result=run=>result,
        };
        drop(stop);
        if let Some(actor) = span_actor {
            let mut status = actor.lock().unwrap();
            if result.is_ok() {
                status["checkpoint"] =
                    json!(header.ts.max(status["checkpoint"].as_u64().unwrap_or(0)));
            }
            if !matches!(
                status["state"].as_str(),
                Some("fenced" | "closing" | "stopped")
            ) {
                status["state"] = json!("idle");
            }
            drop(status);
            if let (Some(id), Ok(reply), Operation::Span { block: None, .. }) =
                (delivery, &result, &header.operation)
            {
                // Publish only after the terminal frame, COMMIT, sorter acknowledgement
                // and lane release. A replacement actor never inherits the receipt.
                let mut registry = self.span_actors.lock().unwrap();
                if let Some(current) = registry.actors.get_mut(&role) {
                    if current.revision == revision && Arc::ptr_eq(&current.status, &actor) {
                        current.receipt = Some(receipt::Receipt::new(id, reply));
                    }
                }
            }
        }
        result
    }
}
fn set_actor_state(actor: &Arc<Mutex<Value>>, state: &str) {
    let mut actor = actor.lock().unwrap();
    if !matches!(actor["state"].as_str(), Some("closing" | "stopped")) {
        actor["state"] = json!(state);
    }
}
fn ensure_delivering(actor: Option<&Arc<Mutex<Value>>>) -> Result<()> {
    if actor.is_some_and(|actor| {
        let status = actor.lock().unwrap();
        status.get("merge").is_some()
            || status.get("schema").is_some()
            || matches!(status["state"].as_str(), Some("closing" | "stopped"))
    }) {
        return Err(crate::presence::AssignmentChanged.into());
    }
    Ok(())
}
#[derive(Debug)]
pub(crate) struct RemoteFatal {
    pub(crate) code: String,
    message: String,
}
impl std::fmt::Display for RemoteFatal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for RemoteFatal {}

pub(crate) fn failure_value(error: &anyhow::Error) -> Value {
    let fatal = error.is::<crate::ddl::Fatal>()
        || crate::sql_timeout::terminal(error)
        || error.is::<crate::span_sink::NotSplittable>()
        || error.is::<RemoteFatal>();
    json!({"fatal":fatal,"code":crate::server::running_error_code(error),"error":format!("{error:#}")})
}
fn failure_response(error: anyhow::Error) -> Response {
    (
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        Json(failure_value(&error)),
    )
        .into_response()
}
pub(crate) fn remote_error(value: &Value) -> anyhow::Error {
    if value["fatal"] == true {
        let message = value["error"]
            .as_str()
            .unwrap_or("remote dispatcher failed")
            .to_owned();
        if let Some(code) = value["code"].as_str().filter(|code| !code.is_empty()) {
            return RemoteFatal {
                code: code.into(),
                message,
            }
            .into();
        }
        // Older peers send only the fatal bit and message.
        return crate::ddl::Fatal(message).into();
    }
    anyhow::anyhow!("remote dispatcher failed: {}", value["error"])
}

async fn apply(
    State(service): State<Service>,
    headers: axum::http::HeaderMap,
    body: Body,
) -> Response {
    let delivery = headers
        .get(receipt::HEADER)
        .and_then(|v| uuid::Uuid::try_parse_ascii(v.as_bytes()).ok());
    match service.apply(body, delivery).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => failure_response(error),
    }
}
async fn list(State(service): State<Service>) -> Json<Value> {
    let mut actors = service.span_actors.lock().unwrap();
    actors.actors.retain(|_, actor| !actor.task.is_finished());
    let spans = actors
        .actors
        .values()
        .map(|a| a.status.lock().unwrap().clone())
        .collect::<Vec<_>>();
    Json(
        json!({"capture_id":service.registration.capture_id,"items":service.sessions.lock().unwrap().values().collect::<Vec<_>>(),"spans":spans,"operators":actors.journal.all(),"routing":actors.routing}),
    )
}

#[cfg(test)]
mod dml_preparation_test {
    use super::*;
    use sha2::Digest;
    use sqlx::Executor;

    async fn headers_for(
        config: &Config,
        feed: &str,
        catalog: &Catalog,
        jobs: &Table,
        ts: u64,
        routes: &[crate::span_sink::Route],
        control: &Control,
    ) -> Result<Vec<Header>> {
        let mut headers = Vec::new();
        for route in routes {
            let operation = Operation::Span {
                route: route.clone(),
                memory: 4096,
                block: None,
            };
            let (assigned, _) = assign(
                config,
                feed,
                route.table,
                &operation,
                control.replicating_ts,
                &control.table_replicating_ts,
                control.recovery.clone(),
            )
            .await?;
            headers.push(Header {
                ordered_digest: None,
                feed: feed.into(),
                revision: assigned.epoch,
                checkpoint: ts - 1,
                after: Some(ts - 1),
                ts,
                catalog: catalog.clone().into(),
                jobs: serde_json::from_str(&jobs.fingerprint)?,
                operation,
            });
        }
        Ok(headers)
    }

    fn clone_headers(headers: &[Header]) -> Result<Vec<Header>> {
        Ok(serde_json::from_slice(&serde_json::to_vec(headers)?)?)
    }

    #[tokio::test]
    #[ignore = "requires disposable real DML_PREP_TEST_PD/TARGET"]
    async fn concurrent_dml_preparation_budget_and_real_delivery() -> Result<()> {
        let commits = match std::env::var("DML_PREP_TEST_COMMITS").as_deref() {
            Ok("2") => 2,
            Ok("1") | Err(_) => 1,
            Ok(_) => anyhow::bail!("DML_PREP_TEST_COMMITS must be 1 or 2"),
        };
        use std::sync::atomic::Ordering;
        let target = std::env::var("DML_PREP_TEST_TARGET")?;
        let scope = format!("dml_prepare_{}", uuid::Uuid::new_v4().simple());
        let endpoint = std::env::var("DML_PREP_TEST_PD")?;
        let (failed, failed_rx) = watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("ddl-metadata-{}", uuid::Uuid::new_v4().simple()),
            "127.0.0.1:1",
            failed.clone(),
        )
        .await?;
        ensure!(presence.try_lead().await?, "test coordinator did not lead");
        let root = presence.authority().context("missing metadata owner")?;
        let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
        let feed = format!(
            "{source}:managed:{}:metadata",
            uuid::Uuid::new_v4().simple()
        );
        let parent = root
            .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
            .await?;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/preflight-catalog.json"
        ))?;
        let table = Table::from_value(&fixture["tables"][0], &scope, "metadata")?;
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let catalog: Catalog = serde_json::from_value(json!({"catalog_version":1,
        "filter":{"rules":["*.*"],"case_sensitive":false},"next_key":2,
        "tables":[{"key":1,"schema":schema}]}))?;
        let mut job_schema = fixture["tables"][0].clone();
        job_schema["id"] = json!(table.id + 1000);
        let jobs = Table::from_value(&job_schema, "mysql", "tidb_ddl_job")?;
        let mut bounds = table.spans()[0].clone();
        let mut boundaries = vec![bounds.0.clone()];
        for n in 1_u64..8 {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&((n * 1000) ^ (1 << 63)).to_be_bytes());
            boundaries.push(crate::codec::comparable(&key));
        }
        boundaries.push(std::mem::take(&mut bounds.1));
        ensure!(
            boundaries.windows(2).all(|pair| pair[0] < pair[1]),
            "invalid test ranges"
        );
        let mut plan = crate::source::layout::Plan::default();
        let replicas = boundaries
            .windows(2)
            .enumerate()
            .map(|(n, pair)| crate::source::layout::Replica {
                id: format!("part-{n}"),
                capture: root.capture_id.clone(),
                span: crate::source::Span {
                    table_id: table.physical[0],
                    start: pair[0].clone(),
                    end: pair[1].clone(),
                },
            })
            .collect::<Vec<_>>();
        let layout = crate::source::layout::Layout {
            physical: table.physical.clone(),
            spans: replicas.clone(),
        };
        layout.validate(&table)?;
        plan.tables.insert(table.id, layout);
        let layout_key = crate::source::layout::key(&feed);
        let layout_bytes = serde_json::to_vec(&plan)?;
        let layout_revision = parent
            .assign(&layout_key, layout_bytes.clone(), &root.capture_id)
            .await?
            .epoch;
        let catalog_key = crate::span_sink::catalog_key(&feed);
        let catalog_bytes = serde_json::to_vec(&catalog)?;
        let catalog_revision = parent
            .assign(
                &catalog_key,
                sha2::Sha256::digest(catalog_bytes).to_vec(),
                &root.capture_id,
            )
            .await?
            .epoch;
        parent
            .assign(&barrier(&feed), b"false".to_vec(), &root.capture_id)
            .await?;
        let routes = replicas
            .into_iter()
            .map(|replica| crate::span_sink::Route {
                table: table.id,
                replica: replica.id,
                span: replica.span,
                capture: replica.capture,
                layout_revision,
                catalog_revision,
                hint_revision: None,
            })
            .collect::<Vec<_>>();
        let mut config = Config::from_env()?;
        config.authority = Some(parent.clone());
        config.gc_revision = Some(parent.epoch);
        config.sql_progress = Some(crate::server::SqlProgress::for_test_feed(&feed));
        config.pd = endpoint;
        config.downstream = target.clone();
        config.span_sinks = true;
        config.mq = None;
        let (stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        let (stopped, stopped_rx) = watch::channel(false);
        let directory =
            std::env::temp_dir().join(format!("ddl-metadata-{}", uuid::Uuid::new_v4().simple()));
        let service = Service::new(
            config.clone(),
            root.clone(),
            source,
            directory,
            stopped_rx,
            failed_rx,
        );
        let ts = 200;
        let mut headers =
            headers_for(&config, &feed, &catalog, &jobs, ts, &routes, &control).await?;
        for header in &mut headers {
            header.checkpoint = 100;
            header.after = Some(100);
        }
        let epochs = headers.iter().map(|h| h.revision).collect::<BTreeSet<_>>();
        ensure!(epochs.len() == 8, "DML metadata lost distinct epochs");
        let mut baseline_samples = Vec::new();
        let mut cohort_samples = Vec::new();
        // Each sample contains 25 groups of the same eight live work records.
        // The serial loop is between groups; all eight individual calls run concurrently.
        for sample in 0..6 {
            let order = if sample % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            };
            for cohort in order {
                let started = std::time::Instant::now();
                for _ in 0..25 {
                    let members = if cohort {
                        service
                            .prepare_span_cohort(clone_headers(&headers)?)
                            .await
                            .context("prepare DML cohort")?
                    } else {
                        let mut tasks = tokio::task::JoinSet::new();
                        for header in clone_headers(&headers)? {
                            let service = service.clone();
                            tasks.spawn(async move {
                                service.prepare(header).await.context("prepare DML member")
                            });
                        }
                        let mut members = Vec::new();
                        while let Some(result) = tasks.join_next().await {
                            members.push(result??);
                        }
                        members
                    };
                    ensure!(
                        members.iter().map(|m| m.revision).collect::<BTreeSet<_>>() == epochs,
                        "DML prepare changed independent assignments"
                    );
                }
                let elapsed = started.elapsed().as_secs_f64();
                if sample != 0 {
                    if cohort {
                        cohort_samples.push(elapsed);
                    } else {
                        baseline_samples.push(elapsed);
                    }
                }
            }
        }
        let mut observer = crate::sql_sink::connect(&target).await?;
        crate::worker::metadata(&mut observer).await?;
        observer
            .execute(format!("CREATE DATABASE {}", crate::codec::quote(&scope)).as_str())
            .await?;
        observer.execute(table.create_sql(0)?.as_str()).await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,100,?)")
            .bind(&feed)
            .bind(serde_json::to_string(&catalog)?)
            .execute(&mut observer)
            .await?;
        let mut full_samples = Vec::new();
        let mut expected = Vec::<i64>::new();
        let mut duplicate_body = None;
        let mut covered_body = None;
        let mut expected_raw_bytes = 0;
        crate::sql_writer::RANGE_SIZE_SCANS.store(0, Ordering::Relaxed);
        crate::sql_transport::RANGE_RAW_BYTES.store(0, Ordering::Relaxed);
        for sample in 0_u64..6 {
            let end = ts + (sample + 1) * commits - 1;
            let mut tasks = tokio::task::JoinSet::new();
            let started = std::time::Instant::now();
            for (index, mut header) in clone_headers(&headers)?.into_iter().enumerate() {
                header.ts = end;
                if sample > 0 {
                    header.after = Some(end - commits);
                }
                let mut rows = Vec::new();
                for ordinal in 0..commits {
                    let handle = index as u64 * 1000 + sample * commits + ordinal + 1;
                    expected.push(handle as i64);
                    let mut key = table.prefix.clone();
                    key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
                    let commit_ts = end - (commits - ordinal - 1);
                    let row = crate::cdcpb::event::Row {
                        key,
                        value: vec![128, 0, 0, 0, 0, 0],
                        start_ts: commit_ts - 1,
                        commit_ts,
                        r#type: crate::cdcpb::event::LogType::Committed as i32,
                        op_type: 1,
                        ..Default::default()
                    };
                    ensure!(
                        table.decode(&row.value, table.handle(&row.key)?)?
                            == vec![handle.to_string()],
                        "bad fixture row"
                    );
                    expected_raw_bytes += 40 + row.key.len() as u64 + row.value.len() as u64;
                    rows.push(row);
                }
                let entries = crate::cdcpb::event::Entries { entries: rows }.encode_to_vec();
                let encode = |header: &Header| -> Result<Vec<u8>> {
                    let mut bytes = Vec::new();
                    for frame in [serde_json::to_vec(header)?.as_slice(), &entries, &[]] {
                        bytes.extend_from_slice(&(frame.len() as u32).to_be_bytes());
                        bytes.extend_from_slice(frame);
                    }
                    Ok(bytes)
                };
                let bytes = encode(&header)?;
                if sample == 5 && index == 0 {
                    duplicate_body = Some(bytes.clone());
                    // The same rows are invalid after their prefix was acknowledged.
                    header.after = Some(end);
                    header.ts = end + 1;
                    covered_body = Some(encode(&header)?);
                }
                let service = service.clone();
                tasks.spawn(async move {
                    service
                        .apply(Body::from(bytes), None)
                        .await
                        .context("apply nonempty DML")
                });
            }
            let mut received = BTreeSet::new();
            while let Some(result) = tasks.join_next().await {
                let value = result??;
                ensure!(
                    value["checkpoint"] == end
                        && value["rows"] == commits
                        && value["bytes"].as_u64().is_some_and(|n| n > 0),
                    "wrong nonempty DML acknowledgement"
                );
                received.insert(value["revision"].as_u64().context("missing DML revision")?);
            }
            let elapsed = started.elapsed().as_secs_f64();
            ensure!(received == epochs, "DML acknowledgements changed epochs");
            if sample != 0 {
                full_samples.push(elapsed);
            }
            let actual: Vec<i64> = sqlx::query_scalar(&format!(
                "SELECT id FROM {} ORDER BY id",
                table.target_qualified()
            ))
            .fetch_all(&mut observer)
            .await?;
            expected.sort_unstable();
            ensure!(actual == expected, "actual DML row values differ");
            let spans: Vec<u64> = sqlx::query_scalar(
                "SELECT ts FROM tidb_cdc.span_checkpoints WHERE feed=? ORDER BY span",
            )
            .bind(&feed)
            .fetch_all(&mut observer)
            .await?;
            // Each revision acknowledged exactly `end` above. New deliveries
            // must not create legacy SQL range cursors.
            ensure!(spans.is_empty(), "post-flush DML wrote SQL range cursors");
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut observer)
                    .await?;
            ensure!(
                checkpoint == 100,
                "range delivery advanced global checkpoint"
            );
        }
        let sizing_scans = crate::sql_writer::RANGE_SIZE_SCANS.load(Ordering::Relaxed);
        let raw_bytes = crate::sql_transport::RANGE_RAW_BYTES.load(Ordering::Relaxed);
        ensure!(
            raw_bytes == expected_raw_bytes,
            "incorrect raw range bytes: {raw_bytes} instead of {expected_raw_bytes}"
        );
        let duplicate_point = "ticdc-rs/sql/MySQLDuplicateEntryError";
        crate::failpoints::enable(duplicate_point, "1*return(true)").await?;
        let covered = service
            .apply(
                Body::from(covered_body.context("missing covered body")?),
                None,
            )
            .await;
        let injection_preserved = crate::failpoints::active(duplicate_point).await;
        crate::failpoints::disable(duplicate_point).await?;
        ensure!(
            covered
                .unwrap_err()
                .to_string()
                .contains("invalid dispatcher row or order"),
            "dispatcher accepted rows at or below its acknowledged prefix"
        );
        ensure!(
            injection_preserved == cfg!(feature = "failpoints"),
            "rejected span rows consumed a DML injection"
        );
        // A lost reply can instead cause a retry with the original prefix.
        // It must acknowledge the same end and preserve the exact rows.
        let delivery = uuid::Uuid::new_v4();
        let replayed = service
            .apply(
                Body::from(duplicate_body.context("missing replay body")?),
                Some(delivery),
            )
            .await?;
        ensure!(
            replayed["checkpoint"] == ts + 6 * commits - 1 && replayed["rows"] == commits,
            "span replay acknowledged a different prefix"
        );
        let replay_rows: Vec<i64> = sqlx::query_scalar(&format!(
            "SELECT id FROM {} ORDER BY id",
            table.target_qualified()
        ))
        .fetch_all(&mut observer)
        .await?;
        ensure!(
            replay_rows == expected,
            "span replay changed committed rows"
        );
        let members = service
            .prepare_span_cohort(clone_headers(&headers)?)
            .await
            .context("prepare DML cohort")?;
        // A lost reply may be queried without executing DML a second time.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let peer = Target {
            address: listener.local_addr()?.to_string(),
            capture: root.local_capture_id.clone(),
        };
        let router = service.clone().router();
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let client = http_client(&config.tls)?;
        let mut written = clone_headers(&headers)?.remove(0);
        written.ts = ts + 6 * commits - 1;
        let assigned = &members[0].authority;
        let confirmed = receipt::recover(&client, assigned, &peer, &written, delivery).await?;
        ensure!(
            confirmed == replayed,
            "span receipt changed the SQL response"
        );
        let unknown =
            receipt::recover(&client, assigned, &peer, &written, uuid::Uuid::new_v4()).await;
        ensure!(
            unknown.unwrap_err().is::<crate::messaging::LostReply>(),
            "another write reused a span receipt"
        );
        // Hold the same lane past one GET_LOCK interval. The waiter must
        // recheck its assignment and acquire it only after release.
        let role = &members[0].role;
        let mut waiter = crate::sql_sink::connect(&target).await?;
        observer.execute("SET SESSION wait_timeout=600").await?;
        waiter.execute("SET SESSION wait_timeout=37").await?;
        crate::catalog::native::claim_lane(&mut observer, assigned, &feed, role, None).await?;
        let timeout = "SELECT CAST(@@SESSION.wait_timeout AS UNSIGNED)";
        assert_eq!(
            sqlx::query_scalar::<_, u64>(timeout)
                .fetch_one(&mut observer)
                .await?,
            crate::catalog::native::LOCK_IDLE_LIMIT.as_secs()
        );
        let wait = crate::catalog::native::claim_lane(&mut waiter, assigned, &feed, role, None);
        let release = async {
            tokio::time::sleep(Duration::from_millis(5300)).await;
            crate::catalog::native::release_lane(&mut observer, &feed, role).await
        };
        tokio::try_join!(wait, release)?;
        assert_eq!(
            sqlx::query_scalar::<_, u64>(timeout)
                .fetch_one(&mut waiter)
                .await?,
            37
        );
        crate::catalog::native::release_lane(&mut waiter, &feed, role).await?;
        waiter.close().await?;
        let changed_role = members[1].role.clone();
        parent
            .assign(
                &changed_role,
                b"{\"replaced\":true}".to_vec(),
                &root.capture_id,
            )
            .await?;
        members[0].authority.check().await?;
        ensure!(
            members[1].authority.check().await.is_err(),
            "stale DML sibling admitted"
        );
        ensure!(
            service
                .prepare_span_cohort(clone_headers(&headers)?)
                .await
                .is_err(),
            "cohort reused stale observations"
        );
        service.prepare(clone_headers(&headers)?.remove(0)).await?;
        parent
            .assign(
                &members[0].role,
                b"{\"replaced\":true}".to_vec(),
                &root.capture_id,
            )
            .await?;
        ensure!(
            receipt::recover(&client, assigned, &peer, &written, delivery)
                .await
                .is_err(),
            "a lost assignment confirmed stale DML"
        );
        server.abort();
        let _ = server.await;
        let scope_for_output = scope.clone();
        observer
            .execute(format!("DROP DATABASE {}", crate::codec::quote(&scope)).as_str())
            .await?;
        observer.close().await?;
        stopped.send_replace(true);
        stop.send_replace(true);
        service.wait_closed().await?;
        presence.close().await;
        println!(
            "DML_PREP_BUDGET {}",
            json!({"completed":true,"members":8,"measured_samples":5,
        "groups_per_metadata_sample":25,"concurrent_prepare_seconds":baseline_samples,
        "cohort_prepare_seconds":cohort_samples,"full_nonempty_group_seconds":full_samples,
        "real_rows":expected.len(),"commits_per_request":commits,"standalone_sizing_scans":sizing_scans,
        "raw_range_bytes":raw_bytes,"rows_exact":true,"covered_rows_rejected":true,"acknowledged_replay_preserved_injection":injection_preserved,"range_checkpoints_exact":true,"global_checkpoint_unchanged":true,
        "independent_epochs":true,"stale_sibling_rejected":true,"healthy_sibling_live":true,"scope":scope_for_output,
        "measurement_scope":"Fresh real etcd preparation in eight concurrent individual requests versus existing cohort helper; full baseline uses the real Service::apply with controlled committed rows and real SQL/PD. No candidate DML wire path or TiKV network producer."})
        );
        Ok(())
    }
}

#[cfg(test)]
mod parallel_target_tests {
    use super::*;
    use crate::presence::Presence;
    use tokio::sync::watch;

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn low_latency_span_rechecks_routing_and_rebinds_changed_start() -> Result<()> {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD")?;
        let cluster = format!("span-test-{}", uuid::Uuid::new_v4());
        let mut owner =
            Presence::register(&endpoint, &cluster, "127.0.0.1:1", watch::channel(false).0).await?;
        assert!(owner.try_lead().await?);
        let root = owner.authority().unwrap();
        let mut config = Config::from_env()?;
        config.pd = endpoint;
        let feed = format!(
            "{}:managed:controller:span",
            config.connect_pd().await?.cluster_id
        );
        config.authority = Some(
            root.assign(&feed, b"maintainer".to_vec(), &owner.capture_id)
                .await?,
        );
        let operation = Operation::Span {
            route: crate::span_sink::Route {
                table: 114,
                replica: "replica".into(),
                span: crate::source::Span {
                    table_id: 114,
                    start: vec![1],
                    end: vec![2],
                },
                capture: owner.capture_id.clone(),
                layout_revision: 0,
                catalog_revision: 0,
                hint_revision: Some(0),
            },
            memory: 4096,
            block: None,
        };
        let (_stop, mut control) = Control::new(config.upstream.clone());
        control.span_assignments = Some(Arc::default());
        let first = delivery_assignment(&config, &feed, 114, &operation, &control)
            .await?
            .0;
        let next = delivery_assignment(&config, &feed, 114, &operation, &control)
            .await?
            .0;
        assert_eq!(first.epoch, next.epoch);
        control.table_replicating_ts.insert(114, 100);
        let changed = delivery_assignment(&config, &feed, 114, &operation, &control)
            .await?
            .0;
        assert!(changed.epoch > first.epoch);
        assert!(first.check().await.is_err());
        root.assign(&barrier(&feed), b"true".to_vec(), &owner.capture_id)
            .await?;
        assert!(
            delivery_assignment(&config, &feed, 114, &operation, &control)
                .await
                .is_err()
        );
        config.authority.as_ref().unwrap().check().await?;
        owner.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_parallel_target_uses_drain_admission_and_reconfigures_stale_cache() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("parallel-drain-test-{}", uuid::Uuid::new_v4());
        let mut owner =
            Presence::register(&endpoint, &cluster, "127.0.0.1:1", watch::channel(false).0)
                .await
                .unwrap();
        let mut worker =
            Presence::register(&endpoint, &cluster, "127.0.0.1:2", watch::channel(false).0)
                .await
                .unwrap();
        assert!(owner.try_lead().await.unwrap());
        let root = owner.authority().unwrap();
        let mut config = Config::from_env().unwrap();
        config.pd = endpoint;
        let source = config.connect_pd().await.unwrap().cluster_id;
        let feed = format!("{source}:managed:controller:parallel");
        config.authority = Some(
            root.assign(&feed, b"maintainer".to_vec(), &owner.capture_id)
                .await
                .unwrap(),
        );
        let hint_key = hint(&feed, 114);
        let hinted = root
            .assign(
                &hint_key,
                serde_json::to_vec(&Target {
                    capture: worker.capture_id.clone(),
                    address: "127.0.0.1:2".into(),
                })
                .unwrap(),
                &worker.capture_id,
            )
            .await
            .unwrap();
        let select = schedulable_target(&root, source, &feed, 114).await.unwrap();
        assert_eq!(select.0.capture, worker.capture_id);
        assert_eq!(select.1, hinted.epoch);
        let operation = |capture: &str| Operation::Parallel {
            writer: 1,
            commits: vec![10],
            target: capture.into(),
            cache: 1,
            memory: 1 << 20,
        };
        let old = assign(
            &config,
            &feed,
            114,
            &operation(&worker.capture_id),
            10,
            &BTreeMap::new(),
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(old.1.capture, worker.capture_id);
        root.begin_drain(source, &worker.capture_id).await.unwrap();
        let fresh = schedulable_target(&root, source, &feed, 114).await.unwrap();
        assert_eq!(fresh.0.capture, owner.capture_id);
        assert_eq!(fresh.1, hinted.epoch);
        // Raw membership still observes the old hinted actor and another source
        // still permits this capture. Neither lookup may become a global filter.
        assert_eq!(
            target(&root, &feed, 114).await.unwrap().0.capture,
            worker.capture_id
        );
        assert_eq!(
            schedulable_target(&root, source + 1, &feed, 114)
                .await
                .unwrap()
                .0
                .capture,
            worker.capture_id
        );
        old.0.check().await.unwrap();
        let stale = assign(
            &config,
            &feed,
            114,
            &operation(&worker.capture_id),
            10,
            &BTreeMap::new(),
            Default::default(),
        )
        .await
        .err()
        .unwrap();
        assert!(
            stale.is::<crate::source::remote::Reconfigure>(),
            "{stale:#}"
        );
        old.0.check().await.unwrap();
        config.authority.as_ref().unwrap().check().await.unwrap();
        let next = assign(
            &config,
            &feed,
            114,
            &operation(&fresh.0.capture),
            10,
            &BTreeMap::new(),
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(next.1.capture, owner.capture_id);
        next.0.check().await.unwrap();
        root.assign(
            &hint_key,
            serde_json::to_vec(&Target {
                capture: owner.capture_id.clone(),
                address: "127.0.0.1:1".into(),
            })
            .unwrap(),
            &owner.capture_id,
        )
        .await
        .unwrap();
        assert!(
            next.0.check().await.is_err(),
            "later manual hint must fence the old selection"
        );
        root.check().await.unwrap();
        // A retired maintainer must report its ownership loss, not hide it as a
        // recoverable routing change.
        root.assign(&feed, b"replacement".to_vec(), &owner.capture_id)
            .await
            .unwrap();
        let retired = assign(
            &config,
            &feed,
            114,
            &operation(&worker.capture_id),
            10,
            &BTreeMap::new(),
            Default::default(),
        )
        .await
        .err()
        .unwrap();
        assert!(!retired.is::<crate::source::remote::Reconfigure>());
        worker.close().await;
        owner.close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn scoped_work(scope: Option<crate::source::KeyspaceIdentity>, feed: &str) -> Work {
        serde_json::from_value(json!({"feed":feed,"parent":50,"keyspace":scope,
            "coordinator":"owner","coordinator_epoch":20,"target":{"capture":"capture","address":"127.0.0.1:8300"},
            "source":7,"downstream":"mysql://root@127.0.0.1:3306","upstream":"mysql://root@127.0.0.1:4000",
            "sorter":crate::sorter::Spec::default(),"integrity":crate::integrity::Spec::default(),"checkpoint_override":false})).unwrap()
    }
    #[test]
    fn native_sql_assignments_preserve_latency_mode_and_default_old_descriptors_to_throughput() {
        let mut work = scoped_work(None, "7:managed:controller:latency");
        let mut config = Config::from_env().unwrap();
        let old = json!({"name":"old","identity":"key"});
        let mut fast = old.clone();
        fast["low_latency"] = json!(true);
        for value in [fast, old] {
            work.native_progress = Some(serde_json::from_value(value.clone()).unwrap());
            let wire = serde_json::to_value(&work).unwrap();
            assert_eq!(wire["native_progress"], value);
            let restored: Work = serde_json::from_value(wire).unwrap();
            restored.configure(&mut config);
            assert_eq!(config.low_latency, value["low_latency"] == true);
        }
    }

    #[test]
    fn native_collector_overrides_survive_dispatcher_wire_and_control_reconfiguration() {
        let mut work = scoped_work(None, "7:managed:controller:batch");
        let original = serde_json::to_value(&work).unwrap();
        assert!(original.get("collector_batch").is_none());
        for spec in [
            crate::source::collector_batch::Spec {
                count: Some(0),
                bytes: Some(0),
            },
            crate::source::collector_batch::Spec {
                count: Some(3),
                bytes: None,
            },
            crate::source::collector_batch::Spec {
                count: None,
                bytes: Some(4096),
            },
        ] {
            work.collector_batch = Some(spec);
            let restored: Work =
                serde_json::from_slice(&serde_json::to_vec(&work).unwrap()).unwrap();
            restored.verify_scope().unwrap();
            let mut config = Config::from_env().unwrap();
            restored.configure(&mut config);
            let (_, mut control) = crate::worker::Control::new(config.upstream.clone());
            control.configure(&config);
            assert_eq!(control.collector_batch, Some(spec));
            let child = control.fork(&config, 1 << 20);
            assert_eq!(child.collector_batch, Some(spec));
            work.collector_batch = None;
            work.configure(&mut config);
            control.configure(&config);
            assert_eq!(control.collector_batch, None);
            assert_eq!(serde_json::to_value(&work).unwrap(), original);
        }
        work.collector_batch = Some(crate::source::collector_batch::Spec {
            count: Some(8193),
            bytes: None,
        });
        assert!(work.verify_scope().is_err());
    }
    #[test]
    fn scoped_work_keeps_wire_identity_through_receiver_and_control_projection() {
        for (name, id) in [("keyspace1", 1), ("SYSTEM", 16777214)] {
            let scope = crate::source::KeyspaceIdentity {
                name: name.into(),
                id,
            };
            let work = scoped_work(
                Some(scope.clone()),
                &format!("7:managed:controller:keyspace:{id}:same"),
            );
            let work: Work = serde_json::from_slice(&serde_json::to_vec(&work).unwrap()).unwrap();
            let mut config = Config::from_env().unwrap();
            config.keyspace = Some(crate::source::KeyspaceIdentity {
                name: "stale".into(),
                id: 77,
            });
            work.configure(&mut config);
            assert_eq!(config.keyspace, Some(scope.clone()));
            let (_stop, mut control) = Control::new(config.upstream.clone());
            control.configure(&config);
            assert_eq!(control.source_binding.scope, Some(scope));
            assert_eq!(
                crate::ddl_ts::managed_changefeed(
                    &work.feed,
                    control.source_binding.scope.as_ref()
                )
                .unwrap(),
                Some(format!("{name}/same"))
            );
        }
        let work = scoped_work(None, "7:managed:controller:same");
        assert!(serde_json::to_value(&work)
            .unwrap()
            .get("keyspace")
            .is_none());
        let mut config = Config::from_env().unwrap();
        config.keyspace = Some(crate::source::KeyspaceIdentity {
            name: "stale".into(),
            id: 77,
        });
        work.configure(&mut config);
        assert!(config.keyspace.is_none());
    }
    #[test]
    fn scoped_work_rejects_missing_or_changed_scope_before_sink_preparation() {
        let scope = crate::source::KeyspaceIdentity {
            name: "keyspace1".into(),
            id: 1,
        };
        scoped_work(Some(scope.clone()), "7:managed:controller:keyspace:1:same")
            .verify_scope()
            .unwrap();
        scoped_work(None, "7:managed:controller:same")
            .verify_scope()
            .unwrap();
        for work in [
            scoped_work(None, "7:managed:controller:keyspace:1:same"),
            scoped_work(Some(scope.clone()), "7:managed:controller:keyspace:2:same"),
            scoped_work(Some(scope.clone()), "7:managed:controller:same"),
            scoped_work(
                Some(crate::source::KeyspaceIdentity {
                    name: "../bad".into(),
                    id: 1,
                }),
                "7:managed:controller:keyspace:1:same",
            ),
        ] {
            assert!(work.verify_scope().is_err());
        }
    }
    #[test]
    fn routing_freeze_rejects_delayed_create_after_thaw_and_parent_failover() {
        let frozen = RoutingFence {
            parent: 10,
            revision: 20,
            frozen: true,
        };
        assert!(frozen
            .check(10, 19)
            .unwrap_err()
            .is::<crate::presence::AssignmentChanged>());
        assert!(frozen.check(10, 20).is_err());
        // A delivery assignment already validated against a later canonical
        // thaw can arrive before that bootstrap broadcast reaches this node.
        frozen.check(10, 21).unwrap();
        let thawed = RoutingFence {
            parent: 10,
            revision: 21,
            frozen: false,
        };
        assert!(thawed.check(10, 20).is_err());
        thawed.check(10, 21).unwrap();
        let adopted = RoutingFence {
            parent: 30,
            revision: 40,
            frozen: true,
        };
        assert!(adopted.check(10, 41).is_err());
        assert!(adopted.check(30, 40).is_err());
        adopted.check(30, 41).unwrap();
        // A fresh parent can recreate a missing barrier at revision zero.
        adopted.check(50, 0).unwrap();
    }
    #[test]
    fn bootstrap_epochs_fence_old_control_without_retiring_an_unrelated_feed() {
        let mut epochs = MaintainerEpochs::default();
        epochs.accept("feed-a", 10).unwrap();
        epochs.accept("feed-a", 10).unwrap();
        epochs.accept("feed-a", 20).unwrap();
        assert!(epochs
            .check("feed-a", 19)
            .unwrap_err()
            .is::<crate::presence::AssignmentChanged>());
        assert!(epochs.accept("feed-a", 19).is_err());
        epochs.check("feed-a", 20).unwrap();
        epochs.check("feed-b", 1).unwrap();
        epochs.accept("feed-b", 1).unwrap();
        assert!(epochs.accept("feed-b", 0).is_err());
        assert!(epochs.accept("feed-b", u64::MAX).is_err());
        epochs.check("feed-a", 20).unwrap();
    }
    fn input(
        parts: Vec<Vec<u8>>,
    ) -> impl Stream<Item = std::result::Result<Bytes, std::io::Error>> + Unpin {
        tokio_stream::iter(parts.into_iter().map(|bytes| Ok(bytes.into())))
    }
    #[tokio::test]
    async fn received_sorter_order_accepts_mixed_events_and_rejects_duplicates_and_reordering() {
        use crate::cdcpb::event::Row;
        let root = std::env::temp_dir().join(format!("ticdc-dispatcher-{}", uuid::Uuid::new_v4()));
        let mut sender = crate::sorter::Store::open(
            &root,
            "sender",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        let mut receiver = crate::sorter::Store::open(
            &root,
            "receiver",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        if crate::sorter::SORTER_TXN {
            sender.use_transaction_order().unwrap();
            receiver.use_transaction_order().unwrap();
        }
        let row = |table: u64, key: u8, start, commit, kind| {
            let mut record = b"t".to_vec();
            record.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
            record.extend_from_slice(b"_r");
            record.push(key);
            Row {
                key: record,
                start_ts: start,
                commit_ts: commit,
                op_type: if kind == b'D' { 2 } else { 1 },
                old_value: if kind == b'I' { vec![] } else { vec![1] },
                value: if kind == b'D' { vec![] } else { vec![2] },
                r#type: crate::cdcpb::event::LogType::Committed as i32,
                ..Default::default()
            }
        };
        // The actual sorter must put start TSO before event type, and D/U/I
        // before record key. Insert in a deliberately different order.
        for event in [
            row(2, 0, 8, 20, b'I'),
            row(1, 1, 10, 20, b'I'),
            row(1, 2, 10, 20, b'U'),
            row(1, 3, 10, 20, b'D'),
            row(1, 7, 9, 20, b'I'),
        ] {
            sender.committed(&event).await.unwrap();
        }
        let rows = sender.batch(20, &[], None).await.unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| *r.key.last().unwrap())
                .collect::<Vec<_>>(),
            if crate::sorter::SORTER_TXN {
                vec![0, 7, 3, 2, 1]
            } else {
                vec![7, 3, 2, 1, 0]
            }
        );
        let mut after = ReceiveOrder {
            commit: 19,
            ..Default::default()
        };
        // Keep the same cursor across frame boundaries, as the real receiver.
        for frame in rows.chunks(2) {
            for event in frame {
                receive_order(event, &mut after).unwrap();
                receiver.received(event).await.unwrap();
            }
        }
        assert_eq!(receiver.transaction_size(20).await.unwrap().0, 5);
        assert!(receive_order(&rows[4], &mut after).is_err());
        assert!(receive_order(&rows[2], &mut after).is_err());
        // A changed start TSO could sort after an earlier encoding of the
        // same record. The receive store must reject that duplicate as well.
        let changed = row(2, 0, 11, 20, b'I');
        receive_order(&changed, &mut after).unwrap();
        assert!(receiver.received(&changed).await.is_err());
        let next = row(1, 0, 10, 21, b'D');
        receive_order(&next, &mut after).unwrap();
        receiver.received(&next).await.unwrap();
        let mut reordered = ReceiveOrder {
            commit: 19,
            ..Default::default()
        };
        receive_order(&rows[2], &mut reordered).unwrap();
        assert!(receive_order(&rows[1], &mut reordered).is_err());
        drop(sender);
        drop(receiver);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn ordered_window_groups_complete_cross_table_commits_in_commit_order() -> Result<()> {
        let root = std::env::temp_dir().join(format!("ticdc-dispatcher-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "ordered",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await?;
        let catalog: Catalog = serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":false},
            "next_key":1,"tables":[]
        }))?;
        let mut config = Config::from_env()?;
        config.ordered_transactions = true;
        // Reverse arrival and start order. Only commit order controls dispatch.
        for (table, start_ts, commit_ts) in [(1u64, 5, 30), (2, 9, 20), (1, 9, 20)] {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r1");
            store
                .committed(&crate::cdcpb::event::Row {
                    key,
                    start_ts,
                    commit_ts,
                    ..Default::default()
                })
                .await?;
        }
        assert_eq!(store.first(19).await?, None);
        assert_eq!(store.first(40).await?, Some(20));
        assert_eq!(
            batch_end(&config, "feed", &catalog, None, 20, 40, &mut store).await?,
            30
        );
        assert_eq!(store.ordered_end(20, 29, None)?, 20);
        assert_eq!(store.next_stamp(20, 40).await?, Some(30));
        let mut rows = store.batch(20, &[], None).await?;
        assert_eq!(rows.len(), 2);
        assert_ne!(rows[0].key, rows[1].key);
        store.acknowledge(20).await?;
        assert_eq!(store.first(40).await?, Some(30));
        assert_eq!(
            batch_end(&config, "feed", &catalog, None, 30, 40, &mut store).await?,
            30
        );
        let mut conflicting = rows.pop().unwrap();
        conflicting.commit_ts = 30;
        store.committed(&conflicting).await?;
        let error = batch_end(&config, "feed", &catalog, None, 30, 40, &mut store)
            .await
            .unwrap_err();
        assert!(error.is::<crate::ddl::Fatal>());
        assert_eq!(store.first(40).await?, Some(30));
        drop(store);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn ordered_digest_requires_every_table_and_commit_even_with_a_valid_final_tso(
    ) -> Result<()> {
        let dir = std::env::temp_dir().join(format!("ticdc-ordered-{}", uuid::Uuid::new_v4()));
        let mut source = crate::sorter::Store::open(
            &dir,
            "source",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await?;
        let mut receiver = crate::sorter::Store::open(
            &dir,
            "receiver",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await?;
        let row = |table: u64, commit_ts: u64| {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r1");
            crate::cdcpb::event::Row {
                key,
                commit_ts,
                start_ts: commit_ts - 1,
                ..Default::default()
            }
        };
        let job = row(99, 20);
        let jobs = &job.key[..11];
        let rows = [row(1, 20), row(2, 20), row(1, 30), row(3, 40)];
        for event in rows.iter().rev() {
            source.committed(event).await?;
        }
        // Control rows and data outside the request are not transmitted.
        for extra in [job.clone(), row(1, 10), row(1, 41)] {
            source.committed(&extra).await?;
        }
        let catalog: Catalog = serde_json::from_value(json!({
            "catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":false},
            "next_key":1,"tables":[]
        }))?;
        let header = Header {
            feed: "feed".into(),
            revision: 1,
            checkpoint: 10,
            after: None,
            ts: 40,
            catalog: catalog.into(),
            jobs: Value::Null,
            ordered_digest: Some(source.ordered_digest(10, 40, jobs)?),
            operation: Operation::Transactions { writer: 0 },
        };
        let mut header: Header = serde_json::from_slice(&serde_json::to_vec(&header)?)?;
        for i in [0, 3, 1, 2] {
            receiver.received(&rows[i]).await?;
            if i == 3 || i == 1 {
                assert!(header.verify_ordered_rows(&mut receiver, jobs).is_err());
            }
        }
        header.verify_ordered_rows(&mut receiver, jobs)?;
        let mut changed = rows[2].clone();
        changed.start_ts -= 1;
        receiver.committed(&changed).await?;
        assert!(header.verify_ordered_rows(&mut receiver, jobs).is_err());
        header.ordered_digest = None;
        assert!(header.verify_ordered_rows(&mut receiver, jobs).is_err());
        drop((source, receiver));
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[tokio::test]
    async fn ordered_windows_stop_at_ddl_count_and_byte_limits() -> Result<()> {
        let dir = std::env::temp_dir().join(format!("ticdc-ordered-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &dir,
            "ordered",
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                ..Default::default()
            },
            Arc::default(),
        )
        .await?;
        let row = |id: u64, ts: u64| {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r1");
            crate::cdcpb::event::Row {
                key,
                commit_ts: ts,
                start_ts: ts - 1,
                ..Default::default()
            }
        };
        let limit = crate::sorter::ORDERED_COMMITS as u64;
        store.begin().await?;
        for ts in 10..=10 + limit {
            store.committed(&row(1, ts)).await?;
        }
        store.finish().await?;
        assert_eq!(store.ordered_end(10, 10 + limit, None)?, 9 + limit);

        let job = row(99, 12);
        store.committed(&job).await?;
        let jobs = Some(&job.key[..11]);
        assert_eq!(store.ordered_end(10, 20, jobs)?, 11);
        assert_eq!(store.ordered_end(12, 20, jobs)?, 12);

        // The second table pushes this transaction over budget. Neither
        // table can be included until the whole transaction leads a window.
        let mut large = row(2, 15);
        large.value = vec![42; store.spec.batch_bytes() + 1];
        store.committed(&large).await?;
        assert_eq!(store.ordered_end(13, 20, jobs)?, 14);
        assert_eq!(store.ordered_end(15, 20, jobs)?, 15);
        let mut conflict = row(2, 18);
        conflict.start_ts -= 1;
        store.committed(&conflict).await?;
        assert_eq!(store.ordered_end(16, 20, jobs)?, 17);
        assert!(store
            .ordered_end(18, 20, jobs)
            .unwrap_err()
            .is::<crate::ddl::Fatal>());
        drop(store);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }
    #[tokio::test]
    async fn coalescing_stops_before_a_foreign_table_or_ddl_and_keeps_shared_timestamps_whole() {
        let root = std::env::temp_dir().join(format!("ticdc-dispatcher-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "coalescing",
            crate::sorter::Spec::default(),
            Arc::default(),
        )
        .await
        .unwrap();
        let prefix = |id: u64| {
            let mut key = b"t".to_vec();
            key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            key.extend_from_slice(b"_r");
            key
        };
        for (ts, id) in [(10u64, 1u64), (20, 1), (20, 2), (30, 99)] {
            let mut key = prefix(id);
            key.extend_from_slice(&ts.to_be_bytes());
            store
                .committed(&crate::cdcpb::event::Row {
                    key,
                    commit_ts: ts,
                    start_ts: ts - 1,
                    r#type: crate::cdcpb::event::LogType::Committed as i32,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        assert_eq!(
            store.first_outside(10, 100, &[prefix(1)]).await.unwrap(),
            Some(20)
        );
        assert_eq!(
            store.first_outside(20, 100, &[prefix(1)]).await.unwrap(),
            Some(20)
        );
        assert_eq!(
            store
                .first_outside(10, 100, &[prefix(1), prefix(2)])
                .await
                .unwrap(),
            Some(30)
        );
        assert_eq!(
            store.first_outside(10, 19, &[prefix(1)]).await.unwrap(),
            None
        );
        assert_eq!(store.next_stamp(10, 100).await.unwrap(), Some(20));
        assert_eq!(store.next_stamp(10, 19).await.unwrap(), None);
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let mut first = Table::from_value(&fixture["table"], "test", "first").unwrap();
        first.physical = vec![1];
        let mut second = first.clone();
        second.physical = vec![2];
        assert_eq!(
            crate::sql_compaction::batch_end(&[&first, &second], 10, 100, &mut store)
                .await
                .unwrap(),
            29
        );
        assert_eq!(
            crate::sql_compaction::batch_end(&[&first, &second], 30, 100, &mut store)
                .await
                .unwrap(),
            30
        );
        assert_eq!(
            crate::sql_compaction::batch_end(&[&first], 10, 100, &mut store)
                .await
                .unwrap(),
            19
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn fragmented_and_coalesced_frames_require_a_terminal_frame_and_eof() {
        let mut bytes = encode(b"header").unwrap().to_vec();
        bytes.extend_from_slice(&encode(b"rows").unwrap());
        bytes.extend_from_slice(&encode(&[]).unwrap());
        let mut frames = Frames::new(input(bytes.chunks(3).map(|p| p.to_vec()).collect()));
        assert_eq!(frames.next(20).await.unwrap().as_ref(), b"header");
        assert_eq!(frames.next(20).await.unwrap().as_ref(), b"rows");
        assert!(frames.next(20).await.unwrap().is_empty());
        frames.finish().await.unwrap();
    }
    #[tokio::test]
    async fn frame_limit_excludes_coalesced_rows_after_a_split_payload() {
        let first = encode(b"header").unwrap();
        let mut tail = first[first.len() - 1..].to_vec();
        tail.extend_from_slice(&encode(&vec![7; 65536]).unwrap());
        tail.extend_from_slice(&encode(&[]).unwrap());
        let tail = Bytes::from(tail);
        let rows = tail.slice(5..5 + 65536);
        let parts = [first.slice(..first.len() - 1), Bytes::new(), tail];
        let mut frames = Frames::new(tokio_stream::iter(parts.map(Ok::<_, std::io::Error>)));

        assert_eq!(frames.next(6).await.unwrap().as_ref(), b"header");
        let frame = frames.next(rows.len()).await.unwrap();
        assert_eq!(frame, rows);
        // The next frame should still point into the original HTTP chunk.
        assert_eq!(frame.as_ptr(), rows.as_ptr());
        assert!(frames.next(0).await.unwrap().is_empty());
        frames.finish().await.unwrap();
    }
    #[tokio::test]
    async fn complete_rows_without_terminal_or_a_truncated_payload_cannot_finish() {
        let mut frames = Frames::new(input(vec![encode(b"rows").unwrap().to_vec()]));
        assert_eq!(frames.next(20).await.unwrap().as_ref(), b"rows");
        assert!(frames.next(20).await.is_err());
        let mut frames = Frames::new(input(vec![vec![0, 0, 0, 5, 1, 2]]));
        assert!(frames.next(20).await.is_err());
        let mut frames = Frames::new(input(vec![vec![0, 0]]));
        assert!(frames.next(20).await.is_err());
    }
    #[tokio::test]
    async fn oversize_and_trailing_frames_are_rejected_before_acknowledgement() {
        let mut frames = Frames::new(input(vec![vec![0, 0, 1, 0]]));
        assert!(frames.next(255).await.is_err());
        for parts in [vec![vec![0, 0, 0, 0, 1]], vec![vec![0, 0, 0, 0], vec![1]]] {
            let mut frames = Frames::new(input(parts));
            assert!(frames.next(20).await.unwrap().is_empty());
            assert!(frames.finish().await.is_err());
        }
    }

    #[test]
    fn default_placement_spreads_regular_table_ids_across_captures() {
        let targets = [114, 116, 118, 120]
            .map(|table| placement_index(table, 2))
            .into_iter()
            .collect::<BTreeSet<_>>();
        assert_eq!(targets.len(), 2);
        for captures in [1, 2, 3, 4, 8] {
            for stride in [1, 2, 16, 256] {
                let mut counts = vec![0; captures];
                for i in 0..1024 {
                    counts[placement_index(100 + i * stride, captures)] += 1;
                }
                assert!(counts.iter().all(|count| *count > 0));
                assert!(counts.iter().max().unwrap() - counts.iter().min().unwrap() < 128);
            }
        }
        let captures = vec![
            ("a".into(), "fresh-a".into()),
            ("b".into(), "fresh-b".into()),
        ];
        let preferred = (
            serde_json::to_vec(&Target {
                capture: "b".into(),
                address: "old-address".into(),
            })
            .unwrap(),
            17,
        );
        let selected = select_target(&captures, 114, Some(&preferred)).unwrap();
        assert_eq!(
            (
                selected.0.capture.as_str(),
                selected.0.address.as_str(),
                selected.1
            ),
            ("b", "fresh-b", 17)
        );
        let departed = (
            serde_json::to_vec(&Target {
                capture: "departed".into(),
                address: "old-address".into(),
            })
            .unwrap(),
            18,
        );
        let fallback = select_target(&captures, 114, Some(&departed)).unwrap();
        let default = select_target(&captures, 114, None).unwrap();
        assert_eq!(
            (fallback.0.capture, fallback.0.address),
            (default.0.capture, default.0.address)
        );
        assert_eq!(fallback.1, 18);
        assert_eq!(default.1, 0);
        assert!(select_target(&captures, 114, Some(&(b"invalid".to_vec(), 19))).is_err());
        assert!(select_target(&[], 114, None).is_err());
        assert!(select_target(&captures, 0, None).is_err());
    }

    #[test]
    fn range_replication_starts_preserve_safe_mode_and_full_ddl_context() {
        let route = crate::span_sink::Route {
            table: 12,
            replica: "partition-range".into(),
            span: crate::source::Span {
                table_id: 34,
                start: vec![1],
                end: vec![2],
            },
            capture: "capture".into(),
            layout_revision: 7,
            catalog_revision: 8,
            hint_revision: None,
        };
        let rows = Operation::Span {
            route: route.clone(),
            memory: 4096,
            block: None,
        };
        let mut starts = BTreeMap::from([(12, 100), (34, 200), (56, 300)]);
        let own = rows.replication_starts(&starts);
        let mut writer = crate::sql_writer::Writer::default();
        for forced in [false, true] {
            for commit in [89, 90, 99, 100, 101, 199, 200, 201] {
                assert_eq!(
                    writer.safe(forced, commit, own.get(&12).copied().unwrap_or(90)),
                    writer.safe(forced, commit, starts.get(&12).copied().unwrap_or(90))
                );
            }
        }
        // A new table or another partition's timestamp cannot change this role's
        // durable value or safe-mode boundary.
        let serialized = serde_json::to_vec(&own).unwrap();
        starts.extend((13..1013).filter(|id| *id != 12).map(|id| (id, 999)));
        assert_eq!(
            serialized,
            serde_json::to_vec(&rows.replication_starts(&starts)).unwrap()
        );
        for block in [Some(false), Some(true)] {
            let participant = Operation::Span {
                route: route.clone(),
                memory: 4096,
                block,
            };
            assert_eq!(participant.replication_starts(&starts), starts);
        }
        for operation in [
            Operation::Rows,
            Operation::PulsarWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
            Operation::KafkaWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
            Operation::Parallel {
                writer: 1,
                commits: vec![100],
                target: "capture".into(),
                cache: 1,
                memory: 4096,
            },
            Operation::Ddl {
                job: json!({}),
                witness: None,
                replay: true,
            },
        ] {
            assert_eq!(operation.replication_starts(&starts), starts);
        }
        starts.remove(&12);
        let missing = rows.replication_starts(&starts);
        assert!(missing.is_empty());
        assert!(writer.safe(false, 89, missing.get(&12).copied().unwrap_or(90)));
        assert!(!writer.safe(false, 90, missing.get(&12).copied().unwrap_or(90)));
        writer.duplicate("replication-start-test");
        assert!(writer.safe(false, 1000, missing.get(&12).copied().unwrap_or(90)));
    }
    #[test]
    fn kafka_catalog_windows_keep_backend_and_legacy_wire_boundaries() {
        let kafka = crate::mq::Spec::Kafka(Box::new(
            crate::kafka::Spec::parse("kafka://127.0.0.1:9092/windows", vec![]).unwrap(),
        ));
        let pulsar = crate::mq::Spec::Pulsar(Box::new(
            crate::pulsar::Spec::parse(
                "pulsar://127.0.0.1:6650/windows?protocol=canal-json",
                vec![],
            )
            .unwrap(),
        ));
        for (operation, kind, own, other) in [
            (
                Operation::KafkaWindow {
                    tables: vec![12, 56],
                    placements: vec![],
                },
                "kafka_window",
                &kafka,
                &pulsar,
            ),
            (
                Operation::PulsarWindow {
                    tables: vec![12, 56],
                    placements: vec![],
                },
                "pulsar_window",
                &pulsar,
                &kafka,
            ),
        ] {
            let wire = serde_json::to_vec(&operation).unwrap();
            let decoded: Operation = serde_json::from_slice(&wire).unwrap();
            assert!(decoded == operation);
            assert_eq!(
                serde_json::from_slice::<Value>(&wire).unwrap()["kind"],
                kind
            );
            assert_eq!(decoded.window_tables(), Some(&vec![12, 56]));
            assert!(decoded.mq_rows() && decoded.window_sink(Some(own)));
            assert!(!decoded.window_sink(Some(other)) && !decoded.window_sink(None));
            assert_eq!(
                decoded.replication_starts(&BTreeMap::from([(12, 100), (56, 200)])),
                BTreeMap::from([(12, 100), (56, 200)])
            );
        }
        assert!(Operation::Rows.window_tables().is_none());
    }

    #[test]
    fn storage_catalog_windows_reject_foreign_backends_and_keep_full_replication_starts() {
        let kafka = crate::mq::Spec::Kafka(Box::new(
            crate::kafka::Spec::parse("kafka://127.0.0.1:9092/windows", vec![]).unwrap(),
        ));
        let pulsar = crate::mq::Spec::Pulsar(Box::new(
            crate::pulsar::Spec::parse(
                "pulsar://127.0.0.1:6650/windows?protocol=canal-json",
                vec![],
            )
            .unwrap(),
        ));
        for protocol in ["csv", "canal-json"] {
            let storage = crate::mq::Spec::Storage(Box::new(
                crate::storage::Spec::parse(&format!(
                    "file:///tmp/storage-windows?protocol={protocol}"
                ))
                .unwrap(),
            ));
            let operation = Operation::StorageWindow {
                tables: vec![12, 56],
                placements: vec![],
            };
            let wire = serde_json::to_vec(&operation).unwrap();
            let restored: Operation = serde_json::from_slice(&wire).unwrap();
            assert!(restored == operation);
            assert_eq!(
                serde_json::from_slice::<Value>(&wire).unwrap()["kind"],
                "storage_window"
            );
            assert_eq!(restored.window_tables(), Some(&vec![12, 56]));
            assert!(restored.mq_rows() && restored.window_sink(Some(&storage)));
            for foreign in [Some(&kafka), Some(&pulsar), None] {
                assert!(!restored.window_sink(foreign));
            }
            for foreign in [
                Operation::KafkaWindow {
                    tables: vec![12, 56],
                    placements: vec![],
                },
                Operation::PulsarWindow {
                    tables: vec![12, 56],
                    placements: vec![],
                },
            ] {
                assert!(!foreign.window_sink(Some(&storage)));
            }
            let starts = BTreeMap::from([(12, 100), (56, 200)]);
            assert_eq!(restored.replication_starts(&starts), starts);
            assert_eq!(lane_key("feed", &restored), slot("feed"));
        }
    }

    #[test]
    fn storage_windows_bind_mixed_placements_and_reject_incomplete_or_stale_manifests() {
        let operation = Operation::StorageWindow {
            tables: vec![12, 56, 78],
            placements: vec![17, 0, 29],
        };
        let wire = serde_json::to_vec(&operation).unwrap();
        let restored: Operation = serde_json::from_slice(&wire).unwrap();
        assert!(restored == operation);
        let bindings = vec![
            (hint("feed", 12), 17),
            (hint("feed", 56), 0),
            (hint("feed", 78), 29),
        ];
        for (primary, revision) in [(12, 17), (56, 0), (78, 29)] {
            assert_eq!(
                restored.window_bindings("feed", primary, revision).unwrap(),
                bindings
            );
            assert!(restored
                .window_bindings("feed", primary, revision + 1)
                .is_err());
        }
        assert!(restored.window_bindings("feed", 99, 0).is_err());
        for placements in [vec![17, 0], vec![17, 0, 29, 0], vec![17, u64::MAX, 29]] {
            assert!(Operation::StorageWindow {
                tables: vec![12, 56, 78],
                placements
            }
            .window_bindings("feed", 12, 17)
            .is_err());
        }
        let legacy: Operation =
            serde_json::from_value(json!({"kind":"storage_window", "tables":[12,56]})).unwrap();
        assert_eq!(
            legacy.window_bindings("feed", 12, 0).unwrap(),
            vec![(hint("feed", 12), 0), (hint("feed", 56), 0)]
        );
        assert!(legacy.window_bindings("feed", 12, 17).is_err());
        for broker in [
            Operation::KafkaWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
            Operation::PulsarWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
        ] {
            assert!(broker.window_bindings("feed", 12, 17).is_err());
            assert_eq!(
                broker.window_bindings("feed", 56, 0).unwrap(),
                legacy.window_bindings("feed", 56, 0).unwrap()
            );
        }
        let largest = Operation::StorageWindow {
            tables: (1..=64).collect(),
            placements: (1..=64).collect(),
        };
        assert_eq!(largest.window_bindings("feed", 64, 64).unwrap().len(), 64);
        assert_eq!(lane_key("feed", &largest), slot("feed"));
    }

    #[test]
    fn broker_windows_pin_explicit_nonprimary_and_absent_placement_revisions() {
        let tables = vec![12, 56, 78];
        let placements = vec![17, 0, 29];
        for operation in [
            Operation::KafkaWindow {
                tables: tables.clone(),
                placements: placements.clone(),
            },
            Operation::PulsarWindow {
                tables: tables.clone(),
                placements: placements.clone(),
            },
            Operation::StorageWindow {
                tables: tables.clone(),
                placements: placements.clone(),
            },
        ] {
            let wire = serde_json::to_vec(&operation).unwrap();
            let restored: Operation = serde_json::from_slice(&wire).unwrap();
            assert!(restored == operation);
            let expected = vec![
                (hint("feed", 12), 17),
                (hint("feed", 56), 0),
                (hint("feed", 78), 29),
            ];
            assert_eq!(restored.window_bindings("feed", 12, 17).unwrap(), expected);
            assert_eq!(restored.window_bindings("feed", 56, 0).unwrap(), expected);
            assert!(restored.window_bindings("feed", 78, 30).is_err());
            let mut invalid = serde_json::to_value(&restored).unwrap();
            invalid["placements"] = json!([17, 0]);
            let invalid: Operation = serde_json::from_value(invalid).unwrap();
            assert!(invalid.window_bindings("feed", 12, 17).is_err());
            assert_eq!(lane_key("feed", &restored), slot("feed"));
        }
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_mq_broker_window_nonprimary_moves_fence_the_entire_ordered_slot() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("mq-broker-window-{}", uuid::Uuid::new_v4());
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        for (kind, feed) in [("kafka", "window-kafka"), ("pulsar", "window-pulsar")] {
            let parent = root
                .assign(feed, b"maintainer".to_vec(), &root.capture_id)
                .await
                .unwrap();
            let primary = root
                .assign(&hint(feed, 12), b"primary".to_vec(), &root.capture_id)
                .await
                .unwrap()
                .epoch;
            let other = root
                .assign(&hint(feed, 78), b"other".to_vec(), &root.capture_id)
                .await
                .unwrap()
                .epoch;
            let tables = vec![12, 56, 78];
            let placements = vec![primary, 0, other];
            let operation = match kind {
                "kafka" => Operation::KafkaWindow { tables, placements },
                _ => Operation::PulsarWindow { tables, placements },
            };
            let bindings = operation.window_bindings(feed, 12, primary).unwrap();
            let bound = parent.bind_assignment_revisions(&bindings).await.unwrap();
            bound.check().await.unwrap();
            root.assign(&hint(feed, 78), b"other-moved".to_vec(), &root.capture_id)
                .await
                .unwrap();
            assert!(bound.check().await.is_err());
            assert!(parent.bind_assignment_revisions(&bindings).await.is_err());
            parent.check().await.unwrap();
            root.check().await.unwrap();
            // Installing a previously absent hint also invalidates the complete
            // window, even while its primary and all other placements remain valid.
            let current = root.assignment(&hint(feed, 78)).await.unwrap().unwrap().1;
            let observed = vec![
                (hint(feed, 12), primary),
                (hint(feed, 56), 0),
                (hint(feed, 78), current),
            ];
            let bound = parent.bind_assignment_revisions(&observed).await.unwrap();
            root.assign(&hint(feed, 56), b"new-placement".to_vec(), &root.capture_id)
                .await
                .unwrap();
            assert!(bound.check().await.is_err());
            parent.check().await.unwrap();
        }
        presence.close().await;
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn native_wide_mq_window_pins_all_placements_with_atomic_move_barrier() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let cluster = format!("wide-mq-window-{}", uuid::Uuid::new_v4());
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = "wide-ordered";
        let parent = root
            .assign(feed, b"maintainer".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let tables = (1..=192).collect::<Vec<i64>>();
        let target = Target {
            capture: root.capture_id.clone(),
            address: "127.0.0.1:1".into(),
        };
        let placements = window_placements(&parent, feed, &tables).await.unwrap();
        assert_eq!(placements, vec![0; 192]);
        let operation = Operation::KafkaWindow {
            tables: tables.clone(),
            placements: vec![],
        };
        let bindings = operation.window_bindings(feed, 1, 0).unwrap();
        let bound = parent
            .bind_assignments(&[(barrier(feed), 0), (hint(feed, 1), 0)])
            .await
            .unwrap();
        let admitted = bind_window_revisions(&bound, &bindings).await.unwrap();
        admitted.check().await.unwrap();
        let revision = publish_table_move(&root, feed, 192, &target).await.unwrap();
        let observed = root.assignment(&hint(feed, 192)).await.unwrap().unwrap();
        let gate = root.assignment(&barrier(feed)).await.unwrap().unwrap();
        assert_eq!((observed.1, gate.1), (revision, revision));
        assert_eq!(gate.0, b"true");
        assert!(admitted.check().await.is_err());
        parent.check().await.unwrap();
        let cleared = root
            .assign(&barrier(feed), b"false".to_vec(), &root.capture_id)
            .await
            .unwrap()
            .epoch;
        let bound = parent
            .bind_assignments(&[(barrier(feed), cleared), (hint(feed, 1), 0)])
            .await
            .unwrap();
        assert!(bind_window_revisions(&bound, &bindings).await.is_err());
        let current = window_placements(&parent, feed, &tables).await.unwrap();
        assert_eq!(current[191], revision);
        assert_eq!(current.iter().filter(|r| **r != 0).count(), 1);
        for operation in [
            Operation::KafkaWindow {
                tables: tables.clone(),
                placements: current.clone(),
            },
            Operation::PulsarWindow {
                tables: tables.clone(),
                placements: current.clone(),
            },
            Operation::StorageWindow {
                tables: tables.clone(),
                placements: current.clone(),
            },
        ] {
            let bindings = operation.window_bindings(feed, 1, 0).unwrap();
            let admitted = bind_window_revisions(&bound, &bindings).await.unwrap();
            admitted.check().await.unwrap();
        }
        parent.check().await.unwrap();
        root.check().await.unwrap();
        presence.close().await;
        println!("WIDE_MQ_WINDOW_NATIVE 192 catalog_hint_revisions_verified=true atomic_nonprimary_hint_and_barrier=true stale_manifest_rejected=true");
    }

    #[test]
    fn wide_mq_catalog_keeps_ordered_windows_with_bounded_unique_table_manifest() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let base = Table::from_value(&fixture["table"], "test", "base").unwrap();
        let mut tables = (1..=192)
            .rev()
            .map(|id| {
                let mut table = base.clone();
                table.id = id;
                table.physical = vec![id];
                table
            })
            .collect::<Vec<_>>();
        assert_eq!(catalog_window_ids(&tables), Some((1..=192).collect()));
        tables.push(tables[0].clone());
        assert!(catalog_window_ids(&tables).is_none());
        tables.pop();
        let mut negative = base.clone();
        negative.id = -1;
        tables.push(negative);
        assert!(catalog_window_ids(&tables).is_none());
        tables.pop();
        for id in 193..=MAX_MQ_WINDOW_TABLES as i64 {
            let mut table = base.clone();
            table.id = id;
            tables.push(table);
        }
        assert_eq!(
            catalog_window_ids(&tables).unwrap().len(),
            MAX_MQ_WINDOW_TABLES
        );
        let mut extra = base;
        extra.id = MAX_MQ_WINDOW_TABLES as i64 + 1;
        tables.push(extra);
        assert!(catalog_window_ids(&tables).is_none());
    }

    #[tokio::test]
    async fn remote_split_ddl_error_keeps_terminal_code_after_http_json() {
        async fn fail() -> Response {
            failure_response(
                anyhow::Error::new(crate::span_sink::NotSplittable("`db`.`table`".into()))
                    .context("dispatcher DDL execution"),
            )
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                axum::Router::new()
                    .route("/rows", axum::routing::post(fail))
                    .route("/ddl", axum::routing::post(fail)),
            )
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
        let client = reqwest::Client::new();
        for path in ["rows", "ddl"] {
            let response = client
                .post(format!("http://{address}/{path}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
            let value: Value = response.json().await.unwrap();
            assert_eq!(value["fatal"], true);
            assert_eq!(value["code"], "CDC:ErrChangefeedUnretryable");
            let error = remote_error(&value).context("maintainer received dispatcher failure");
            assert!(crate::retry::terminal(&error));
            assert_eq!(
                crate::server::running_error_code(&error),
                "CDC:ErrChangefeedUnretryable"
            );
            assert!(format!("{error:#}").contains("[CDC:ErrTableAfterNotSplitable]"));
            assert!(format!("{error:#}").contains("`db`.`table`"));
            let next = failure_value(&error);
            assert_eq!(next["fatal"], true);
            assert_eq!(next["code"], value["code"]);
        }
        let legacy = remote_error(&json!({"fatal":true,"error":"legacy terminal error"}));
        assert!(legacy.is::<crate::ddl::Fatal>() && crate::retry::terminal(&legacy));
        let transient = remote_error(&failure_value(&anyhow::anyhow!(
            "temporary source connection failure"
        )));
        assert!(!crate::retry::terminal(&transient));
        stop.send(()).unwrap();
        server.await.unwrap();
    }
}
