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
mod slow;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Connection;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use tokio_stream::{wrappers::ReceiverStream, Stream, StreamExt};

mod cohort;
mod ddl_batch;
#[cfg(test)]
mod dml_preparation_test;
pub(crate) mod operators;
mod progress_batch;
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
            (bound.clone(), hint(feed, table), serde_json::to_vec(target)?),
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

#[cfg(test)]
include!("inline_tests.rs");

pub(crate) async fn target(authority: &Authority, feed: &str, table: i64) -> Result<(Target, u64)> {
    let captures = authority.captures().await?;
    target_in(authority, feed, table, &captures).await
}

/// Fresh unsplit work must use the same drain admission view as assignment.
pub(crate) async fn schedulable_target(
    authority: &Authority, source: u64, feed: &str, table: i64,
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
    Ordered,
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
        matches!(self, Self::Ordered | Self::Transactions { .. })
    }

    fn permits_span_sink(&self, sink: Option<&crate::mq::Spec>, downstream: &str) -> bool {
        let Self::Span { block, .. } = self else { return false };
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
            | Self::PulsarWindow { placements, .. } if !placements.is_empty() => {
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

#[cfg(test)]
include!("inline_tests_2.rs");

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
        config.kafka_identity = self.kafka_identity.clone();
    }
}
// A cohort's catalog is immutable. Share its parsed cache and schema values
// within that request while retaining the exact single-header wire object.
#[derive(Clone)]
struct SharedCatalog(Arc<Catalog>);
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
    fn verify_ordered_rows(&self, store: &mut crate::sorter::Store, jobs: &[u8]) -> Result<()> {
        ensure!(
            self.ordered_digest == Some(store.ordered_digest(self.checkpoint, self.ts, jobs)?),
            "ordered dispatcher row set differs from source"
        );
        Ok(())
    }
}

fn receive_order(row: &crate::cdcpb::event::Row, after: &mut (u64, Vec<u8>)) -> Result<()> {
    // Match the sender's sorter index, including start TSO and D/U/I order.
    // Mixed updates/inserts at one commit TSO need not have increasing keys.
    let key = crate::sorter::order_key(row);
    ensure!(
        (row.commit_ts, key.as_slice()) > (after.0, after.1.as_slice()),
        "invalid dispatcher row order"
    );
    *after = (row.commit_ts, key);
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

#[cfg(test)]
include!("inline_tests_3.rs");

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

/// Bound a default-placement MQ prefix by whole commits and input bytes. An
/// individual oversized commit still progresses; a completed DDL is never crossed.
pub(crate) async fn pulsar_window_end(
    tables: &[&Table],
    jobs: Option<&Table>,
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
) -> Result<u64> {
    let upper = match jobs {
        Some(jobs) => mq_metadata_safe_end(tables, jobs, first, upper, store).await?,
        None => crate::sql_compaction::batch_end(tables, first, upper, store).await?,
    };
    let mut end = first;
    let mut bytes = 0usize;
    for count in 0..MQ_WINDOW_COMMITS {
        let (rows, size) = store.transaction_size(end).await?;
        let next_bytes = bytes
            .saturating_add(size)
            .saturating_add(rows.saturating_mul(16));
        if count > 0 && next_bytes > MQ_WINDOW_BYTES {
            return Ok(end - 1);
        }
        bytes = next_bytes;
        let Some(next) = store.next_stamp(end, upper).await? else {
            return Ok(upper);
        };
        if count + 1 == MQ_WINDOW_COMMITS || bytes >= MQ_WINDOW_BYTES {
            return Ok(end);
        }
        end = next;
    }
    unreachable!()
}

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
    let tables = catalog.tables()?;
    if mq_window_tables(config, &tables).is_some() {
        return pulsar_window_end(&tables.iter().collect::<Vec<_>>(), jobs, first, upper, store).await;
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
    if cfg!(feature = "sorter-txn") && config.ordered_transactions {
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
    let mut client = None;
    if config.ordered_transactions {
        operation = Operation::Ordered;
        if control.ordered_client.is_none() {
            control.ordered_client = Some(http_client(&config.tls)?);
        }
        client = control.ordered_client.clone();
    }
    if let Some(ids) = mq_window_tables(config, &tables) {
        if ids.len() > INLINE_MQ_WINDOW_TABLES {
            log::debug!("wide ordered MQ catalog window feed={feed} tables={} checkpoint={} end={ts}", ids.len(), pipeline.checkpoint);
        }
        let placements = window_placements(parent, feed, &ids).await?;
        // Legacy zero-placement wire values remain valid. Explicit placement
        // is always transmitted as a complete exact-revision manifest.
        let placements = if placements.iter().all(|r| *r == 0) { Vec::new() } else { placements };
        operation = match config.mq.as_ref().unwrap() {
            crate::mq::Spec::Storage(_) => Operation::StorageWindow { tables: ids, placements },
            crate::mq::Spec::Kafka(_) => Operation::KafkaWindow { tables: ids, placements },
            crate::mq::Spec::Pulsar(_) => Operation::PulsarWindow { tables: ids, placements },
            _ => unreachable!("catalog windows require a supported managed sink"),
        };
    }
    dispatch(
        config,
        feed,
        catalog,
        jobs,
        ts,
        Some(pipeline),
        primary,
        operation,
        None,
        control,
        client.as_ref(),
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
        catalog,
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
            parent.epoch > parent.coordinator_epoch && root > parent.coordinator_epoch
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
            ).into());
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
                ).into());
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
                | Operation::Ordered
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
        config.mq.is_none().then_some(source),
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
        recovery::drain(&mut down, parent, &roles, source).await?;
    } else {
        // Independent roles may drain concurrently. Two connections bound SQL
        // pressure while each keeps its original fresh admission and witness.
        let (left, right) = roles.split_at(roles.len().div_ceil(2));
        let mut peer = crate::sql_sink::connect(&config.downstream).await?;
        tokio::try_join!(
            recovery::drain(&mut down, parent, left, source),
            recovery::drain(&mut peer, parent, right, source),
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
    catalog: &Catalog,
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
            crate::sql_session::claim(&mut down, Some(&admission.authority), &role, Some(source))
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
        catalog,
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
    catalog: &Catalog,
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
        let rows = result.as_ref().ok().and_then(|value| value["rows"].as_u64()).unwrap_or(0);
        let bytes = result.as_ref().ok().and_then(|value| value["bytes"].as_u64()).unwrap_or(0);
        control.stats.telemetry.record(stage, started.elapsed(), result.is_ok(), rows, bytes);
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

#[allow(clippy::too_many_arguments)]
async fn dispatch_bound(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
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
    let (assigned, target) = assign(
        config,
        feed,
        primary,
        &operation,
        control.replicating_ts,
        &control.table_replicating_ts,
        control.recovery.clone(),
    )
    .await?;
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
        catalog: catalog.clone().into(),
        jobs: serde_json::from_str(&jobs.fingerprint)?,
        operation,
    };
    let bytes = serde_json::to_vec(&header)?;
    ensure!(
        bytes.len() <= MAX_HEADER,
        "dispatcher catalog exceeds header limit"
    );
    let mut stopping = control.stop_receiver();
    let mut retries = 0;
    loop {
        let (sender, receiver) = mpsc::channel::<std::io::Result<Bytes>>(1);
        let produce = async {
            sender.send(Ok(encode(&bytes)?)).await?;
            let mut after = Vec::new();
            if let Some(pipeline) = pipeline.as_deref_mut() {
                let span = match &header.operation {
                    Operation::Span { route, .. } => Some(&route.span),
                    _ => None,
                };
                let transaction_order = matches!(header.operation, Operation::Transactions { .. });
                let mut span_points = std::collections::VecDeque::new();
                let mut point = if transaction_order {
                    header
                        .checkpoint
                        .checked_add(1)
                        .filter(|first| *first <= ts)
                } else if let Some(span) = span {
                    span_points = pipeline
                        .store
                        .span_stamps(header.after, ts, span)
                        .await?
                        .into();
                    span_points.pop_front()
                } else if let Some(after) = header.after {
                    pipeline.store.next_stamp(after, ts).await?
                } else {
                    pipeline.store.first(ts).await?
                };
                while let Some(current) = point {
                    if control.stopped() {
                        return Err(crate::worker::Stopped.into());
                    }
                    let mut rows = if transaction_order {
                        let rows = pipeline.store.transaction_page(current, ts, &after).await?;
                        let Some(last) = rows.last() else { break };
                        point = Some(last.commit_ts);
                        rows
                    } else if let Some(span) = span {
                        pipeline.store.batch_span(current, &after, span).await?
                    } else {
                        pipeline.store.batch(current, &after, None).await?
                    };
                    if rows.is_empty() {
                        point = if let Some(span) = span {
                            if span_points.is_empty() {
                                span_points = pipeline
                                    .store
                                    .span_stamps(Some(current), ts, span)
                                    .await?
                                    .into();
                            }
                            span_points.pop_front()
                        } else {
                            pipeline.store.next_stamp(current, ts).await?
                        };
                        after.clear();
                        continue;
                    }
                    after = rows.last().unwrap().key.clone();
                    rows.retain(|r| !r.key.starts_with(&jobs.prefix));
                    if let Operation::Span { route, .. } = &header.operation {
                        rows.retain(|r| route.span.contains(&r.key));
                    }
                    if rows.is_empty() {
                        continue;
                    }
                    for row in &mut rows {
                        row.r#type = crate::cdcpb::event::LogType::Committed as i32;
                    }
                    sender
                        .send(Ok(encode(
                            &crate::cdcpb::event::Entries { entries: rows }.encode_to_vec(),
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
            let response =
                crate::messaging::request(outgoing, &assigned, &target.capture, "dispatcher/apply")
                    .await?
                    .send()
                    .await?;
            let response = if config.mq.is_some() && header.operation.mq_rows() {
                crate::messaging::Reply::read_small(response).await?
            } else {
                crate::messaging::Reply::read(response).await?
            };
            let success = response.status().is_success();
            let value: Value = response.json()?;
            if !success {
                assigned.check().await?;
            }
            if !success {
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
                // Only DDL has a durable intent. A lost DML reply requires a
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
        self.drain.observe(&self.registration.drain_target(self.source).await?)?;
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
        if header.operation.ordered() {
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
            if let Operation::Transactions { writer } = header.operation {
                let transport = crate::sql_transport::Spec::parse(&work.downstream)?;
                ensure!(
                    cfg!(feature = "sorter-txn")
                        && writer < transport.transaction_dispatchers
                        && primary == 0
                        && hint_revision == 0,
                    "invalid transaction dispatcher"
                );
            } else {
                ensure!(
                    tables.iter().any(|t| t.id == primary && t.present()),
                    "invalid ordered SQL table"
                );
                bindings.push((hint(&header.feed, primary), hint_revision));
            }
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
                header.operation.permits_span_sink(work.mq.as_ref(), &work.downstream),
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
        let (bytes, revision) = self
            .registration
            .assignment(&role)
            .await?
            .context("dispatcher assignment absent")?;
        ensure!(revision == header.revision, "dispatcher assignment changed");
        let work: Work = serde_json::from_slice(&bytes)?;
        self.validate_work(&header, &work)?;
        let tables = Arc::new(header.catalog.shared_tables()?);
        let jobs = Table::from_value(&header.jobs, "", "")?;
        let authority = self
            .registration
            .assigned(&role, revision, &work.coordinator, work.coordinator_epoch)
            .await?;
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
    async fn apply(&self, body: Body) -> Result<Value> {
        let started = std::time::Instant::now();
        ensure!(
            !*self.failed.borrow() && !*self.stopped.borrow(),
            "capture stopping"
        );
        let mut frames = Frames::new(body.into_data_stream());
        let header: Header = serde_json::from_slice(&frames.next(MAX_HEADER).await?)?;
        let mut member = self.prepare(header).await?;
        self.refresh_drain().await?;
        let _delivery = self.drain.enter_existing(self.source)?;
        self.create_spans(std::slice::from_mut(&mut member)).await?;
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
        self.sessions.lock().unwrap().insert(id.clone(),json!({"feed":header.feed,"revision":revision,"checkpoint":header.checkpoint,"ts":header.ts,"rows":0,"state":"receiving","capture":work.target.capture,"pulsar_window":matches!(&header.operation,Operation::PulsarWindow { .. }),"kafka_window":matches!(&header.operation,Operation::KafkaWindow { .. }),"storage_window":matches!(&header.operation,Operation::StorageWindow { .. }),"storage_explicit_placements":match &header.operation { Operation::StorageWindow { placements, .. } => placements.iter().filter(|revision| **revision > 0).count(), _ => 0 },"MQ_explicit_placements":match &header.operation { Operation::StorageWindow { placements, .. } | Operation::KafkaWindow { placements, .. } | Operation::PulsarWindow { placements, .. } => placements.iter().filter(|revision| **revision > 0).count(), _ => 0 }}));
        if let Operation::Transactions { writer } = header.operation {
            self.sessions.lock().unwrap().get_mut(&id).unwrap()["transaction_writer"] =
                json!(writer);
        }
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
                    let mut pd = config.source_pd().await?;
                    control.bind_source(&pd)?;
                    crate::ddl_block::wait(
                        &mut control,
                        &mut pd,
                        &header.feed,
                        header.ts,
                        "BlockOrWaitBeforeDealWithDDL",
                    )
                    .await?;
                }
                // DDL participants carry no rows. Retain their real SQL
                // intent/pass, without creating an empty disposable sorter.
                // Queue short metadata admissions locally before competing
                // for the distributed gate. Release this setup lane before
                // waiting for pass, so every participant can report its block.
                let setup = self.lane(&header.feed);
                let admission_queue = setup.lock().await;
                let pools = self
                    .sql_pools
                    .get(&header.feed, work.parent, &config.downstream)
                    .await?;
                control.sql_control = Some(pools.control.clone());
                let pool = control.control_pool().await?;
                let mut session = crate::sql_control::Session::open(
                    pool,
                    Some(&authority),
                    &header.feed,
                    format!("{role}/block"),
                )
                .await?;
                crate::ddl_block::accept(&mut session, &header.feed, &route.id(), header.ts)
                    .await?;
                session.finish().await?;
                drop(admission_queue);
                if let Some(actor) = &span_actor {
                    set_actor_state(actor, "pending_ddl");
                }
                if *pass {
                    log::info!("pending event get the action dispatcher={} innerAction=1 pendingEventCommitTs={}", route.replica, header.ts);
                    let mut pd = config.source_pd().await?;
                    control.bind_source(&pd)?;
                    crate::ddl_block::wait(
                        &mut control,
                        &mut pd,
                        &header.feed,
                        header.ts,
                        "BlockOrWaitBeforePass",
                    )
                    .await?;
                    let admission_queue = setup.lock().await;
                    let pool = control.control_pool().await?;
                    let mut session = crate::sql_control::Session::open(
                        pool,
                        Some(&authority),
                        &header.feed,
                        format!("{role}/block-done"),
                    )
                    .await?;
                    sqlx::query(
                        "DELETE FROM tidb_cdc.span_blocks WHERE feed=? AND span=? AND ts=?",
                    )
                    .bind(&header.feed)
                    .bind(route.id())
                    .bind(header.ts)
                    .execute(&mut *session)
                    .await?;
                    session.finish().await?;
                    drop(admission_queue);
                    crate::ddl_block::wait(
                        &mut control,
                        &mut pd,
                        &header.feed,
                        header.ts,
                        "BlockAfterPass",
                    )
                    .await?;
                }
                return Ok(json!({"revision":revision,"checkpoint":header.ts,"rows":0}));
            }
            let ordered = header.operation.ordered();
            let cached = if ordered {
                self.sql_pools
                    .take_ordered(&header.feed, work.parent, &role)
                    .filter(|p| p.store.spec == config.sorter && p.checkpoint <= header.checkpoint)
            } else {
                None
            };
            let mut pipeline = if let Some(mut cached) = cached {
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
                let mut pipeline = crate::pipeline::Pipeline::new(
                    [],
                    header.checkpoint,
                    &scratch,
                    &control.sorter_dir,
                    config.sorter.clone(),
                    control.stats.clone(),
                )
                .await?;
                if matches!(header.operation, Operation::Transactions { .. }) {
                    pipeline.store.use_transaction_order()?;
                }
                if let Some(manager) = &config.encryption {
                    pipeline.store.enable_encryption(manager, &config.source_pd().await?).await?;
                }
                pipeline
            };
            pipeline.feed = header.feed.clone();
            if let Some(memory) = memory {
                pipeline.store.memory_budget(memory).await?;
            }
            let mut prepare = None;
            let mut next = Some(first);
            let mut after = (header.checkpoint, Vec::new());
            let mut count = 0;
            let mut traffic_bytes = 0_u64;
            let mut schedule = match header.operation {
                Operation::Transactions { writer } => Some(crate::sql_writer::Schedule::new(
                    writer,
                    config.sorter.memory_quota_bytes,
                    control.sql_transport.transaction_dispatchers(),
                )),
                _ => None,
            };
            let mut stamps = BTreeSet::new();
            let mut start_ts = 0;
            let mut touched = BTreeSet::new();
            let physical = Table::record_table_index(tables.iter().map(Arc::as_ref));
            let mut pending = crate::sorter::receive::Batch::new(&pipeline.store);
            loop {
                let bytes = match next.take() {
                    Some(first) => first,
                    None => frames.next(MAX_FRAME).await?,
                };
                if bytes.is_empty() {
                    break;
                }
                if schedule.is_some() {
                    prepare = transactions::Prepare::parse(&bytes)?;
                    if prepare.is_some() {
                        break;
                    }
                }
                let batch = crate::cdcpb::event::Entries::decode(bytes)?;
                ensure!(!batch.entries.is_empty(), "empty dispatcher row batch");
                for row in batch.entries {
                    ensure!(
                        row.r#type == crate::cdcpb::event::LogType::Committed as i32
                            && row.start_ts > 0
                            && row.start_ts < row.commit_ts
                            && row.commit_ts > header.after.unwrap_or(header.checkpoint)
                            && row.commit_ts <= header.ts,
                        "invalid dispatcher row or order"
                    );
                    if let Operation::Span { route, .. } = &header.operation {
                        ensure!(
                            route.span.contains(&row.key),
                            "sink dispatcher row is outside its owned range"
                        );
                    }
                    if let Operation::Parallel { commits, .. } = &header.operation {
                        ensure!(
                            commits.binary_search(&row.commit_ts).is_ok(),
                            "parallel dispatcher contains a different source commit"
                        );
                    }
                    if ordered {
                        ensure!(
                            if row.commit_ts == after.0 {
                                row.start_ts == start_ts
                            } else {
                                stamps.len() < crate::sorter::ORDERED_COMMITS
                            },
                            "invalid ordered transaction group"
                        );
                        start_ts = row.start_ts;
                    }
                    receive_order(&row, &mut after)?;
                    let index = Table::record_table_id(&row.key)
                        .and_then(|id| physical.get(&id))
                        .context("invalid dispatcher row or order")?;
                    if let Some(plan) = &mut schedule {
                        plan.observe(row.commit_ts, *index, &row.key);
                    }
                    touched.insert(tables[*index].id);
                    traffic_bytes = traffic_bytes.saturating_add(row.encoded_len() as u64);
                    stamps.insert(row.commit_ts);
                    pending.push(&mut pipeline.store, row).await?;
                    count += 1;
                }
            }
            if prepare.is_none() {
                frames.finish().await?;
            }
            pending.flush(&mut pipeline.store).await?;
            if ordered {
                ensure!(
                    stamps.last() == Some(&header.ts),
                    "incomplete ordered window"
                );
                // The terminal frame and final TSO alone cannot detect a
                // missing middle transaction or one missing table in a commit.
                header.verify_ordered_rows(&mut pipeline.store, &jobs.prefix)?;
            }
            if config.mq.is_none()
                && (ordered || matches!(header.operation, Operation::Span { block: None, .. }))
            {
                pipeline.store.reuse_delivery_pages();
            }
            if let Operation::Parallel { commits, .. } = &header.operation {
                ensure!(
                    stamps.iter().copied().eq(commits.iter().copied()),
                    "parallel dispatcher is missing a source commit"
                );
            }
            ensure!(
                count > 0
                    || matches!(
                        header.operation,
                        Operation::Ddl { .. } | Operation::Span { .. }
                    ),
                "empty dispatcher transaction"
            );
            let received_at = started.elapsed();
            let terminal = if matches!(header.operation, Operation::Ddl { .. }) {
                slow::Event::Ddl(header.ts)
            } else {
                slow::Event::Resolved(header.ts)
            };
            slow::rows(&mut pipeline.store, header.ts, &role, revision, terminal).await?;
            authority.check().await?;
            if let Some(actor) = &span_actor {
                let mut status = actor.lock().unwrap();
                if status["revision"].as_u64() == Some(revision) {
                    status["resolved_ts"] = json!(header.ts.max(status["resolved_ts"].as_u64().unwrap_or(0)));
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
            let (mut down, data_slot, held_role) = if let Some(pool) = &shared_pool {
                let (connection, permit, held) = pool
                    .take_role(retain_role.then_some(role.as_str()))
                    .await?
                    .into_role_parts();
                control.sql_transport.attach_pool(pool.clone());
                (connection, Some(permit), held)
            } else {
                let mut connection = crate::sql_sink::connect(&config.downstream).await?;
                crate::configure_session(&mut connection).await?;
                (connection, None, None)
            };
            let connection = if retain_role {
                crate::sql_session::claim_retained(
                    &mut down,
                    &authority,
                    &role,
                    self.source,
                    held_role,
                )
                .await?
            } else {
                crate::sql_session::claim_with_id(
                    &mut down,
                    Some(&authority),
                    &role,
                    config.mq.is_none().then_some(self.source),
                )
                .await?
                .context("managed dispatcher has no claimed SQL connection")?
            };
            crate::mq::bind(&mut down, &header.feed, config.mq.as_ref()).await?;
            let claimed_at = started.elapsed();
            if let Some(spec) = &config.mq {
                let registry = crate::sql_session::registry_pool(
                    &config.downstream,
                    &slot(&header.feed),
                    Some(&authority),
                )
                .await?;
                let identity = serde_json::to_string(spec)?;
                let transport = {
                    let cached = self.mq_transports.lock().unwrap();
                    cached
                        .get(&header.feed)
                        .filter(|entry| entry.parent == work.parent && entry.spec == identity)
                        .map(|entry| entry.transport.clone())
                };
                let sink = crate::mq::Sink::with_registry_using_transport(
                    spec.for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())?,
                    &header.feed,
                    registry,
                    transport,
                )
                .await?;
                if let Some(transport) = sink.transport() {
                    self.mq_transports.lock().unwrap().insert(
                        header.feed.clone(),
                        MqTransport {
                            parent: work.parent,
                            spec: identity,
                            transport,
                        },
                    );
                } else {
                    self.mq_transports.lock().unwrap().remove(&header.feed);
                }
                control.mq = Some(sink);
            }
            let mq_ready_at = started.elapsed();
            self.sessions.lock().unwrap().get_mut(&id).unwrap()["state"] = json!("applying");
            self.sessions.lock().unwrap().get_mut(&id).unwrap()["session_id"] = json!(connection);
            self.sessions.lock().unwrap().get_mut(&id).unwrap()["rows"] = json!(count);
            self.sessions.lock().unwrap().get_mut(&id).unwrap()["commits"] = json!(stamps.len());
            self.sessions.lock().unwrap().get_mut(&id).unwrap()["tables"] = json!(touched);
            control.catalog(&header.catalog)?;
            let mut pd = config.source_pd().await?;
            control.bind_source(&pd)?;
            let pd_ready_at = started.elapsed();
            if let Operation::Span { .. } = &header.operation {
                if let Some(actor) = &span_actor {
                    set_actor_state(actor, "applying");
                }
                use sha2::Digest;
                let hash = sha2::Sha256::digest(serde_json::to_vec(&header.catalog)?).into();
                let refs = tables.iter().map(Arc::as_ref).collect::<Vec<_>>();
                let commits = stamps.iter().copied().collect::<Vec<_>>();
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
                pipeline.store.acknowledge(header.ts).await?;
                authority.check().await?;
                control.sql_transport.close(&mut down).await?;
                let held = crate::sql_session::retain(&mut down, &authority, &role).await?;
                shared_pool
                    .context("sink span has no SQL pool")?
                    .put_role(down, data_slot.unwrap(), Some(held))
                    .await?;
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
                self.sessions.lock().unwrap().get_mut(&id).unwrap()["state"] = json!("ddl");
                self.sessions.lock().unwrap().get_mut(&id).unwrap()["job_id"] = job["id"].clone();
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
                pipeline.store.acknowledge(header.ts).await?;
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
                pipeline.store.acknowledge(header.ts).await?;
                authority.check().await?;
                control.sql_transport.close(&mut down).await?;
                if ordered {
                    let held = crate::sql_session::retain(&mut down, &authority, &role).await?;
                    shared_pool
                        .context("ordered dispatcher has no SQL pool")?
                        .put_role(down, data_slot.unwrap(), Some(held))
                        .await?;
                    // Only a fully committed, retired window is reusable.
                    // Cancellation or any error above drops its private sorter.
                    pipeline.checkpoint = header.ts;
                    self.sql_pools
                        .put_ordered(work.parent, role.clone(), Box::new(pipeline));
                } else if let Some(pool) = shared_pool {
                    crate::sql_session::release(&mut down, &role).await?;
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

async fn apply(State(service): State<Service>, body: Body) -> Response {
    match service.apply(body).await {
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
mod parallel_target_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
include!("inline_tests_5.rs");
