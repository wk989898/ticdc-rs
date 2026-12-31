//! Owner-fenced PD checkpoints for discard and registry-free broker feeds.
//! Rebuild row metadata from TiKV at that checkpoint instead of storing a
//! second catalog or connecting to an unrelated SQL delivery target.
use crate::{
    catalog::{self, Catalog},
    codec::Table,
    filter::Spec as FilterSpec,
    presence::{Authority, ManifestStore},
    source::{Pd, Puller},
    worker::{Config, Control},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};

use crate::compat::collections::BTreeMap;
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Spec {
    pub blackhole: bool,
}
impl Spec {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(self.blackhole, "invalid blackhole sink binding");
        Ok(())
    }
}

pub(crate) fn enabled(config: &Config) -> bool {
    config.pd_sink || matches!(config.mq, Some(crate::mq::Spec::Blackhole(_)))
}

fn selected(catalog: &Catalog, force: bool) -> Result<Vec<Table>> {
    catalog
        .tables
        .iter()
        .filter(|member| {
            member.schema["absent"] != true && (force || crate::preflight::eligible(&member.schema))
        })
        .map(|member| member.table())
        .collect()
}

/// The currently subscribed user tables, independent of the durable cursor.
/// Each reopening gets a fresh identity, even if its selected IDs are equal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Inventory {
    pub generation: String,
    pub tables: BTreeMap<i64, Vec<i64>>,
}

struct ActiveInventory(Arc<crate::sorter::Stats>);
impl ActiveInventory {
    fn enter(stats: &Arc<crate::sorter::Stats>, tables: &[Table]) -> Self {
        *stats.blackhole_inventory.lock().unwrap() = Some(Inventory {
            generation: uuid::Uuid::new_v4().to_string(),
            tables: tables
                .iter()
                .filter(|t| t.present())
                .map(|t| (t.id, t.physical.clone()))
                .collect(),
        });
        Self(stats.clone())
    }
}
impl Drop for ActiveInventory {
    fn drop(&mut self) {
        *self.0.blackhole_inventory.lock().unwrap() = None;
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    version: u32,
    cluster_id: u64,
    feed: String,
    baseline: u64,
    pub checkpoint: u64,
    pub rows: u64,
    pub ddls: u64,
    pub last_synced: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kafka_cluster: Option<String>,
}
impl Record {
    fn validate(&self, cluster: u64, feed: &str, baseline: u64) -> Result<()> {
        ensure!(
            self.version == 1 && self.cluster_id == cluster && self.feed == feed,
            "PD checkpoint belongs to a different source or feed"
        );
        ensure!(
            self.baseline == baseline
                && baseline > 0
                && self.checkpoint >= baseline
                && self.last_synced <= self.checkpoint,
            "invalid PD checkpoint boundary"
        );
        Ok(())
    }
}

fn store(authority: &Authority, feed: &str) -> ManifestStore {
    authority.checkpoint_store(&format!("{feed}/blackhole"))
}
pub(crate) async fn read(
    authority: &Authority,
    feed: &str,
    cluster: u64,
    baseline: u64,
) -> Result<Option<Record>> {
    let mut store = store(authority, feed);
    let record = store
        .load()
        .await?
        .map(|bytes| serde_json::from_slice::<Record>(&bytes))
        .transpose()?;
    if let Some(record) = &record {
        record.validate(cluster, feed, baseline)?;
    }
    Ok(record)
}
/// A durable resume intent precedes this CAS. Recovering that intent
/// repeats the reset before any worker can start with a new baseline.
pub(crate) async fn reset(authority: &Authority, feed: &str, cluster: u64, ts: u64) -> Result<()> {
    let mut store = store(authority, feed);
    let Some(bytes) = store.load().await? else {
        return Ok(());
    };
    let mut record: Record = serde_json::from_slice(&bytes)?;
    record.validate(cluster, feed, record.baseline)?;
    record.baseline = ts;
    record.checkpoint = ts;
    record.last_synced = 0;
    record.rows = 0;
    record.ddls = 0;
    record.validate(cluster, feed, ts)?;
    authority.check().await?;
    store.commit(serde_json::to_vec(&record)?).await
}

pub(crate) async fn remove(authority: &Authority, feed: &str) -> Result<()> {
    authority.check().await?;
    let mut store = store(authority, feed);
    store.load().await?;
    store.clear().await
}

struct Cursor {
    authority: Authority,
    store: ManifestStore,
    record: Record,
    initialized: bool,
}
impl Cursor {
    async fn open(authority: &Authority, feed: &str, cluster: u64, baseline: u64) -> Result<Self> {
        authority.check().await?;
        let mut store = store(authority, feed);
        let saved = store.load().await?;
        let initialized = saved.is_some();
        let record = match saved {
            Some(bytes) => serde_json::from_slice::<Record>(&bytes)?,
            None => Record {
                version: 1,
                cluster_id: cluster,
                feed: feed.into(),
                baseline,
                checkpoint: baseline,
                rows: 0,
                ddls: 0,
                last_synced: 0,
                kafka_cluster: None,
            },
        };
        record.validate(cluster, feed, baseline)?;
        Ok(Self {
            authority: authority.clone(),
            store,
            record,
            initialized,
        })
    }
    async fn commit(&mut self, next: Record) -> Result<()> {
        next.validate(
            self.record.cluster_id,
            &self.record.feed,
            self.record.baseline,
        )?;
        ensure!(
            next.checkpoint >= self.record.checkpoint
                && next.rows >= self.record.rows
                && next.ddls >= self.record.ddls
                && next.last_synced >= self.record.last_synced,
            "PD cursor acknowledged progress regressed"
        );
        if !self.initialized || next != self.record {
            self.authority.check().await?;
            // Never retry an ambiguous mutation with the old revision. The
            // engine exits and a new owner reloads the actual durable value.
            self.store
                .commit(serde_json::to_vec(&next)?)
                .await
                .map_err(|error| {
                    crate::ddl::Fatal(format!(
                        "PD checkpoint publication failed; reload required: {error:#}"
                    ))
                })?;
            self.record = next;
            self.initialized = true;
        }
        Ok(())
    }
}

pub(crate) struct Engine {
    config: Config,
    feed: String,
    filter: FilterSpec,
    pd: Pd,
    jobs: Table,
    cursor: Cursor,
    sink: Option<Arc<crate::mq::Sink>>,
    topic: Option<crate::server::pd_topic::Topic>,
}
impl Engine {
    pub(crate) async fn open(config: Config, filter: FilterSpec, feed: String) -> Result<Self> {
        ensure!(enabled(&config), "invalid PD cursor binding");
        ensure!(
            !config.snapshot,
            "PD-managed feeds use incremental start_ts"
        );
        let authority = config
            .authority
            .as_ref()
            .context("PD cursor requires managed ownership")?;
        let pd = config.source_pd().await?;
        ensure!(
            feed.starts_with(&format!("{}:managed:", pd.cluster_id)),
            "source cluster changed"
        );
        let baseline = config
            .start_ts
            .context("PD cursor requires a source start_ts")?;
        config.check_baseline(baseline)?;
        let jobs = tokio::time::timeout(
            Duration::from_secs(30),
            crate::preflight::ddl_job_table(pd.clone()),
        )
        .await??;
        let mut cursor = Cursor::open(authority, &feed, pd.cluster_id, baseline).await?;
        let topic = match config.mq.as_ref() {
            Some(spec) if config.pd_sink => {
                crate::server::pd_topic::Topic::new(authority, pd.cluster_id, spec)?
            }
            _ => None,
        };
        let sink: Option<Arc<crate::mq::Sink>> = if config.pd_sink {
            let spec = config
                .mq
                .as_ref()
                .context("missing broker binding")?
                .for_capture(&config.kafka_capture_addr, config.kafka_identity.as_ref())?;
            crate::sink_plugin::require(spec.plugin_name())?;
            match spec {
                crate::mq::Spec::Kafka(spec) => {
                    let kafka =
                        Box::pin(crate::kafka::Kafka::open(*spec, &feed, None, None, None)).await?;
                    let mut record = cursor.record.clone();
                    if let Some(cluster) = record.kafka_cluster.as_ref() {
                        ensure!(
                            cluster == kafka.cluster_id(),
                            "Kafka cluster changed for an existing PD checkpoint"
                        );
                    } else {
                        record.kafka_cluster = Some(kafka.cluster_id().to_owned());
                        cursor.commit(record).await?;
                    }
                    Some(kafka)
                }
                crate::mq::Spec::Pulsar(spec) => Some(
                    Box::pin(crate::pulsar::Pulsar::open(*spec, &feed, None, None, None)).await?,
                ),
                crate::mq::Spec::Storage(spec) => Some(
                    Box::pin(crate::storage::Storage::open_pd(
                        *spec,
                        &feed,
                        config
                            .storage_dataset
                            .as_deref()
                            .context("missing storage dataset")?,
                        baseline,
                        config.checkpoint_override,
                    ))
                    .await?,
                ),
                _ => anyhow::bail!("unsupported PD cursor sink"),
            }
        } else {
            None
        };
        Ok(Self {
            config,
            feed,
            filter,
            pd,
            jobs,
            cursor,
            sink,
            topic,
        })
    }

    async fn watermark(&self, ts: u64) -> Result<u64> {
        match &self.topic {
            Some(topic) => topic.offer(&self.feed, ts).await,
            None => Ok(ts),
        }
    }

    pub(crate) async fn run(mut self, mut control: Control) -> Result<()> {
        control.configure(&self.config);
        control.bind_source(&self.pd)?;
        let mut reconnect = false;
        loop {
            if control.stopped() {
                return Ok(());
            }
            let result = async {
                if reconnect {
                    let connected = self.config.source_pd().await?;
                    crate::retry::same_cluster(
                        self.cursor.record.cluster_id,
                        connected.cluster_id,
                    )?;
                    self.pd = connected;
                    reconnect = false;
                }
                self.step(&mut control).await
            }
            .await;
            match result {
                Ok(()) => {}
                Err(error) if error.is::<crate::worker::Stopped>() => return Ok(()),
                Err(error)
                    if error.is::<crate::worker::Finished>() || crate::retry::terminal(&error) =>
                {
                    return Err(error)
                }
                Err(error) => {
                    self.config.authority.as_ref().unwrap().check().await?;
                    log::warn!("source retry from durable checkpoint: {error:#}");
                    let attempt = control.retry_delay(error).await?;
                    if !control
                        .retry_wait(
                            attempt,
                            &mut self.pd,
                            &self.feed,
                            self.cursor.record.checkpoint,
                        )
                        .await?
                    {
                        return Ok(());
                    }
                    reconnect = true;
                }
            }
        }
    }

    async fn step(&mut self, control: &mut Control) -> Result<()> {
        let cp = self.cursor.record.checkpoint;
        // Keep metadata for ineligible tables so later ADD/DROP keys can
        // change their subscriptions. This is not force-replicated delivery:
        // selected() applies the feed's actual eligibility policy to row spans.
        let mut metadata_config = self.config.clone();
        metadata_config.force_replicate = true;
        let snapshot =
            catalog::snapshot(&metadata_config, &self.filter, &mut self.pd, &self.feed, cp).await?;
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: self.filter.clone(),
            table_route: self.config.table_route.clone(),
            force_replicate: true,
            next_key: 1,
            tables: vec![],
            views: snapshot.views,
        };
        for schema in snapshot.tables {
            catalog.add(&Table::from_value(&schema, "", "")?)?;
        }
        catalog.route_tables()?;
        self.cursor.commit(self.cursor.record.clone()).await?;
        control.publish_checkpoint(cp);
        control
            .stats
            .last_synced_ts
            .fetch_max(self.cursor.record.last_synced, Ordering::Relaxed);
        control.check_finished(cp)?;
        let mut names = crate::database_names::Names::at(self.pd.clone(), cp).await?;
        let tables = selected(&catalog, self.config.force_replicate)?;
        let mut refs = tables.iter().filter(|t| t.present()).collect::<Vec<_>>();
        if let Some(sink) = &self.sink {
            for table in &refs {
                sink.register(table).await?;
            }
        }
        refs.push(&self.jobs);
        let mut puller =
            Puller::connect(&mut self.pd, &refs, cp, true, &self.feed, control).await?;
        let _inventory = ActiveInventory::enter(&control.stats, &tables);
        loop {
            control
                .maintain(&mut self.pd, &self.feed, self.cursor.record.checkpoint)
                .await?;
            let Some(resolved) = puller.next(control).await? else {
                return Ok(());
            };
            while let Some(ts) = puller.pipeline.store.first(resolved).await? {
                let before = selected(&catalog, self.config.force_replicate)?;
                let mut after = vec![];
                let mut job = None;
                loop {
                    let rows = puller
                        .pipeline
                        .store
                        .batch(ts, &after, Some(&self.jobs.prefix))
                        .await?;
                    if rows.is_empty() {
                        break;
                    }
                    after = rows.last().unwrap().key.clone();
                    for row in rows {
                        if let Some(value) = crate::ddl::read_job(&row, &self.jobs)? {
                            let filter = self.filter.compile()?;
                            let value = names.catalog_job(value, &self.pd, &filter).await?;
                            if catalog::relevant_source_job(&catalog, &filter, &value, ts)?
                                || catalog::object_job(&filter, &value).is_some()
                            {
                                ensure!(
                                    job.is_none(),
                                    "multiple relevant DDL jobs share a commit TSO"
                                );
                                job = Some(value);
                            }
                        }
                    }
                }
                // A DDL and DML may share T. Decode every old-schema row first;
                // acknowledgement covers the complete boundary, never half of T.
                let started = std::time::Instant::now();
                let rows = self
                    .consume(&before, ts, &mut puller.pipeline.store, control)
                    .await?;
                let mut next = self.cursor.record.clone();
                next.rows = next.rows.checked_add(rows).context("row count overflow")?;
                if rows > 0 {
                    next.last_synced = ts;
                }
                let mut handled_ddl = None;
                let mut dropped_schema = None;
                if let Some(job) = job {
                    let mut prepared = catalog.clone();
                    let mut changes =
                        catalog::plan_source(&mut prepared, &self.filter.compile()?, &job, ts)?;
                    let ignored = catalog::delivery(
                        &mut prepared,
                        &mut changes,
                        &job,
                        &control.event_filter,
                        false,
                    )?;
                    if !self.config.force_replicate {
                        for change in &mut changes {
                            let schema = if change.ddl.table.present() {
                                serde_json::from_str(&change.ddl.table.fingerprint)?
                            } else {
                                catalog
                                    .tables
                                    .iter()
                                    .find(|m| m.key == change.key)
                                    .context("missing pre-DDL source metadata")?
                                    .schema
                                    .clone()
                            };
                            change.execute &= crate::preflight::eligible(&schema);
                        }
                    }
                    let delivered = changes.iter().any(|c| c.execute)
                        || catalog::object_job(&self.filter.compile()?, &job).is_some() && !ignored;
                    if delivered {
                        handled_ddl = Some((
                            job["query"].as_str().unwrap_or("").to_owned(),
                            changes
                                .iter()
                                .filter(|change| change.execute)
                                .map(|change| change.ddl.table.qualified.clone())
                                .collect::<Vec<_>>(),
                        ));
                    }
                    if let Some(sink) = &self.sink {
                        self.cursor.authority.check().await?;
                        Box::pin(catalog::publish_cursor_ddl(
                            sink.as_ref(),
                            &catalog,
                            &prepared,
                            &changes,
                            ts,
                            &job,
                            &control.event_filter,
                        ))
                        .await?;
                        if job["type"] == 2 {
                            dropped_schema = catalog::object_job(&self.filter.compile()?, &job)
                                .map(str::to_owned);
                        }
                    }
                    for change in changes {
                        if change.remove {
                            prepared.tables.retain(|m| m.key != change.key);
                        } else {
                            prepared
                                .tables
                                .iter_mut()
                                .find(|m| m.key == change.key)
                                .context("missing DDL member")?
                                .set(&change.ddl.table)?;
                        }
                    }
                    if delivered {
                        if self.sink.is_none() {
                            log::debug!(
                                "BlackHoleSink: DDL Event ddl={}",
                                job["query"].as_str().unwrap_or("")
                            );
                        }
                        next.ddls = next.ddls.checked_add(1).context("DDL count overflow")?;
                        next.last_synced = ts;
                    }
                    catalog = prepared;
                }
                if let Some(sink) = &self.sink {
                    let after = selected(&catalog, self.config.force_replicate)?;
                    let names = crate::mq::checkpoint::after_ddl(
                        &before.iter().collect::<Vec<_>>(),
                        &after.iter().collect::<Vec<_>>(),
                        dropped_schema.as_deref(),
                    );
                    sink.resolved(self.watermark(ts).await?, &names).await?;
                }
                next.checkpoint = ts;
                self.cursor.commit(next).await?;
                control.stats.telemetry.record(
                    if self.sink.is_some() {
                        "message_sink"
                    } else {
                        "blackhole"
                    },
                    started.elapsed(),
                    true,
                    rows,
                    0,
                );
                // Observe the source DDL only after its fenced checkpoint is durable.
                if let Some((query, tables)) = handled_ddl {
                    log::info!("handle a ddl job jobFinishTs={ts} tables={tables:?} DDL={query:?}");
                }
                puller.pipeline.acknowledge(ts).await?;
                self.publish(control);
                if !crate::source::same_subscriptions(
                    &before,
                    &selected(&catalog, self.config.force_replicate)?,
                ) {
                    // Reopen at the committed boundary. Historical metadata
                    // gives new physical IDs and column definitions together.
                    return Ok(());
                }
            }
            if resolved > self.cursor.record.checkpoint {
                let mut next = self.cursor.record.clone();
                if let Some(sink) = &self.sink {
                    let current = selected(&catalog, self.config.force_replicate)?;
                    let names = crate::mq::checkpoint::names(&current.iter().collect::<Vec<_>>());
                    sink.resolved(self.watermark(resolved).await?, &names)
                        .await?;
                }
                next.checkpoint = resolved;
                self.cursor.commit(next).await?;
                puller.pipeline.acknowledge(resolved).await?;
                self.publish(control);
            }
            control.check_finished(self.cursor.record.checkpoint)?;
        }
    }

    fn publish(&self, control: &Control) {
        control.publish_checkpoint(self.cursor.record.checkpoint);
        control
            .stats
            .last_synced_ts
            .fetch_max(self.cursor.record.last_synced, Ordering::Relaxed);
        if self.sink.is_none() {
            log::debug!(
                "BlackHoleSink: Checkpoint Ts Event ts={}",
                self.cursor.record.checkpoint
            );
        }
    }

    async fn consume(
        &mut self,
        tables: &[Table],
        ts: u64,
        store: &mut crate::sorter::Store,
        control: &mut Control,
    ) -> Result<u64> {
        if let Some(sink) = &self.sink {
            // Publish both phases of a key change before advancing the PD
            // cursor. A failed send leaves this whole TSO available for retry.
            let mut count = 0;
            for deferred in [false, true] {
                let mut after = vec![];
                loop {
                    if control.stopped() {
                        return Err(crate::worker::Stopped.into());
                    }
                    let rows = store.batch(ts, &after, None).await?;
                    if rows.is_empty() {
                        break;
                    }
                    after = rows.last().unwrap().key.clone();
                    let mut batches = BTreeMap::<usize, Vec<_>>::new();
                    for row in rows {
                        if row.key.starts_with(&self.jobs.prefix) {
                            continue;
                        }
                        let (index, table) = tables
                            .iter()
                            .enumerate()
                            .find(|(_, t)| t.present() && t.matches_key(&row.key))
                            .context("row outside broker source catalog")?;
                        let plan = control
                            .event_filter
                            .plan(
                                table,
                                &row,
                                store,
                                &control.integrity,
                                &control.upstream,
                                control.output_raw_change_event,
                            )
                            .await?;
                        if let Some(part) = plan.emitted(&row, deferred) {
                            batches.entry(index).or_default().push(part.into_owned());
                        }
                    }
                    for (index, rows) in batches {
                        self.cursor.authority.check().await?;
                        sink.rows(&tables[index], &rows).await?;
                        count += rows.len() as u64;
                    }
                }
            }
            sink.flush_rows().await?;
            return Ok(count);
        }
        let mut count = 0_u64;
        let mut groups = BTreeMap::<(i64, u64), u64>::new();
        let mut after = vec![];
        loop {
            if control.stopped() {
                return Err(crate::worker::Stopped.into());
            }
            control
                .maintain(&mut self.pd, &self.feed, self.cursor.record.checkpoint)
                .await?;
            let rows = store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            for row in rows {
                if row.key.starts_with(&self.jobs.prefix) {
                    continue;
                }
                let table = tables
                    .iter()
                    .find(|table| table.present() && table.matches_key(&row.key))
                    .context("row is outside the blackhole Source catalog")?;
                let plan = control
                    .event_filter
                    .plan(
                        table,
                        &row,
                        store,
                        &control.integrity,
                        &control.upstream,
                        control.output_raw_change_event,
                    )
                    .await?;
                for deferred in [false, true] {
                    if let Some(part) = plan.emitted(&row, deferred) {
                        // Discard only after mounting valid values. Neither
                        // log-level filtering nor a skipped encoder proves this.
                        ensure!(part.key.len() >= 11, "invalid blackhole record key");
                        let physical =
                            (u64::from_be_bytes(part.key[1..9].try_into()?) ^ (1 << 63)) as i64;
                        let mut images = String::new();
                        for (label, raw) in [("PreRow", &part.old_value), ("Row", &part.value)] {
                            if !raw.is_empty() {
                                let values = table.wire_values(&part.key, raw)?;
                                if log::log_enabled!(log::Level::Debug) {
                                    let mode = crate::redaction::current();
                                    let row = if mode == crate::redaction::Mode::On {
                                        "?".into()
                                    } else {
                                        let row = table
                                            .log_row(&values)
                                            .unwrap_or_else(|_| "<error>".into());
                                        mode.value(&row).into_owned()
                                    };
                                    images.push_str(&format!(
                                        "{label}: {};",
                                        crate::redaction::log_text(&row)
                                    ));
                                }
                            }
                        }
                        if !images.is_empty() {
                            let kind = if part.value.is_empty() {
                                "Delete"
                            } else if part.old_value.is_empty() {
                                "Insert"
                            } else {
                                "Update"
                            };
                            log::debug!("BlackHoleSink: WriteEvents physical_table_id={} start_ts={} commit_ts={ts} rows=1 {kind}: {images}", physical, part.start_ts);
                        }
                        count = count
                            .checked_add(1)
                            .context("blackhole batch count overflow")?;
                        // Native event scanners own physical partition spans,
                        // and retain the source transaction's start timestamp.
                        *groups.entry((physical, part.start_ts)).or_default() += 1;
                    }
                }
            }
        }
        for ((physical, start), rows) in groups {
            log::debug!("BlackHoleSink: BatchRows physical_table_id={physical} start_ts={start} commit_ts={ts} rows={rows}");
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_inventory_is_scoped_to_one_puller_even_for_empty_selection() {
        let stats = Arc::new(crate::sorter::Stats::default());
        assert!(stats.blackhole_inventory.lock().unwrap().is_none());
        let first = ActiveInventory::enter(&stats, &[]);
        let before = stats.blackhole_inventory.lock().unwrap().clone().unwrap();
        assert!(before.tables.is_empty());
        drop(first);
        assert!(stats.blackhole_inventory.lock().unwrap().is_none());
        let second = ActiveInventory::enter(&stats, &[]);
        let after = stats.blackhole_inventory.lock().unwrap().clone().unwrap();
        assert_ne!(before.generation, after.generation);
        drop(second);
        assert!(stats.blackhole_inventory.lock().unwrap().is_none());
    }

    #[test]
    fn source_subscription_selection_uses_eligibility_not_metadata_decode_mode() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/preflight-catalog.json"))
                .unwrap();
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: FilterSpec {
                rules: vec!["*.*".into()],
                case_sensitive: false,
            },
            table_route: Default::default(),
            force_replicate: true,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        for name in ["pk", "nokey"] {
            let info = fixture["tables"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"]["O"] == name)
                .unwrap();
            catalog
                .add(&Table::from_value_mode(info, "selection", name, true).unwrap())
                .unwrap();
        }
        assert_eq!(
            selected(&catalog, false)
                .unwrap()
                .iter()
                .map(|t| t.name.as_str())
                .collect::<Vec<_>>(),
            ["pk"]
        );
        assert_eq!(selected(&catalog, true).unwrap().len(), 2);
        let mut info = catalog.tables[0].schema.clone();
        info["pk_is_handle"] = serde_json::json!(false);
        info["cols"][0]["type"]["Flag"] = serde_json::json!(0);
        catalog.tables[0]
            .set(&Table::from_value_mode(&info, "selection", "pk", true).unwrap())
            .unwrap();
        assert!(selected(&catalog, false).unwrap().is_empty());
        info["pk_is_handle"] = serde_json::json!(true);
        info["cols"][0]["type"]["Flag"] = serde_json::json!(4099);
        catalog.tables[0]
            .set(&Table::from_value_mode(&info, "selection", "pk", true).unwrap())
            .unwrap();
        assert_eq!(selected(&catalog, false).unwrap().len(), 1);
    }

    fn record() -> Record {
        Record {
            version: 1,
            cluster_id: 7,
            feed: "7:managed:test:feed".into(),
            baseline: 10,
            checkpoint: 20,
            rows: 2,
            ddls: 1,
            last_synced: 19,
            kafka_cluster: None,
        }
    }

    #[test]
    fn durable_cursor_rejects_wrong_source_feed_baseline_and_invalid_boundaries() {
        let original = record();
        original.validate(7, &original.feed, 10).unwrap();
        for (cluster, feed, baseline) in [
            (8, original.feed.as_str(), 10),
            (7, "other", 10),
            (7, original.feed.as_str(), 11),
        ] {
            assert!(original.validate(cluster, feed, baseline).is_err());
        }
        for (checkpoint, synced) in [(9, 0), (20, 21)] {
            let mut invalid = original.clone();
            invalid.checkpoint = checkpoint;
            invalid.last_synced = synced;
            assert!(invalid.validate(7, &original.feed, 10).is_err());
        }
        let mut value = serde_json::to_value(original).unwrap();
        value["unrecognized"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Record>(value).is_err());
    }

    #[tokio::test]
    async fn blackhole_cannot_fall_through_to_a_sql_registry() {
        let spec = crate::mq::Spec::parse("blackhole://?aa=bb", vec![]).unwrap();
        let error = crate::mq::Sink::connect(spec, "this is not a SQL URI", "feed", None)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("without a SQL registry"));
        assert!(Spec { blackhole: false }.validate().is_err());
    }

    #[tokio::test]
    #[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
    async fn checkpoint_cas_and_assignment_fencing_on_real_etcd() {
        let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
        let pd = Pd::connect(&endpoint).await.unwrap();
        let cluster = format!("blackhole-test-{}", uuid::Uuid::new_v4());
        let (failed, _failure) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let feed = format!("{}:managed:cursor-test:feed", pd.cluster_id);
        let mut first = Cursor::open(&root, &feed, pd.cluster_id, 10).await.unwrap();
        let mut stale = Cursor::open(&root, &feed, pd.cluster_id, 10).await.unwrap();
        let mut next = first.record.clone();
        next.checkpoint = 20;
        next.rows = 1;
        next.last_synced = 20;
        first.commit(next.clone()).await.unwrap();
        let error = stale.commit(next.clone()).await.unwrap_err();
        assert!(error.is::<crate::ddl::Fatal>());
        assert_eq!(stale.record.checkpoint, 10);
        assert_eq!(
            read(&root, &feed, pd.cluster_id, 10).await.unwrap(),
            Some(next.clone())
        );
        let mut regressed = next.clone();
        regressed.checkpoint = 19;
        assert!(first.commit(regressed).await.is_err());
        let old = root
            .assign("blackhole-owner-test", b"old".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut old_cursor = Cursor::open(&old, &feed, pd.cluster_id, 10).await.unwrap();
        let new = root
            .assign("blackhole-owner-test", b"new".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut successor = Cursor::open(&new, &feed, pd.cluster_id, 10).await.unwrap();
        next.checkpoint = 30;
        assert!(old_cursor.commit(next.clone()).await.is_err());
        assert_eq!(
            read(&root, &feed, pd.cluster_id, 10)
                .await
                .unwrap()
                .unwrap()
                .checkpoint,
            20
        );
        successor.commit(next.clone()).await.unwrap();
        assert_eq!(
            read(&root, &feed, pd.cluster_id, 10).await.unwrap(),
            Some(next)
        );
        remove(&root, &feed).await.unwrap();
        assert!(read(&root, &feed, pd.cluster_id, 10)
            .await
            .unwrap()
            .is_none());
        presence.close().await;
    }
}
