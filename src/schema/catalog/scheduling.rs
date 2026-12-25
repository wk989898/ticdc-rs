//! The table-trigger consumes complete DDL independently of sink backpressure.
//! Its durable cursor describes observation, never a committed sink frontier.
use super::*;
use crate::{dispatcher::schema, presence::Authority};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Mutex,
};

struct DdlPages<'a> {
    after: u64,
    resolved: u64,
    prefix: &'a [u8],
    pending: VecDeque<u64>,
}
impl<'a> DdlPages<'a> {
    fn new(after: u64, resolved: u64, prefix: &'a [u8]) -> Self {
        Self {
            after,
            resolved,
            prefix,
            pending: VecDeque::new(),
        }
    }
    async fn next(&mut self, store: &mut crate::sorter::Store) -> Result<Option<u64>> {
        if self.pending.is_empty() {
            self.pending = store
                .prefix_stamps(self.after, self.resolved, self.prefix)
                .await?
                .into();
        }
        let next = self.pending.pop_front();
        if let Some(ts) = next {
            self.after = ts;
        }
        Ok(next)
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    observed: u64,
    desired: BTreeSet<i64>,
}
fn cursor_key(feed: &str) -> String {
    format!("{feed}/schema/cursor")
}

fn descriptor(
    feed: &str,
    previous: Option<&schema::Descriptor>,
    old: Option<&Table>,
    current: Option<&Table>,
    ts: u64,
) -> Result<Option<schema::Descriptor>> {
    if previous.is_some_and(|saved| saved.observed_ts >= ts) {
        return Ok(None);
    }
    let table = current.or(old).context("schema change has no table")?;
    let discovered_ts = if current.is_some() && old.is_none() {
        Some(ts)
    } else {
        previous.and_then(|saved| saved.discovered_ts)
    };
    Ok(Some(schema::Descriptor {
        feed: feed.into(),
        source: feed
            .split(':')
            .next()
            .context("invalid source feed")?
            .parse()?,
        table_id: table.id,
        table: serde_json::from_str(&table.fingerprint)?,
        present: current.is_some(),
        observed_ts: ts,
        discovered_ts,
    }))
}

pub(crate) struct Task {
    config: Config,
    feed: String,
    filter: Spec,
    owner: String,
    report: Arc<Mutex<Value>>,
    redo: Option<(crate::redo::Location, String)>,
    recovery: tokio::sync::Mutex<crate::redo::retirement::RecoveryScanner>,
    schema_client: tokio::sync::OnceCell<reqwest::Client>,
}
impl Drop for Task {
    fn drop(&mut self) {
        self.report.lock().unwrap()["table_trigger"]["state"] = json!("stopped");
    }
}
impl Task {
    pub(crate) fn new(
        config: &Config,
        feed: &str,
        filter: Spec,
        owner: &str,
        report: Arc<Mutex<Value>>,
    ) -> Self {
        let root = config
            .authority
            .as_ref()
            .expect("managed table-trigger authority");
        report.lock().unwrap()["table_trigger"] = json!({"feed":feed,"capture":owner,
            "parent":root.epoch,"instance":root.epoch,"state":"registered","session_revision":0});
        Self {
            config: config.clone(),
            feed: feed.into(),
            filter,
            owner: owner.into(),
            report,
            redo: None,
            recovery: tokio::sync::Mutex::default(),
            schema_client: tokio::sync::OnceCell::new(),
        }
    }
    pub(crate) fn with_redo(mut self, location: crate::redo::Location, owner: String) -> Self {
        self.redo = Some((location, owner));
        let mut report = self.report.lock().unwrap();
        report["table_trigger"]["kind"] = json!("redo-ddl-observer");
        report["table_trigger"]
            .as_object_mut()
            .unwrap()
            .remove("instance");
        drop(report);
        self
    }
    async fn published(&self) -> Result<Option<crate::redo::Meta>> {
        let Some((location, owner)) = &self.redo else {
            return Ok(None);
        };
        let meta = crate::redo::managed::meta(location, owner)
            .await?
            .context("redo table-trigger archive is initializing")?;
        ensure!(
            meta.capture["owner"] == *owner && !meta.capture["catalog"].is_null(),
            "redo table-trigger baseline is absent or foreign"
        );
        Ok(Some(meta))
    }
    pub(crate) async fn run(mut self) -> Result<()> {
        let root = self
            .config
            .authority
            .as_ref()
            .context("table-trigger root absent")?
            .clone();
        if self.redo.is_some() {
            loop {
                root.check().await?;
                match self.published().await {
                    Ok(Some(meta)) => {
                        self.feed = crate::redo::discovery::feed(&meta)?;
                        break;
                    }
                    Ok(None) => unreachable!(),
                    Err(error) => {
                        self.report.lock().unwrap()["table_trigger"]["error"] =
                            json!(format!("{error:#}"))
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            self.report.lock().unwrap()["table_trigger"]["namespace"] = json!(self.feed);
        }
        let namespace = schema::session_key(&self.feed);
        let session = root
            .assign(
                &namespace,
                serde_json::to_vec(&json!({"feed":self.feed,
            "parent":root.epoch,"source":self.feed.split(':').next(),"capture":self.owner,
            "coordinator":root.capture_id,"coordinator_epoch":root.coordinator_epoch}))?,
                &self.owner,
            )
            .await?;
        let writer = root.bind_assignment(&namespace, session.epoch).await?;
        self.report.lock().unwrap()["table_trigger"]["session_revision"] = json!(session.epoch);
        let mut config = self.config.clone();
        config.authority = Some(session.clone());
        config.gc_revision = Some(session.epoch);
        config.span_sinks = false;
        config.region_split = None;
        config.syncpoint = None;
        config.sorter.memory_quota_bytes = config.sorter.memory_quota_bytes.min(8 << 20);
        config.sorter.disk_quota_bytes = config.sorter.disk_quota_bytes.min(128 << 20);
        config.sorter_dir = config
            .sorter_dir
            .as_ref()
            .map(|directory| directory.join("table-trigger"));
        loop {
            writer.check().await?;
            let result = Box::pin(self.observe(&config, &writer, &namespace, session.epoch)).await;
            if let Err(error) = result {
                writer.check().await?;
                if crate::retry::terminal(&error) {
                    return Err(error);
                }
                let mut report = self.report.lock().unwrap();
                report["table_trigger"]["state"] = json!("retrying");
                report["table_trigger"]["error"] = json!(format!("{error:#}"));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
    async fn observe(
        &self,
        config: &Config,
        root: &Authority,
        namespace: &str,
        session_revision: u64,
    ) -> Result<()> {
        // Reconstruct from committed physical history, then replay from the
        // published checkpoint on every reconnect. Redo reads its source
        // catalog from the archive and never opens a downstream SQL session.
        // A future cursor cannot replace the baseline or conceal an update.
        let mut published_meta = self.published().await?;
        let mut down = None;
        let (checkpoint, mut catalog) = if let Some(meta) = &published_meta {
            ensure!(
                crate::redo::discovery::feed(meta)? == self.feed,
                "redo observation archive changed"
            );
            (
                meta.resolved,
                serde_json::from_value::<Catalog>(meta.capture["catalog"].clone())?,
            )
        } else {
            let mut connection =
                MySqlConnection::connect_with(&config.tls.sql_options(&config.downstream)?).await?;
            let (checkpoint, _) = load(&mut connection, &self.feed).await?;
            let catalog = physical_catalog(&mut connection, &self.feed, checkpoint).await?;
            down = Some(connection);
            (
                config.recovery_checkpoint(&self.feed, checkpoint).await?,
                catalog,
            )
        };
        catalog.table_route = Default::default();
        let mut pd = config.connect_pd().await?;
        let gc = format!("{namespace}/gc/{session_revision}");
        pd.protect(&gc, checkpoint).await?;
        let (stop, mut control) = Control::new(config.upstream.clone());
        control.configure(config);
        let result = Box::pin(async {
            let http = config.tls.http().timeout(Duration::from_secs(5)).build()?;
            let mut url = reqwest::Url::parse(&config.status)?;
            url.path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid STATUS URL"))?
                .clear()
                .extend(["schema", "mysql", "tidb_ddl_job"]);
            let jobs = Table::load(&http, url.as_str(), "mysql", "tidb_ddl_job").await?;
            let mut names = crate::database_names::Names::at(pd.clone(), checkpoint).await?;
            let stream = if let Some(meta) = &published_meta {
                crate::redo::discovery::subscription(meta)?
            } else {
                namespace.to_owned()
            };
            let mut puller =
                Puller::connect(&mut pd, &[&jobs], checkpoint, true, &stream, &mut control).await?;
            let filter = self.filter.compile()?;
            let saved = root.assignment(&cursor_key(&self.feed)).await?;
            let mut cursor = saved
                .as_ref()
                .map(|(bytes, _)| serde_json::from_slice::<Cursor>(bytes))
                .transpose()?
                .unwrap_or_default();
            let mut cursor_revision = saved.map_or(0, |(_, revision)| revision);
            let mut scheduled = tokio::time::Instant::now() - Duration::from_secs(1);
            let mut sink_checkpoint = checkpoint;
            loop {
                root.check().await?;
                crate::failpoints::value("ticdc-rs/table-trigger/BeforeObserve").await;
                // Pin replay history rather than advertising this observer's
                // later watermark to the sink's GC service.
                control
                    .maintain(
                        &mut pd,
                        &gc,
                        sink_checkpoint.min(puller.pipeline.checkpoint),
                    )
                    .await?;
                if scheduled.elapsed() >= Duration::from_millis(500) {
                    sink_checkpoint = if let Some(down) = &mut down {
                        let barrier =
                            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                                .bind(&self.feed)
                                .fetch_one(down)
                                .await?;
                        config.recovery_checkpoint(&self.feed, barrier).await?
                    } else {
                        published_meta = self.published().await?;
                        let meta = published_meta
                            .as_ref()
                            .context("redo published baseline disappeared")?;
                        ensure!(
                            crate::redo::discovery::feed(meta)? == self.feed,
                            "redo observation archive changed"
                        );
                        meta.resolved
                    };
                    let desired = cursor.desired.len();
                    self.schedule(
                        root,
                        &mut cursor,
                        sink_checkpoint,
                        session_revision,
                        published_meta.as_ref(),
                    )
                    .await?;
                    if cursor.desired.len() != desired {
                        cursor_revision = self.save_cursor(root, &cursor, cursor_revision).await?;
                    }
                    scheduled = tokio::time::Instant::now();
                }
                if config.target_ts != 0 && puller.pipeline.checkpoint >= config.target_ts {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                let Some(resolved) = puller.next(&mut control).await? else {
                    continue;
                };
                let resolved = control.frontier(resolved);
                let mut stamps = DdlPages::new(puller.pipeline.checkpoint, resolved, &jobs.prefix);
                while let Some(ts) = stamps.next(&mut puller.pipeline.store).await? {
                    let mut after = Vec::new();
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
                            if let Some(job) = ddl::read_job(&row, &jobs)? {
                                let job = names.job(job)?;
                                let before = catalog.tables()?;
                                let changes = plan_source(&mut catalog, &filter, &job, ts)
                                    .map_err(|error| {
                                        error.context(Fatal(format!("table-trigger DDL at {ts}")))
                                    })?;
                                for change in changes {
                                    if change.remove {
                                        catalog.tables.retain(|member| member.key != change.key);
                                    } else {
                                        catalog
                                            .tables
                                            .iter_mut()
                                            .find(|member| member.key == change.key)
                                            .context("table-trigger member absent")?
                                            .set(&change.ddl.table)?;
                                    }
                                }
                                self.descriptors(
                                    root,
                                    &before,
                                    &catalog.tables()?,
                                    ts,
                                    &mut cursor,
                                )
                                .await?;
                            }
                        }
                    }
                    cursor.observed = cursor.observed.max(ts);
                    cursor_revision = self.save_cursor(root, &cursor, cursor_revision).await?;
                    puller.pipeline.acknowledge(ts).await?;
                    control
                        .maintain(
                            &mut pd,
                            &gc,
                            sink_checkpoint.min(puller.pipeline.checkpoint),
                        )
                        .await?;
                }
                if resolved > puller.pipeline.checkpoint {
                    cursor.observed = cursor.observed.max(resolved);
                    // The descriptor writes precede this cursor. Recovery
                    // replays from the sink, making an interrupted group safe.
                    cursor_revision = self.save_cursor(root, &cursor, cursor_revision).await?;
                    puller.pipeline.acknowledge(resolved).await?;
                }
                let mut report = self.report.lock().unwrap();
                report["table_trigger"]["state"] = json!("running");
                report["table_trigger"]["observed"] = json!(cursor.observed);
                let frontier = if self.redo.is_some() {
                    "published_resolved"
                } else {
                    "sink_checkpoint"
                };
                report["table_trigger"][frontier] = json!(sink_checkpoint);
                report["table_trigger"]["pending_tables"] = json!(cursor.desired.len());
                report["table_trigger"]
                    .as_object_mut()
                    .unwrap()
                    .remove("error");
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        })
        .await;
        drop(stop);
        // The service name includes this root's unique session revision.
        // Cleanup can never revoke a successor maintainer's GC protection.
        if let Err(error) = pd.release(&gc).await {
            log::debug!("table-trigger GC cleanup: {error:#}");
        }
        result
    }
    async fn save_cursor(&self, root: &Authority, cursor: &Cursor, revision: u64) -> Result<u64> {
        let key = cursor_key(&self.feed);
        Ok(root
            .bind_assignment(&key, revision)
            .await?
            .assign(&key, serde_json::to_vec(cursor)?, &self.owner)
            .await?
            .epoch)
    }
    async fn descriptors(
        &self,
        root: &Authority,
        before: &[Table],
        after: &[Table],
        ts: u64,
        cursor: &mut Cursor,
    ) -> Result<()> {
        let ids = before
            .iter()
            .chain(after)
            .filter(|table| table.present())
            .map(|table| table.id)
            .collect::<BTreeSet<_>>();
        for id in ids {
            let old = before
                .iter()
                .find(|table| table.id == id && table.present());
            let current = after.iter().find(|table| table.id == id && table.present());
            if old.map(|table| &table.fingerprint) == current.map(|table| &table.fingerprint) {
                continue;
            }
            cursor.desired.insert(id);
            let key = schema::descriptor_key(&self.feed, id);
            let saved = root.assignment(&key).await?;
            let previous = saved
                .as_ref()
                .map(|(bytes, _)| serde_json::from_slice::<schema::Descriptor>(bytes))
                .transpose()?;
            let Some(descriptor) = descriptor(&self.feed, previous.as_ref(), old, current, ts)?
            else {
                continue;
            };
            root.bind_assignment(&key, saved.map_or(0, |(_, revision)| revision))
                .await?
                .assign(&key, serde_json::to_vec(&descriptor)?, &self.owner)
                .await?;
        }
        Ok(())
    }
    async fn schedule(
        &self,
        root: &Authority,
        cursor: &mut Cursor,
        sink: u64,
        session_revision: u64,
        redo: Option<&crate::redo::Meta>,
    ) -> Result<()> {
        let mut committed = Vec::new();
        if let (Some(meta), Some((location, _))) = (redo, &self.redo) {
            if let Err(error) =
                crate::redo::retirement::reclaim_committed(root, location, meta).await
            {
                root.check().await?;
                log::debug!(
                    "retained redo cleanup deferred feed={}: {error:#}",
                    self.feed
                );
            }
        }
        if let (Some(meta), Some((location, _))) = (redo, &self.redo) {
            if let Err(error) = self.recovery.lock().await.run(root, location, meta).await {
                root.check().await?;
                log::debug!(
                    "retained redo recovery deferred feed={}: {error:#}",
                    self.feed
                );
            }
        }
        for id in &cursor.desired {
            let Some((bytes, revision)) = root
                .assignment(&schema::descriptor_key(&self.feed, *id))
                .await?
            else {
                continue;
            };
            let descriptor: schema::Descriptor = serde_json::from_slice(&bytes)?;
            if descriptor.observed_ts <= sink {
                committed.push(*id);
                continue;
            }
            if !descriptor.present {
                if let (Some(meta), Some((location, _))) = (redo, &self.redo) {
                    if let Err(error) = crate::redo::retirement::prepare(
                        root,
                        location,
                        meta,
                        &descriptor,
                        revision,
                        session_revision,
                    )
                    .await
                    {
                        root.check().await?;
                        log::debug!(
                            "table-trigger Remove retry feed={} table={id}: {error:#}",
                            self.feed
                        );
                    }
                }
            }
            if descriptor.present && descriptor.discovered_ts.is_some_and(|ts| ts > sink) {
                let result = if let Some(meta) = redo {
                    crate::redo::discovery::prepare(
                        root,
                        &self.config,
                        meta,
                        &descriptor,
                        revision,
                        session_revision,
                    )
                    .await
                } else {
                    schema::prepare(
                        root,
                        &self.config,
                        &self.feed,
                        &descriptor,
                        revision,
                        session_revision,
                        &self.schema_client,
                    )
                    .await
                };
                if let Err(error) = result {
                    root.check().await?;
                    log::debug!(
                        "table-trigger Create retry feed={} table={id}: {error:#}",
                        self.feed
                    );
                }
            }
        }
        for id in committed {
            cursor.desired.remove(&id);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "scheduling/tests.rs"]
mod tests;
