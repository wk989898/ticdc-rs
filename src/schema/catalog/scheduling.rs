//! The table-trigger consumes complete DDL independently of sink backpressure.
//! Its durable cursor describes observation, never a committed sink frontier.
use super::*;
use crate::compat::collections::BTreeSet;
use crate::{dispatcher::schema, presence::Authority};
use std::{collections::VecDeque, sync::Mutex};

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

// Only the empty tail after all DDL pages have been drained is eligible.
// Keep the reported observation at the last durable cursor until we save
// and acknowledge that tail. Reconnection always starts at the sink.
fn save_empty_tail(
    native_sql: bool,
    elapsed: Option<Duration>,
    resolved: u64,
    target: u64,
) -> bool {
    !native_sql
        || (target != 0 && resolved >= target)
        || elapsed.is_none_or(|age| age >= Duration::from_millis(500))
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
        config.sorter.disk_quota_bytes = config.sorter.disk_budget().min(128 << 20);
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
        } else if config.native_sql() {
            let (ts, catalog) = super::native::current(config, &self.feed)
                .await?
                .context("SQL catalog not initialized")?;
            (config.recovery_checkpoint(&self.feed, ts).await?, catalog)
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
            let jobs = crate::preflight::ddl_job_table(pd.clone()).await?;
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
            let mut last_save: Option<tokio::time::Instant> = None;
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
                    sink_checkpoint = if config.native_sql() {
                        config
                            .recovery_checkpoint(&self.feed, sink_checkpoint)
                            .await?
                    } else if let Some(down) = &mut down {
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
                                let job = names.catalog_job(job, &pd, &filter).await?;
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
                    last_save = Some(tokio::time::Instant::now());
                    puller.pipeline.acknowledge(ts).await?;
                    control
                        .maintain(
                            &mut pd,
                            &gc,
                            sink_checkpoint.min(puller.pipeline.checkpoint),
                        )
                        .await?;
                }
                if resolved > puller.pipeline.checkpoint
                    && save_empty_tail(
                        config.native_sql() && self.redo.is_none(),
                        last_save.map(|at| at.elapsed()),
                        resolved,
                        config.target_ts,
                    )
                {
                    cursor.observed = cursor.observed.max(resolved);
                    // The descriptor writes precede this cursor. Recovery
                    // replays from the sink, making an interrupted group safe.
                    cursor_revision = self.save_cursor(root, &cursor, cursor_revision).await?;
                    last_save = Some(tokio::time::Instant::now());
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
mod tests {
    use super::*;

    #[test]
    fn native_empty_cursor_saves_the_first_periodic_and_target_observations() {
        let recent = Some(Duration::from_millis(499));
        assert!(save_empty_tail(true, None, 10, 0));
        assert!(!save_empty_tail(true, recent, 20, 0));
        assert!(!save_empty_tail(true, recent, 20, 21));
        assert!(save_empty_tail(true, recent, 21, 21));
        assert!(save_empty_tail(true, recent, 22, 21));
        assert!(save_empty_tail(
            true,
            Some(Duration::from_millis(500)),
            20,
            0
        ));
        assert!(save_empty_tail(false, recent, 20, 0));
    }

    #[tokio::test]
    async fn table_trigger_drains_every_bounded_ddl_page_before_advancing_resolved() {
        use crate::cdcpb::event::Row;
        let base: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut info = base["binlog"]["TableInfo"].clone();
        info["id"] = json!(145);
        info["name"] = json!({"O":"t","L":"t"});
        let table = Table::from_value(&info, "test", "t").unwrap();
        let mut catalog: Catalog=serde_json::from_value(json!({"catalog_version":1,"filter":{"rules":["test.*"],"case_sensitive":false},"next_key":1,"tables":[],"views":[]})).unwrap();
        catalog.add(&table).unwrap();
        let filter = catalog.filter.compile().unwrap();
        let mut schema = info.clone();
        schema["id"] = json!(1);
        schema["cols"][1]["name"]["O"] = json!("job_meta");
        schema["cols"][1]["id"] = json!(5);
        let jobs = Table::from_value(&schema, "mysql", "tidb_ddl_job").unwrap();
        let root = std::env::temp_dir().join(format!("trigger-pages-{}", uuid::Uuid::new_v4()));
        let mut store = crate::sorter::Store::open(
            &root,
            "trigger-pages",
            crate::sorter::Spec {
                memory_quota_bytes: 1 << 20,
                disk_quota_bytes: 8 << 20,
            },
            Default::default(),
        )
        .await
        .unwrap();
        let row = |job: &Value, ts: u64| {
            let data = job.to_string();
            let mut value = vec![128, 0, 1, 0, 0, 0, 5];
            value.extend_from_slice(&(data.len() as u16).to_le_bytes());
            value.extend_from_slice(data.as_bytes());
            let mut key = jobs.prefix.clone();
            key.extend_from_slice(&ts.to_be_bytes());
            Row {
                key,
                value,
                commit_ts: ts,
                start_ts: ts - 1,
                op_type: 1,
                ..Default::default()
            }
        };
        // Pending DDL updates are real rows too. They can fill several timestamp
        // pages before the completed incarnation changes arrive in the interval.
        for ts in 100..400 {
            store
                .committed(&row(&json!({"state":1,"type":11}), ts))
                .await
                .unwrap();
        }
        for (ts, kind, old, new, query) in [
            (400, 11, 145, 171, "TRUNCATE TABLE test.t"),
            (401, 4, 171, 171, "DROP TABLE test.t"),
            (402, 3, 179, 179, "CREATE TABLE test.t(id INT PRIMARY KEY)"),
            (403, 4, 179, 179, "DROP TABLE test.t"),
            (404, 25, 179, 179, "RECOVER TABLE test.t"),
            (405, 11, 179, 187, "TRUNCATE TABLE test.t"),
            (406, 4, 187, 187, "DROP TABLE test.t"),
        ] {
            let mut post = info.clone();
            post["id"] = json!(new);
            let job = json!({"id":ts,"state":4,"type":kind,"table_id":old,"schema_name":"test","query":query,"binlog":{"TableInfo":post}});
            store.committed(&row(&job, ts)).await.unwrap();
        }
        assert_eq!(
            store
                .prefix_stamps(99, 405, &jobs.prefix)
                .await
                .unwrap()
                .len(),
            128
        );
        // An interrupted observer retires only its actual prefix. Restarting
        // from that prefix must still visit all later pages, in order.
        let mut first = DdlPages::new(99, 405, &jobs.prefix);
        let mut checkpoint = 99;
        for _ in 0..31 {
            let ts = first.next(&mut store).await.unwrap().unwrap();
            assert!(ddl::read_job(
                &store.batch(ts, &[], Some(&jobs.prefix)).await.unwrap()[0],
                &jobs
            )
            .unwrap()
            .is_none());
            store.acknowledge(ts).await.unwrap();
            checkpoint = ts;
        }
        drop(first);
        assert_eq!(checkpoint, 130);
        let mut pages = DdlPages::new(checkpoint, 405, &jobs.prefix);
        let mut completed = Vec::new();
        while let Some(ts) = pages.next(&mut store).await.unwrap() {
            assert!(ts > checkpoint && ts <= 405);
            for row in store.batch(ts, &[], Some(&jobs.prefix)).await.unwrap() {
                if let Some(job) = ddl::read_job(&row, &jobs).unwrap() {
                    for change in plan_source(&mut catalog, &filter, &job, ts).unwrap() {
                        assert!(!change.remove);
                        catalog
                            .tables
                            .iter_mut()
                            .find(|member| member.key == change.key)
                            .unwrap()
                            .set(&change.ddl.table)
                            .unwrap();
                    }
                    completed.push(ts);
                }
            }
            store.acknowledge(ts).await.unwrap();
            checkpoint = ts;
        }
        assert_eq!(catalog.tables().unwrap()[0].id,187,"all late TRUNCATE/DROP/CREATE/RECOVER transitions must precede resolved acknowledgement");
        assert_eq!(completed, vec![400, 401, 402, 403, 404, 405]);
        assert_eq!(checkpoint, 405);
        assert!(store
            .prefix_stamps(99, 405, &jobs.prefix)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.first(406).await.unwrap(), Some(406));
        let remaining = store.batch(406, &[], Some(&jobs.prefix)).await.unwrap();
        let next = ddl::read_job(&remaining[0], &jobs).unwrap().unwrap();
        assert_eq!(
            plan_source(&mut catalog.clone(), &filter, &next, 406)
                .unwrap()
                .len(),
            1
        );
        let mut missing = catalog.clone();
        missing.tables.clear();
        assert!(plan_source(&mut missing, &filter, &next, 406)
            .err()
            .unwrap()
            .to_string()
            .contains("unsupported table-discovery DDL 4"));
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn replay_preserves_future_descriptors_and_recovery_starts_a_new_lifecycle() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let feed = "7:managed:controller:feed";
        let create = descriptor(feed, None, None, Some(&table), 100)
            .unwrap()
            .unwrap();
        assert_eq!(create.discovered_ts, Some(100));
        let altered = descriptor(feed, Some(&create), Some(&table), Some(&table), 200)
            .unwrap()
            .unwrap();
        assert_eq!(altered.discovered_ts, Some(100));
        assert!(descriptor(feed, Some(&altered), None, Some(&table), 100)
            .unwrap()
            .is_none());
        let dropped = descriptor(feed, Some(&altered), Some(&table), None, 300)
            .unwrap()
            .unwrap();
        assert!(!dropped.present);
        assert_eq!(dropped.table_id, table.id);
        let recovered = descriptor(feed, Some(&dropped), None, Some(&table), 400)
            .unwrap()
            .unwrap();
        assert!(recovered.present);
        assert_eq!(recovered.discovered_ts, Some(400));
        // A table already in committed history never becomes a speculative
        // CREATE just because the observer sees its first ALTER or DROP.
        let baseline = descriptor(feed, None, Some(&table), Some(&table), 500)
            .unwrap()
            .unwrap();
        assert_eq!(baseline.discovered_ts, None);
    }
}
