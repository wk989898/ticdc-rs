//! Read a separate managed source stream and retain every pre-DROP row frame.
//! Complete coverage is durable source evidence, not permission to close yet.
use super::protocol::{Fact, Target};
use super::{hash, read, store, Command, Keeper, Scope};
use crate::compat::collections::BTreeSet;
use crate::{
    catalog::{self, Catalog},
    codec::Table,
    ddl,
    presence::Authority,
    redo::{
        archive::Meta,
        codec::{self, Record},
        distributed::{Routing, Written},
        managed, Compression, Location,
    },
    source::{Pd, Puller},
    worker::{Config, Control},
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{fs, path::PathBuf, time::Duration};

const MAX_ROWS: usize = 4096;
const MAX_BYTES: u64 = 32 << 20;
const MAX_SEGMENTS: usize = 256;
const MAX_COVERAGE: u64 = 1 << 20;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Reference {
    pub name: String,
    pub index_sha: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::redo) struct Coverage {
    pub(super) version: u8,
    pub scope: Scope,
    pub fact_key: String,
    pub fact_revision: u64,
    pub target: Target,
    pub source_resolved: u64,
    pub published_through: u64,
    pub drop_job_sha: String,
    pub rows: usize,
    pub decoded_bytes: u64,
    pub segments: Vec<Reference>,
}
impl Coverage {
    pub fn verify(
        &self,
        location: &Location,
        command: &Command,
        fact: &Fact,
        meta: &Meta,
    ) -> Result<Keeper> {
        command.target.validate(fact, meta)?;
        ensure!(
            self.fact_key == command.fact_key
                && self.fact_revision == command.fact_revision
                && self.target.same_physical(&command.target),
            "complete coverage does not authorize this physical target"
        );
        self.verify_source(location, fact, meta)
    }
    pub fn verify_source(&self, location: &Location, fact: &Fact, meta: &Meta) -> Result<Keeper> {
        let table = fact.validate(meta)?;
        self.target.validate(fact, meta)?;
        ensure!(
            !location.s3
                && self.version == 1
                && self.fact_key == fact.key()?
                && self.fact_revision > 0
                && self.scope.owner == fact.owner
                && self.scope.archive == fact.archive
                && self.scope.table == table.id
                && self.scope.fingerprint == table.fingerprint
                && Some(&self.scope.span) == self.target.work.shape.span.as_ref()
                && self.scope.after == fact.after
                && self.scope.before == fact.drop_ts
                && self.source_resolved >= fact.drop_ts
                && super::digest(&self.drop_job_sha)
                && self.published_through >= fact.after
                && self.published_through <= meta.resolved
                && self.rows <= MAX_ROWS
                && self.decoded_bytes <= MAX_BYTES
                && self.segments.len() <= MAX_SEGMENTS,
            "invalid complete redo source coverage"
        );
        let keeper = Keeper::new(&location.root, self.scope.clone(), &table)?;
        let mut rows = 0;
        let mut bytes = 0_u64;
        let mut names = BTreeSet::new();
        let mut frames = BTreeSet::new();
        for reference in &self.segments {
            ensure!(
                names.insert(&reference.name),
                "duplicate retained segment reference"
            );
            let segment = keeper.load(&table, &reference.name, &reference.index_sha)?;
            ensure!(
                segment.written.capture == self.target.work.capture,
                "foreign retained Writer acknowledgement"
            );
            for frame in &segment.frames {
                ensure!(
                    frames.insert(frame.sha.clone()),
                    "duplicate retained source frame"
                );
            }
            rows += segment.frames.len();
            bytes = bytes
                .checked_add(segment.decoded_size)
                .context("retained byte count overflow")?;
        }
        ensure!(
            rows == self.rows && bytes == self.decoded_bytes,
            "retained source coverage totals changed"
        );
        Ok(keeper)
    }
    pub fn path(&self, root: &std::path::Path) -> Result<PathBuf> {
        let table = Table::from_value(&serde_json::from_str(&self.scope.fingerprint)?, "", "")?;
        Ok(Keeper::new(root, self.scope.clone(), &table)?
            .directory
            .join("coverage.json"))
    }
}

// Every attempt has its own namespace and GC service. Cancellation after an
// uncertain Protect RPC still releases only that attempt, never a successor.
struct Pin {
    pd: Option<Pd>,
    name: String,
}
impl Pin {
    async fn close(&mut self) {
        if let Some(pd) = &mut self.pd {
            match pd.release(&self.name).await {
                Ok(()) => {
                    self.pd.take();
                }
                Err(error) => log::debug!("retirement GC release: {error:#}"),
            }
        }
    }
}
impl Drop for Pin {
    fn drop(&mut self) {
        if let Some(mut pd) = self.pd.take() {
            let name = self.name.clone();
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                runtime.spawn(async move {
                    let _ = tokio::time::timeout(Duration::from_secs(6), pd.release(&name)).await;
                });
            }
        }
    }
}
struct Attempt {
    keeper: Keeper,
    writes: Vec<Written>,
    referenced: bool,
}

// A complete private certificate is still owned by this attempt until an
// index commit may reference it. Cancellation before that point must clean it.
pub(in crate::redo) struct Retention(Attempt);
impl Retention {
    pub(super) fn recovered(keeper: Keeper) -> Self {
        Self(Attempt {
            keeper,
            writes: Vec::new(),
            referenced: true,
        })
    }
    pub(super) fn preserve(&mut self) {
        self.0.referenced = true;
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(
            self.keeper
                .root
                .join("retirement-sorter")
                .join(&self.keeper.scope.attempt),
        );
        if self.referenced {
            return;
        }
        for written in &self.writes {
            let path = self.keeper.root.join(format!("{}.pending", written.name));
            if read(&path, written.size).is_ok_and(|bytes| {
                bytes.len() as u64 == written.size && hash(&bytes) == written.sha
            }) {
                let _ = fs::remove_file(path);
            }
        }
        // A random attempt is never reused by its successor. Its certificate
        // cannot be indexed yet, so all its copies still belong to this task.
        let _ = fs::remove_dir_all(&self.keeper.directory);
    }
}

fn eligible(meta: &Meta, table: &Table) -> Result<()> {
    let event_filter: crate::event_filter::Spec = serde_json::from_value(
        meta.capture
            .get("event_filter")
            .cloned()
            .unwrap_or_else(|| json!({})),
    )?;
    let integrity: crate::integrity::Spec = serde_json::from_value(
        meta.capture
            .get("integrity")
            .cloned()
            .unwrap_or_else(|| json!({})),
    )?;
    let catalog: Catalog = serde_json::from_value(meta.capture["catalog"].clone())?;
    ensure!(meta.capture["snapshot_done"] == true && table.integer && table.audit.is_empty()
        && !table.filtered_data && !table.deferred_validation
        && event_filter.is_default() && integrity.is_default()
        && meta.capture["output_raw_change_event"] != true && meta.capture["bdr_mode"] != true
        && catalog.table_route.is_empty(),
        "independent redo drain requires a completed snapshot, stable integer handles and supported row semantics");
    Ok(())
}

pub(in crate::redo) async fn run(
    base: &Config,
    root: &Authority,
    command: &Command,
    fact: &Fact,
) -> Result<(Coverage, Retention)> {
    // Retirement facts predate persisted keyspace provenance. Never replay a
    // scoped archive through their Classic source transport.
    ensure!(
        base.keyspace.is_none(),
        "scoped independent redo retirement requires persisted keyspace provenance"
    );
    root.check().await?;
    ensure!(
        root.epoch == command.target.work.parent_epoch,
        "retirement source authority has a different parent"
    );
    let location = Location::parse(&command.uri)?;
    ensure!(!location.s3, "independent redo drain requires file storage");
    let meta = managed::meta(&location, &fact.owner)
        .await?
        .context("retirement archive absent")?;
    let table = fact.validate(&meta)?;
    eligible(&meta, &table)?;
    ensure!(
        meta.resolved < fact.drop_ts,
        "source DROP is already canonically published"
    );
    let scope = Scope {
        attempt: uuid::Uuid::new_v4().to_string(),
        owner: fact.owner.clone(),
        archive: fact.archive.clone(),
        table: table.id,
        fingerprint: table.fingerprint.clone(),
        span: command
            .target
            .work
            .shape
            .span
            .clone()
            .context("retiring source range absent")?,
        after: fact.after,
        before: fact.drop_ts,
    };
    let namespace = format!("{}/retire/{}", fact.owner, scope.attempt);
    ensure!(
        namespace.len() <= 512,
        "retirement source namespace exceeds limit"
    );
    let keeper = Keeper::new(&location.root, scope.clone(), &table)?;
    let mut attempt = Attempt {
        keeper,
        writes: Vec::new(),
        referenced: false,
    };
    let pd = base.connect_pd().await?;
    ensure!(
        pd.cluster_id == fact.source,
        "retirement source PD belongs to another cluster"
    );
    let mut pin = Pin {
        pd: Some(pd),
        name: format!("{namespace}/gc"),
    };
    let result = Box::pin(async {
        let pd = pin.pd.as_mut().unwrap();
        pd.protect(&pin.name, fact.after).await?;
        let mut config = base.clone();
        config.authority = Some(root.clone());
        config.gc_revision = None;
        config.snapshot = false;
        config.start_ts = Some(fact.after);
        config.target_ts = 0;
        config.span_sinks = false;
        config.region_split = None;
        config.syncpoint = None;
        config.event_filter = Default::default();
        config.integrity = Default::default();
        config.output_raw_change_event = false;
        config.table_route = Default::default();
        config.sorter.memory_quota_bytes = config.sorter.memory_quota_bytes.min(8 << 20);
        config.sorter.disk_quota_bytes = config.sorter.disk_budget().min(128 << 20);
        config.sorter_dir = Some(location.root.join("retirement-sorter").join(&scope.attempt));
        let (_stop, mut control) = Control::new(config.upstream.clone());
        control.configure(&config);
        control.configure_redo_collector(crate::source::collector_batch::Spec::redo_count(
            &meta.capture["collector_batch_count"],
        )?)?;
        let http = base.tls.http().timeout(Duration::from_secs(5)).build()?;
        let mut endpoint = reqwest::Url::parse(&base.status)?;
        endpoint
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid source status URL"))?
            .clear()
            .extend(["schema", "mysql", "tidb_ddl_job"]);
        let jobs = Table::load(&http, endpoint.as_str(), "mysql", "tidb_ddl_job").await?;
        let mut names = crate::database_names::Names::at(pd.clone(), fact.after).await?;
        let mut catalog: Catalog = serde_json::from_value(meta.capture["catalog"].clone())?;
        let filter = catalog.filter.compile()?;
        let mut puller = Puller::connect(
            pd,
            &[&table, &jobs],
            fact.after,
            true,
            &namespace,
            &mut control,
        )
        .await?;
        let routing = Routing::load(
            root,
            &command.target.work.namespace(),
            &location,
            &fact.owner,
        )
        .await?;
        let destination = routing.retirement_target(&command.target)?;
        let compression: Compression = serde_json::from_value(
            meta.capture
                .get("compression")
                .cloned()
                .unwrap_or_else(|| json!("none")),
        )?;
        let zone = meta.capture["native_timezone"]
            .as_str()
            .map(crate::sql_timestamp::zone)
            .transpose()?
            .unwrap_or(chrono_tz::UTC);
        let mut coverage = Coverage {
            version: 1,
            scope,
            fact_key: command.fact_key.clone(),
            fact_revision: command.fact_revision,
            target: command.target.clone(),
            source_resolved: 0,
            published_through: fact.after,
            drop_job_sha: String::new(),
            rows: 0,
            decoded_bytes: 0,
            segments: Vec::new(),
        };
        let mut scanned = 0_usize;
        while puller.pipeline.checkpoint < fact.drop_ts {
            root.check().await?;
            control.maintain(pd, &pin.name, fact.after).await?;
            let Some(resolved) = puller.next(&mut control).await? else {
                continue;
            };
            let resolved = control.frontier(resolved).min(fact.drop_ts);
            while let Some(ts) = puller.pipeline.store.first(resolved).await? {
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
                            let job = names.catalog_job(job, pd, &filter).await?;
                            for change in catalog::plan_source(&mut catalog, &filter, &job, ts)? {
                                if change.remove {
                                    catalog.tables.retain(|member| member.key != change.key);
                                } else {
                                    catalog
                                        .tables
                                        .iter_mut()
                                        .find(|member| member.key == change.key)
                                        .context("retirement DDL member absent")?
                                        .set(&change.ddl.table)?;
                                }
                            }
                            let current = catalog
                                .tables()?
                                .into_iter()
                                .find(|member| member.id == table.id && member.present());
                            if ts < fact.drop_ts {
                                ensure!(
                                    current.is_some_and(
                                        |member| member.fingerprint == table.fingerprint
                                    ),
                                    "retiring table changed schema before DROP"
                                );
                            } else if current.is_none() {
                                ensure!(
                                    coverage.drop_job_sha.is_empty(),
                                    "ambiguous retirement DROP history"
                                );
                                coverage.drop_job_sha = hash(&serde_json::to_vec(&job)?);
                            }
                        }
                    }
                }
                for deferred in [false, true] {
                    let mut after = Vec::new();
                    loop {
                        let rows = puller
                            .pipeline
                            .store
                            .batch_span(ts, &after, &coverage.scope.span)
                            .await?;
                        if rows.is_empty() {
                            break;
                        }
                        after = rows.last().unwrap().key.clone();
                        let mut decoded = Vec::new();
                        let mut count = 0;
                        for row in rows {
                            ensure!(
                                ts < fact.drop_ts && table.matches_key(&row.key),
                                "source row conflicts with observed DROP"
                            );
                            if !deferred {
                                scanned += 1;
                                ensure!(
                                    scanned <= MAX_ROWS,
                                    "retirement source row limit exceeded"
                                );
                            }
                            let plan = control
                                .event_filter
                                .plan(
                                    &table,
                                    &row,
                                    &mut puller.pipeline.store,
                                    &control.integrity,
                                    &control.upstream,
                                    false,
                                )
                                .await?;
                            let Some(row) = plan.emitted(&row, deferred) else {
                                continue;
                            };
                            let old = if row.old_value.is_empty() {
                                None
                            } else {
                                Some(table.key_values(&row.key, &row.old_value)?)
                            };
                            if let Some(record) = Record::row(&table, &row, old)? {
                                codec::write_frame(&mut decoded, &record.for_timezone(zone)?)?;
                                count += 1;
                            }
                        }
                        if !decoded.is_empty() {
                            ensure!(
                                coverage.rows + count <= MAX_ROWS
                                    && coverage.decoded_bytes + decoded.len() as u64 <= MAX_BYTES
                                    && coverage.segments.len() < MAX_SEGMENTS,
                                "retirement retained data limit exceeded"
                            );
                            let name = format!(
                                "ticdc-rs_default_{}_row_{ts}_{}.log",
                                fact.archive,
                                uuid::Uuid::new_v4()
                            );
                            let written = match routing
                                .write(
                                    Some(destination),
                                    &name,
                                    decoded.clone(),
                                    compression,
                                    MAX_BYTES,
                                    1,
                                    None,
                                )
                                .await
                            {
                                Ok(written) => written,
                                Err(error) => {
                                    let published = managed::meta(&location, &fact.owner)
                                        .await?
                                        .context("retirement archive disappeared")?;
                                    fact.validate(&published)?;
                                    if published.resolved >= ts {
                                        coverage.published_through =
                                            coverage.published_through.max(published.resolved);
                                        continue;
                                    }
                                    return Err(error);
                                }
                            };
                            attempt.writes.push(written.clone());
                            let keeper = attempt.keeper.clone();
                            let owned_table = table.clone();
                            let (_, index_sha) = tokio::task::spawn_blocking(move || {
                                keeper.retain(&owned_table, &decoded, compression, written)
                            })
                            .await??;
                            let segment = attempt.keeper.load(&table, &name, &index_sha)?;
                            coverage.rows += segment.frames.len();
                            coverage.decoded_bytes += segment.decoded_size;
                            coverage.segments.push(Reference { name, index_sha });
                        }
                    }
                }
                puller.pipeline.acknowledge(ts).await?;
            }
            if resolved > puller.pipeline.checkpoint {
                puller.pipeline.acknowledge(resolved).await?;
            }
        }
        ensure!(
            !coverage.drop_job_sha.is_empty(),
            "complete source frontier has no matching DROP job"
        );
        coverage.source_resolved = puller.pipeline.checkpoint;
        crate::failpoints::value("ticdc-rs/redo-retirement/BeforeCompleteCoverage").await;
        root.check().await?;
        routing.check().await?;
        let published = managed::meta(&location, &fact.owner)
            .await?
            .context("retirement archive disappeared")?;
        coverage.verify(&location, command, fact, &published)?;
        let bytes = serde_json::to_vec(&coverage)?;
        ensure!(
            bytes.len() as u64 <= MAX_COVERAGE,
            "redo coverage certificate exceeds limit"
        );
        store(&attempt.keeper.directory.join("coverage.json"), &bytes)?;
        fs::File::open(&attempt.keeper.directory)?.sync_all()?;
        Ok::<_, anyhow::Error>(coverage)
    })
    .await;
    pin.close().await;
    result.map(|coverage| (coverage, Retention(attempt)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::redo::{actors, ranges::Shape};
    use serde_json::Value;
    #[tokio::test]
    async fn cancelling_a_complete_private_attempt_cleans_only_before_a_possible_index_commit() {
        for may_be_indexed in [false, true] {
            let (root, table, scope, decoded) = super::super::tests::fixture();
            let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
            let written = super::super::tests::receipt(&scope, &decoded, Compression::None);
            let (_, index) = keeper
                .retain(&table, &decoded, Compression::None, written.clone())
                .unwrap();
            let directory = keeper.directory.clone();
            let certificate = directory.join("coverage.json");
            // The guard owns the entire private directory, including a fully
            // written certificate. Source verification is a separate step.
            fs::write(&certificate, b"complete private coverage").unwrap();
            let pending = root.join(format!("{}.pending", written.name));
            fs::write(&pending, &decoded).unwrap();
            let mut retention = Retention(Attempt {
                keeper: keeper.clone(),
                writes: vec![written.clone()],
                referenced: false,
            });
            if may_be_indexed {
                retention.preserve();
            }
            let (started, waiting) = tokio::sync::oneshot::channel();
            let task = tokio::spawn(async move {
                let _retention = retention;
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            });
            waiting.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert_eq!(directory.exists(), may_be_indexed);
            assert_eq!(pending.exists(), may_be_indexed);
            if may_be_indexed {
                keeper.load(&table, &written.name, &index).unwrap();
                assert_eq!(fs::read(&pending).unwrap(), decoded);
                assert_eq!(
                    fs::read(&certificate).unwrap(),
                    b"complete private coverage"
                );
            }
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn incomplete_attempt_cleanup_cannot_remove_a_successors_retained_or_native_bytes() {
        let (root, table, scope, decoded) = super::super::tests::fixture();
        let first = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = super::super::tests::receipt(&scope, &decoded, Compression::None);
        first
            .retain(&table, &decoded, Compression::None, written.clone())
            .unwrap();
        let pending = root.join(format!("{}.pending", written.name));
        fs::write(&pending, &decoded).unwrap();
        let mut next_scope = scope.clone();
        next_scope.attempt = uuid::Uuid::new_v4().to_string();
        let second = Keeper::new(&root, next_scope.clone(), &table).unwrap();
        let next = super::super::tests::receipt(&next_scope, &decoded, Compression::None);
        let (_, index) = second
            .retain(&table, &decoded, Compression::None, next.clone())
            .unwrap();
        let next_pending = root.join(format!("{}.pending", next.name));
        fs::write(&next_pending, &decoded).unwrap();
        assert_ne!(first.directory, second.directory);
        let first_path = first.directory.clone();
        drop(Attempt {
            keeper: first,
            writes: vec![written],
            referenced: false,
        });
        assert!(!first_path.exists() && !pending.exists());
        second.load(&table, &next.name, &index).unwrap();
        assert_eq!(fs::read(&next_pending).unwrap(), decoded);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn complete_coverage_requires_source_eof_exact_identity_totals_and_every_durable_file() {
        let (root, table, scope, decoded) = super::super::tests::fixture();
        let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let fact = Fact {
            owner: scope.owner.clone(),
            archive: scope.archive.clone(),
            source: 7,
            schema: schema.clone(),
            after: 10,
            drop_ts: 30,
            descriptor_revision: 40,
            session_revision: 35,
            cursor_revision: 41,
        };
        let mut meta = Meta::new(10, json!({"owner":scope.owner,"cluster_id":7})).unwrap();
        meta.id = scope.archive.clone();
        meta.resolved = 20;
        let target = Target {
            revision: 60,
            instance: 50,
            work: actors::Work {
                kind: actors::Kind::Writer,
                archive: scope.archive.clone(),
                owner: scope.owner.clone(),
                source: 7,
                parent: "7:managed:c:f".into(),
                parent_epoch: 10,
                coordinator: "owner".into(),
                coordinator_epoch: 3,
                capture: "00000000-0000-4000-8000-000000000001".into(),
                address: "127.0.0.1:8300".into(),
                downstream: String::new(),
                shape: Shape {
                    table: table.id,
                    replica: "writer".into(),
                    span: Some(scope.span.clone()),
                },
                layout_revision: 15,
                discovery: None,
            },
        };
        let location = Location::file(&root).unwrap();
        let command = Command {
            fact_key: fact.key().unwrap(),
            fact_revision: 45,
            target: target.clone(),
            uri: location.uri.clone(),
        };
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = super::super::tests::receipt(&scope, &decoded, Compression::Lz4);
        let (segment, index_sha) = keeper
            .retain(&table, &decoded, Compression::Lz4, written)
            .unwrap();
        let coverage = Coverage {
            version: 1,
            scope,
            fact_key: command.fact_key.clone(),
            fact_revision: 45,
            target,
            source_resolved: 30,
            published_through: 10,
            drop_job_sha: hash(b"verified native DROP job"),
            rows: segment.frames.len(),
            decoded_bytes: segment.decoded_size,
            segments: vec![Reference {
                name: segment.written.name.clone(),
                index_sha,
            }],
        };
        coverage.verify(&location, &command, &fact, &meta).unwrap();
        for changed in [
            {
                let mut c = coverage.clone();
                c.source_resolved = 29;
                c
            },
            {
                let mut c = coverage.clone();
                c.target.instance += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.fact_revision += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.published_through = meta.resolved + 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.scope.after += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.rows += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.decoded_bytes += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.segments.push(c.segments[0].clone());
                c
            },
            {
                let mut c = coverage.clone();
                c.segments[0].index_sha = hash(b"wrong index");
                c
            },
        ] {
            assert!(changed.verify(&location, &command, &fact, &meta).is_err());
        }
        fs::remove_file(keeper.directory.join(&segment.written.name)).unwrap();
        assert!(coverage.verify(&location, &command, &fact, &meta).is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
