mod apply;
#[cfg(test)]
pub(crate) use apply::execute_mysql_writer_native_event;
mod archive;
mod capture;
mod codec;
mod compression;
pub(crate) mod discovery;
pub(crate) mod distributed;
pub(crate) use compression::Compression;
pub(crate) mod actors;
pub(crate) mod managed;
mod msgpack;
mod multipart;
mod native;
pub(crate) mod ranges;
mod remote;
pub(crate) mod retirement;
mod scheduler;
mod syncpoint;
pub(crate) mod topology;
pub(crate) use archive::{Meta, Settings};
pub(crate) use capture::Capture;
pub(crate) use remote::Location;
pub(crate) fn retryable(error: &anyhow::Error) -> bool {
    error.is::<remote::Busy>()
}

use crate::compat::collections::BTreeMap;
use anyhow::{ensure, Context, Result};
use std::env;
pub async fn command(args: &[String]) -> Result<()> {
    let action = args.first().map(String::as_str).unwrap_or("help");
    if matches!(action, "help" | "--help" | "-h") {
        println!("ticdc-rs redo capture --storage STORAGE_URI [--filter RULE ...] [--downstream-uri MYSQL_URI] [--disk-quota-bytes N] [--retention-seconds N] [--force-replicate true|false] [--compression none|lz4] [--flush-concurrency N] [--no-apply]\nticdc-rs redo apply --storage STORAGE_URI --sink-uri MYSQL_URI [--tmp-dir DIR] [--log-level LEVEL] [--enable-profiling=true|false] [--format=native|json]\nticdc-rs redo apply --storage STORAGE_URI [--downstream-uri MYSQL_URI] [--start-ts PRELOADED_TSO] [--until-ts TSO | --follow]\nticdc-rs redo gc --storage STORAGE_URI [--until-ts TSO]\nticdc-rs redo meta --storage STORAGE_URI [--tmp-dir DIR] [--format=native|json]\nmeta defaults to native checkpoint-ts/resolved-ts text; --format=json selects Rust diagnostics. Storage roots shared by multiple archives require the exact archive URI.\nStorage accepts file://, local:// and nfs:// paths or s3://bucket/prefix. NFS paths must already be mounted; REDO_CACHE_DIR selects disposable S3 cache. Capture uses UPSTREAM/PD/STATUS/SNAPSHOT/SNAPSHOT_BATCH_SIZE/FORCE_REPLICATE and SORTER_*; defaults to TABLE when --filter is omitted. Retention defaults to keeping all logs; GC cannot pass the durable delivery checkpoint.");
        return Ok(());
    }
    ensure!(
        matches!(action, "capture" | "apply" | "meta" | "gc"),
        "unknown redo action"
    );
    let mut values = BTreeMap::new();
    let mut filters = Vec::new();
    let mut i = 1;
    while i < args.len() {
        let (name, inline) = args[i]
            .split_once('=')
            .map_or((args[i].as_str(), None), |(k, v)| (k, Some(v)));
        ensure!(name.starts_with("--"), "expected redo option");
        let value = if let Some(value) = inline {
            value.to_owned()
        } else if matches!(name, "--follow" | "--no-apply" | "--enable-profiling") {
            "true".to_string()
        } else {
            i += 1;
            args.get(i).context("missing redo option value")?.clone()
        };
        if name == "--filter" {
            filters.push(value);
        } else {
            ensure!(
                values.insert(name.to_owned(), value).is_none(),
                "duplicate redo option {name}"
            );
        }
        i += 1;
    }
    for key in values.keys() {
        ensure!(
            key == "--storage"
                || matches!(action, "meta" | "apply") && key == "--format"
                || matches!(key.as_str(), "--tmp-dir" | "--log-level")
                || matches!(action, "capture" | "apply") && key == "--downstream-uri"
                || action == "capture"
                    && matches!(
                        key.as_str(),
                        "--no-apply"
                            | "--disk-quota-bytes"
                            | "--retention-seconds"
                            | "--force-replicate"
                            | "--compression"
                            | "--flush-concurrency"
                    )
                || action == "apply"
                    && matches!(
                        key.as_str(),
                        "--until-ts"
                            | "--follow"
                            | "--start-ts"
                            | "--sink-uri"
                            | "--enable-profiling"
                    )
                || action == "gc" && key == "--until-ts",
            "unsupported redo option {key}"
        );
    }
    ensure!(
        filters.is_empty() || action == "capture",
        "--filter is only valid for capture"
    );
    let extension = matches!(action, "capture" | "gc")
        || ["--downstream-uri", "--until-ts", "--follow", "--start-ts"]
            .iter()
            .any(|key| values.contains_key(*key));
    let format = values
        .remove("--format")
        .unwrap_or_else(|| if extension { "json" } else { "native" }.into());
    ensure!(
        matches!(format.as_str(), "json" | "native"),
        "--format must be native or json"
    );
    let native = format == "native";
    let level = values
        .remove("--log-level")
        .unwrap_or_else(|| "info".into());
    crate::logging::init(None, crate::logging::level(&level)?)?;
    let profiling = values
        .remove("--enable-profiling")
        .map(|value| value.parse::<bool>())
        .transpose()?
        .unwrap_or(false);
    #[cfg(not(feature = "pprof"))]
    ensure!(
        !profiling,
        "--enable-profiling requires a build with --features pprof"
    );
    let temporary = values.remove("--tmp-dir").filter(|path| !path.is_empty());
    if let Some(path) = &temporary {
        std::fs::create_dir_all(path)?;
    }
    let mut location = remote::Location::parse(
        &values
            .remove("--storage")
            .context("--storage is required")?,
    )?;
    if matches!(action, "meta" | "apply") {
        location = location.resolve().await?;
    }
    if let Some(path) = &temporary {
        location = location.with_cache(std::path::Path::new(path))?;
    }
    if action == "meta" {
        let meta = archive::read_meta(&location).await?;
        if native {
            println!(
                "checkpoint-ts:{}, resolved-ts:{} version:{}",
                meta.checkpoint,
                meta.resolved,
                codec::META_VERSION
            );
        } else {
            println!("{}", serde_json::to_string_pretty(&meta)?);
        }
        return Ok(());
    }
    if action == "gc" {
        archive::read_meta(&location).await?;
        let mut writer = archive::Writer::open_location(&location, None, u64::MAX).await?;
        let until = values
            .remove("--until-ts")
            .map(|s| s.parse::<u64>())
            .transpose()?
            .unwrap_or(writer.meta.checkpoint);
        let mut segments = 0;
        let mut bytes = 0;
        loop {
            let collected = writer.collect(until).await?;
            ensure!(
                !collected.blocked_by_replay,
                "redo GC is blocked by an active applier; no logs were removed in this pass"
            );
            segments += collected.segments;
            bytes += collected.bytes;
            if collected.segments < 256 {
                println!(
                    "{}",
                    serde_json::json!({"retained_from":collected.retained_from,"segments":segments,"bytes":bytes})
                );
                writer.close().await?;
                return Ok(());
            }
        }
    }
    let sink = values.remove("--sink-uri");
    ensure!(
        !native || action != "apply" || sink.is_some(),
        "--sink-uri is required for native redo apply"
    );
    ensure!(
        sink.is_none() || !values.contains_key("--downstream-uri"),
        "choose --sink-uri or --downstream-uri"
    );
    let downstream = values
        .remove("--downstream-uri")
        .map(Ok)
        .unwrap_or_else(|| {
            sink.as_deref()
                .map(crate::sql_sink::connection_uri)
                .unwrap_or_else(|| Ok(crate::setting("DOWNSTREAM", "mysql://root@127.0.0.1:4001")))
        })?;
    #[cfg(feature = "pprof")]
    let _profiler = if profiling {
        Some(crate::profiling::serve_redo().await?)
    } else {
        None
    };
    let (stop, control) =
        crate::worker::Control::new(crate::setting("UPSTREAM", "mysql://root@127.0.0.1:4000"));
    let receiver = control.stop_receiver();
    let task = if action == "capture" {
        let mut config = crate::worker::Config::from_env()?;
        if let Some(force) = values.remove("--force-replicate") {
            config.force_replicate = force.parse()?;
        }
        config.downstream = downstream;
        ensure!(
            config.mq.is_none(),
            "redo capture delivery currently requires a SQL downstream"
        );
        let spec = crate::filter::Spec {
            rules: if filters.is_empty() {
                vec![config.table.clone()]
            } else {
                filters
            },
            case_sensitive: true,
        };
        spec.compile()?;
        let quota = values
            .remove("--disk-quota-bytes")
            .unwrap_or_else(|| "10737418240".into())
            .parse::<u64>()?;
        ensure!(quota >= 1 << 20, "redo disk quota must be at least 1 MiB");
        let compression = values
            .remove("--compression")
            .map(|value| serde_json::from_value(serde_json::json!(value)))
            .transpose()?
            .unwrap_or_default();
        let flush_concurrency = values
            .remove("--flush-concurrency")
            .map(|value| value.parse::<i64>())
            .transpose()?
            .unwrap_or(1);
        let no_apply = values
            .remove("--no-apply")
            .map(|s| s.parse::<bool>())
            .transpose()?
            .unwrap_or(false);
        let retention = values
            .remove("--retention-seconds")
            .map(|s| s.parse::<u64>())
            .transpose()?;
        tokio::spawn(async move {
            capture::run(
                config,
                spec,
                Settings {
                    location,
                    quota,
                    owner: None,
                    retention,
                    native_gc: false,
                    compression,
                    flush_concurrency,
                },
                control,
                no_apply,
            )
            .await
        })
    } else {
        let until = values
            .remove("--until-ts")
            .map(|s| s.parse::<u64>())
            .transpose()?;
        let follow = values
            .remove("--follow")
            .map(|s| s.parse::<bool>())
            .transpose()?
            .unwrap_or(false);
        let start = values
            .remove("--start-ts")
            .map(|s| s.parse::<u64>())
            .transpose()?;
        ensure!(!follow || until.is_none(), "choose --follow or --until-ts");
        let bytes = env::var("SORTER_MEMORY_QUOTA_BYTES")
            .ok()
            .map(|s| s.parse::<u64>())
            .transpose()?
            .unwrap_or(64 << 20);
        ensure!(
            bytes >= 1 << 20,
            "sorter memory quota must be at least 1 MiB"
        );
        let batch = (bytes / 4).min(1 << 20) as usize;
        let options = apply::Options {
            bytes: batch,
            start,
            preserve_transactions: false,
            disk_bytes: env::var("SORTER_DISK_QUOTA_BYTES")
                .ok()
                .map(|s| s.parse())
                .transpose()?
                .unwrap_or(crate::sorter::Spec::default().disk_quota_bytes),
        };
        tokio::spawn(async move {
            if follow {
                apply::follow(&location, &downstream, options, receiver, None).await
            } else {
                let checkpoint =
                    apply::once(&location, &downstream, options, until, receiver, None, None)
                        .await?;
                if native {
                    println!("Apply redo log successfully");
                } else {
                    println!("{}", serde_json::json!({"checkpoint_tso":checkpoint}));
                }
                Ok(())
            }
        })
    };
    let mut task = task;
    tokio::select! {result=&mut task=>result??,result=crate::shutdown_signal()=>{result?;let _=stop.send(true);task.await??;}}
    Ok(())
}

#[cfg(test)]
mod route_test {
    use super::{apply, archive, Capture, Location, Settings};
    use crate::compat::collections::BTreeSet;
    use crate::worker::{Config, Control};
    use anyhow::{ensure, Context, Result};
    use serde_json::Value;
    use sqlx::{Executor, MySqlConnection};
    use std::{fs, path::PathBuf, time::Duration};

    #[derive(Default)]
    struct LiveCapture {
        stop: Option<tokio::sync::watch::Sender<bool>>,
        task: Option<tokio::task::JoinHandle<Result<()>>>,
    }
    impl LiveCapture {
        async fn start(
            &mut self,
            config: &Config,
            spec: &crate::filter::Spec,
            location: &Location,
        ) -> Result<()> {
            ensure!(self.task.is_none(), "capture is already running");
            let capture = Capture::open(
                config.clone(),
                spec.clone(),
                capture_settings(location),
                true,
            )
            .await?;
            let (stop, control) = Control::new(config.upstream.clone());
            self.stop = Some(stop);
            self.task = Some(tokio::spawn(capture.run(control, true, None)));
            Ok(())
        }
        async fn stop(&mut self) -> Result<()> {
            if let Some(stop) = &self.stop {
                let _ = stop.send(true);
            }
            if let Some(mut task) = self.task.take() {
                match tokio::time::timeout(Duration::from_secs(30), &mut task).await {
                    Ok(result) => {
                        self.stop = None;
                        result??;
                    }
                    Err(error) => {
                        self.task = Some(task);
                        return Err(error.into());
                    }
                }
            }
            Ok(())
        }
        async fn wait(&mut self, location: &Location, ts: u64) -> Result<super::Meta> {
            tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    if self.task.as_ref().is_some_and(|t| t.is_finished()) {
                        let result = self.task.take().context("missing capture task")?.await?;
                        self.stop = None;
                        anyhow::bail!("capture stopped before durable resolved {ts}: {result:?}");
                    }
                    let meta = archive::read_meta(location).await?;
                    if meta.capture["snapshot_done"] == true && meta.resolved >= ts {
                        return Ok(meta);
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            })
            .await
            .context("waiting for actual capture durable watermark")?
        }
    }
    fn capture_settings(location: &Location) -> Settings {
        Settings {
            location: location.clone(),
            quota: 64 << 20,
            owner: None,
            retention: None,
            native_gc: false,
            compression: super::Compression::None,
            flush_concurrency: 1,
        }
    }
    async fn capture_source_id(up: &mut MySqlConnection, db: &str, table: &str) -> Result<i64> {
        Ok(sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS SIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?").bind(db).bind(table).fetch_one(up).await?)
    }
    async fn capture_tso(pd: &mut crate::source::Pd) -> Result<u64> {
        let (physical, logical) = pd.tso().await?;
        Ok(((physical as u64) << 18) | (logical as u64))
    }
    async fn capture_apply(location: &Location, uri: &str, ts: u64) -> Result<()> {
        let (_stop, receiver) = tokio::sync::watch::channel(false);
        let checkpoint = apply::once(
            location,
            uri,
            apply::Options {
                bytes: 64 << 10,
                start: None,
                preserve_transactions: false,
                disk_bytes: 64 << 20,
            },
            Some(ts),
            receiver,
            None,
            None,
        )
        .await?;
        ensure!(
            checkpoint == ts,
            "captured archive delivery stopped before the requested source boundary"
        );
        Ok(())
    }
    async fn capture_check_rows(
        down: &mut MySqlConnection,
        target: &str,
        extra: &str,
        moved: bool,
    ) -> Result<()> {
        use crate::codec::quote;
        let (db, view) = if moved {
            (extra, "mv_dst")
        } else {
            (target, "v_dst")
        };
        let query = if moved {
            format!("SELECT CAST(id AS SIGNED),CAST(u AS SIGNED),CAST(v AS SIGNED),CAST(note AS SIGNED),CAST(other_v AS SIGNED) FROM {}.{} ORDER BY id",quote(db),quote(view))
        } else {
            format!("SELECT CAST(id AS SIGNED),CAST(u AS SIGNED),CAST(v AS SIGNED),CAST(7 AS SIGNED),CAST(other_v AS SIGNED) FROM {}.{} ORDER BY id",quote(db),quote(view))
        };
        let rows: Vec<(i64, i64, i64, i64, i64)> =
            sqlx::query_as(&query).fetch_all(&mut *down).await?;
        ensure!(
            rows == if moved {
                vec![(9, 90, 900, 9, 9000)]
            } else {
                vec![(1, 10, 100, 7, 1000)]
            },
            "captured snapshot/incremental view data differs: {rows:?}"
        );
        let weak: i64 =
            sqlx::query_scalar(format!("SELECT COUNT(*) FROM {}.weak_dst", quote(extra)).as_str())
                .fetch_one(&mut *down)
                .await?;
        ensure!(
            weak == if moved { 1 } else { 2 },
            "actual capture duplicated or lost keyless source rows: {weak}"
        );
        let refs:Vec<(String,String)>=sqlx::query_as("SELECT CAST(REFERENCED_TABLE_SCHEMA AS CHAR),CAST(REFERENCED_TABLE_NAME AS CHAR) FROM information_schema.key_column_usage WHERE table_schema=? AND table_name='child_dst' AND referenced_table_name IS NOT NULL")
        .bind(extra).fetch_all(&mut *down).await?;
        ensure!(
            refs == [(target.to_owned(), "parent_dst".into())],
            "captured FK did not bind to its Target parent: {refs:?}"
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires private TABLE_ROUTE_TEST_SOURCE/PD/STATUS/TARGET and retained TABLE_ROUTE_TEST_DIRECTORY"]
    async fn real_live_capture_routes_snapshot_jobs_and_native_archive_replay() -> Result<()> {
        use crate::codec::quote;
        use serde_json::json;
        let source_uri = std::env::var("TABLE_ROUTE_TEST_SOURCE")?;
        let target_uri = std::env::var("TABLE_ROUTE_TEST_TARGET")?;
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source = format!("capture_src_{suffix}");
        let extra = format!("capture_extra_{suffix}");
        let target = format!("{source}_dst");
        let extra_target = format!("{extra}_dst");
        let directory = PathBuf::from(std::env::var("TABLE_ROUTE_TEST_DIRECTORY")?)
            .join(format!("capture-{suffix}"));
        fs::create_dir_all(&directory)?;
        let _ = crate::logging::init(Some(&directory.join("capture.log")), log::LevelFilter::Info);
        let location = Location::file(&directory.join("archive"))?;
        let mut config = Config::from_env()?;
        config.upstream = source_uri.clone();
        config.downstream = target_uri.clone();
        config.pd = std::env::var("TABLE_ROUTE_TEST_PD")?;
        config.status = std::env::var("TABLE_ROUTE_TEST_STATUS")?;
        config.table = "*.*".into();
        config.snapshot = true;
        config.start_ts = None;
        config.target_ts = 0;
        config.checkpoint_override = false;
        config.force_replicate = true;
        config.mq = None;
        config.authority = None;
        config.gc_revision = None;
        config.span_sinks = false;
        config.region_split = None;
        config.redo_table_scheduling = false;
        config.sorter_dir = Some(directory.join("sorter"));
        config.table_route = crate::table_route::Spec::from_replica(
            &json!({"sink":{"dispatchers":[{"matcher":[format!("{source}.*"),format!("{extra}.*")],"target-schema":"{schema}_dst","target-table":"{table}_dst"}]}}),
        )?;
        config.validate()?;
        let spec = crate::filter::Spec {
            rules: vec![format!("{source}.*"), format!("{extra}.*")],
            case_sensitive: true,
        };
        let mut up = crate::sql_sink::connect(&source_uri).await?;
        let mut down = crate::sql_sink::connect(&target_uri).await?;
        let mut pd = crate::source::Pd::connect(&config.pd).await?;
        let mut capture = LiveCapture::default();
        fs::write(
            directory.join("ownership.json"),
            serde_json::to_vec_pretty(
                &json!({"source":[source,extra],"target":[target,extra_target],"archive":location.root,"rules":config.table_route}),
            )?,
        )?;
        let result:Result<Value>=async {
        for db in [&source,&extra]{up.execute(format!("CREATE DATABASE {} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",quote(db)).as_str()).await?;}
        up.execute(format!("CREATE TABLE {}.parent(id BIGINT PRIMARY KEY)",quote(&source)).as_str()).await?;
        up.execute(format!("CREATE TABLE {}.child(id BIGINT PRIMARY KEY,pid BIGINT,CONSTRAINT fk_parent FOREIGN KEY(pid) REFERENCES {}.parent(id))",quote(&extra),quote(&source)).as_str()).await?;
        up.execute(format!("CREATE TABLE {}.base(id BIGINT PRIMARY KEY,u BIGINT,v BIGINT)",quote(&source)).as_str()).await?;
        up.execute(format!("CREATE TABLE {}.other(id BIGINT PRIMARY KEY,v BIGINT)",quote(&extra)).as_str()).await?;
        up.execute(format!("CREATE TABLE {}.weak(id BIGINT,v VARCHAR(50))",quote(&extra)).as_str()).await?;
        for query in [format!("INSERT INTO {}.parent VALUES(1)",quote(&source)),format!("INSERT INTO {}.child VALUES(1,1)",quote(&extra)),format!("INSERT INTO {}.base VALUES(1,10,100)",quote(&source)),format!("INSERT INTO {}.other VALUES(1,1000)",quote(&extra)),format!("INSERT INTO {}.weak VALUES(7,'repeat'),(7,'repeat')",quote(&extra)),format!("CREATE VIEW {}.v AS SELECT a.id,a.u,a.v,b.v AS other_v FROM {}.base a JOIN {}.other b ON a.id=b.id",quote(&source),quote(&source),quote(&extra))]{up.execute(query.as_str()).await?;}
        let original_id=capture_source_id(&mut up,&source,"base").await?;
        let parent_id=capture_source_id(&mut up,&source,"parent").await?;
        let child_id=capture_source_id(&mut up,&extra,"child").await?;
        let weak_id=capture_source_id(&mut up,&extra,"weak").await?;
        let other_id=capture_source_id(&mut up,&extra,"other").await?;
        capture.start(&config,&spec,&location).await?;let first_tso=capture_tso(&mut pd).await?;capture.wait(&location,first_tso).await?;capture.stop().await?;
        let baseline=archive::read_meta(&location).await?;
        ensure!(baseline.capture["snapshot_done"]==true&&baseline.capture["catalog"]["table_route"]==serde_json::to_value(&config.table_route)?,"actual capture lost snapshot or immutable routing state");
        let catalog:crate::catalog::Catalog=serde_json::from_value(baseline.capture["catalog"].clone())?;
        let child=catalog.tables()?.into_iter().find(|t|t.db==extra&&t.name=="child").context("captured child schema missing")?;
        let child_schema:Value=serde_json::from_str(&child.fingerprint)?;
        ensure!(child.id==child_id&&child_schema["fk_info"][0]["ref_schema"]["O"]==source&&child_schema["ticdc_rs_target_fk_info"][0]["ref_schema"]["O"]==target,"capture mutated Source FK identity or omitted its Target reference");
        fs::write(directory.join("snapshot-meta.json"),serde_json::to_vec_pretty(&baseline)?)?;
        capture_apply(&location,&target_uri,baseline.resolved).await?;capture_check_rows(&mut down,&target,&extra_target,false).await?;
        for query in [format!("DROP VIEW {}.v",quote(&source)),format!("ALTER TABLE {}.base ADD COLUMN note INT DEFAULT 7",quote(&source)),format!("RENAME TABLE {}.base TO {}.moved,{}.other TO {}.other_new",quote(&source),quote(&extra),quote(&extra),quote(&extra)),format!("INSERT INTO {}.moved VALUES(2,20,200,8)",quote(&extra)),format!("INSERT INTO {}.other_new VALUES(2,2000)",quote(&extra)),format!("CREATE VIEW {}.mv AS SELECT a.id,a.u,a.v,a.note,b.v AS other_v FROM {}.moved a JOIN {}.other_new b ON a.id=b.id",quote(&extra),quote(&extra),quote(&extra)),format!("TRUNCATE TABLE {}.moved",quote(&extra)),format!("INSERT INTO {}.moved VALUES(9,90,900,9)",quote(&extra)),format!("INSERT INTO {}.other_new VALUES(9,9000)",quote(&extra)),format!("DELETE FROM {}.weak WHERE id=7 LIMIT 1",quote(&extra)),format!("ALTER TABLE {}.moved ADD INDEX idx_u(u)",quote(&extra))]{up.execute(query.as_str()).await?;}
        let truncated_id=capture_source_id(&mut up,&extra,"moved").await?;ensure!(truncated_id!=original_id,"source TRUNCATE retained its physical ID");
        let changed_tso=capture_tso(&mut pd).await?;capture.start(&config,&spec,&location).await?;capture.wait(&location,changed_tso).await?;capture.stop().await?;
        let changed=archive::read_meta(&location).await?;ensure!(changed.id==baseline.id,"capture restart replaced archive identity");
        fs::write(directory.join("changed-meta.json"),serde_json::to_vec_pretty(&changed)?)?;
        capture_apply(&location,&target_uri,changed.resolved).await?;capture_check_rows(&mut down,&target,&extra_target,true).await?;
        capture_apply(&location,&target_uri,changed.resolved).await?;capture_check_rows(&mut down,&target,&extra_target,true).await?;
        let index:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=? AND table_name='moved_dst' AND index_name='idx_u'").bind(&extra_target).fetch_one(&mut down).await?;ensure!(index==1,"captured index DDL was not applied");
        let mut incompatible=config.clone();incompatible.table_route.rules[0].target_schema="unexpected_capture_target".into();
        ensure!(Capture::open(incompatible,spec.clone(),capture_settings(&location),true).await.is_err(),"capture accepted changed immutable routing rules");
        for db in [&extra,&source]{up.execute(format!("DROP DATABASE {}",quote(db)).as_str()).await?;}
        let dropped_tso=capture_tso(&mut pd).await?;capture.start(&config,&spec,&location).await?;capture.wait(&location,dropped_tso).await?;capture.stop().await?;
        let final_meta=archive::read_meta(&location).await?;ensure!(final_meta.id==baseline.id&&final_meta.resolved>=changed.resolved,"capture continuation lost identity or resolved progress");
        capture_apply(&location,&target_uri,final_meta.resolved).await?;
        let gone:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?)").bind(&target).bind(&extra_target).fetch_one(&mut down).await?;ensure!(gone==0,"captured source DROP DATABASE left Target schemas");
        let mut reader=archive::Reader::open_location(&location).await?;let mut cursor=final_meta.base;let mut header_rows=0;let mut header_ddls=0;let mut actual_ids=BTreeSet::new();
        while let Some(ts)=reader.first(cursor,final_meta.resolved).await? {
            let mut after=0;
            loop {
                let records=reader.batch(ts,after,64<<10).await?;if records.is_empty(){break;}after=records.last().context("missing captured record")?.0;
                for (_,record) in records {
                    let name=if record.kind()?==1 {header_rows+=1;record.value.get("row").get("row").get("table")}else{header_ddls+=1;record.value.get("ddl").get("table-name")};
                    ensure!([target.as_str(),extra_target.as_str()].contains(&name.get("db-name").text()?),"actual capture emitted a Source namespace in a native header");
                    if record.kind()?==1 {actual_ids.insert(name.get("tbl-id").int()?);let ext=record.extension()?.context("missing captured Source schema")?;let table=crate::codec::Table::from_value(ext.schema.as_ref().context("missing Source table")?,"","")?;ensure!([source.as_str(),extra.as_str()].contains(&table.db.as_str()),"native extension lost its original Source identity");}
                    else {for blocked in record.value.get("ddl").get("ddl").get("blocked-table-names").array()? {ensure!([target.as_str(),extra_target.as_str()].contains(&blocked.get("schema-name").text()?),"captured blocked names leaked a Source namespace");}}
                }
            }
            cursor=ts;
        }
        reader.close().await?;ensure!([original_id,parent_id,child_id,weak_id,other_id,truncated_id].iter().all(|id|actual_ids.contains(id)),"captured rows lost actual Source physical IDs: {actual_ids:?}");
        let native_root=directory.join("native-only");fs::create_dir(&native_root)?;
        for entry in fs::read_dir(&location.root)? {let entry=entry?;let name=entry.file_name();let name=name.to_str().context("non-UTF8 archive file")?;if name.ends_with(".log")||name.ends_with(".meta"){fs::copy(entry.path(),native_root.join(name))?;}}
        ensure!(!native_root.join("archive.sqlite").exists(),"native replay copied a Rust publication index");let native=Location::file(&native_root)?;
        capture_apply(&native,&target_uri,changed.resolved).await?;capture_check_rows(&mut down,&target,&extra_target,true).await?;
        capture_apply(&native,&target_uri,final_meta.resolved).await?;
        let gone:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name IN (?,?,?,?)").bind(&source).bind(&extra).bind(&target).bind(&extra_target).fetch_one(&mut down).await?;ensure!(gone==0,"native-only captured archive recreated Source names or lost schema drops");
        fs::write(directory.join("final-meta.json"),serde_json::to_vec_pretty(&final_meta)?)?;
        Ok(json!({"completed":true,"source":[source,extra],"target":[target,extra_target],"archive":location.root,"native_archive":native_root,"id":final_meta.id,"initial_id":original_id,"truncated_id":truncated_id,"source_physical_ids":actual_ids,"baseline_resolved":baseline.resolved,"changed_resolved":changed.resolved,"final_resolved":final_meta.resolved,"native_header_rows":header_rows,"native_header_ddls":header_ddls,"capture_restarts":2,"indexed_and_native_replay":true,"native_guard_relaxed":false}))
    }.await;
        let stopped = capture.stop().await;
        let released: Result<()> = if stopped.is_ok() {
            if let Ok(meta) = archive::read_meta(&location).await {
                pd.release(&format!("{}:redo:{}", pd.cluster_id, meta.id))
                    .await
            } else {
                Ok(())
            }
        } else {
            anyhow::bail!("capture shutdown unconfirmed; retain owned GC protection in {}: {stopped:?}; test={result:?}",directory.display())
        };
        let outcome = serde_json::json!({"completed":result.is_ok()&&stopped.is_ok()&&released.is_ok(),"result":result.as_ref().ok(),"error":result.as_ref().err().map(|e|format!("{e:#}")),"capture_stopped":stopped.is_ok(),"gc_released":released.is_ok()});
        fs::write(
            directory.join("verification.json"),
            serde_json::to_vec_pretty(&outcome)?,
        )?;
        println!("TABLE_ROUTE_CAPTURE_RECEIPT {outcome}");
        result?;
        stopped?;
        released?;
        Ok(())
    }

    #[test]
    fn native_redo_uses_target_names_and_retains_original_physical_identity() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let mut table =
            crate::codec::Table::from_value_mode(&schema, "source", "weak", true).unwrap();
        table
            .set_target(crate::table_route::Name::new("target", "weak_routed"))
            .unwrap();
        let values: Vec<String> = table.columns.iter().map(|_| "NULL".into()).collect();
        let record = super::codec::Record::from_values(
            &table,
            10,
            20,
            table.id,
            Some(&values),
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let record = super::codec::Record::decode(&record.encode().unwrap()).unwrap();
        let name = record.value.get("row").get("row").get("table");
        assert_eq!(name.get("db-name").text().unwrap(), "target");
        assert_eq!(name.get("tbl-name").text().unwrap(), "weak_routed");
        assert_eq!(name.get("tbl-id").int().unwrap(), table.id);
        let ext = record.extension().unwrap().unwrap();
        let restored =
            crate::codec::Table::from_value(ext.schema.as_ref().unwrap(), "", "").unwrap();
        assert_eq!(
            (&*restored.db, &*restored.name, restored.id),
            ("source", "weak", table.id)
        );
        assert_eq!(restored.target_qualified(), "`target`.`weak_routed`");
        let mut keys = Vec::new();
        for handle in [10_u64, 20] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
            let event = crate::cdcpb::event::Row {
                key: key.clone(),
                value: vec![0],
                start_ts: 10,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            };
            let record = super::codec::Record::row(&table, &event, None)
                .unwrap()
                .unwrap();
            let record = super::codec::Record::decode(&record.encode().unwrap()).unwrap();
            let ext = record.extension().unwrap().unwrap();
            assert_eq!(ext.row_key(&record).unwrap(), Some(key.as_slice()));
            assert_eq!(
                record
                    .value
                    .get("row")
                    .get("row")
                    .get("table")
                    .get("db-name")
                    .text()
                    .unwrap(),
                "target"
            );
            keys.push(ext.source_key.unwrap());
        }
        assert_ne!(keys[0], keys[1]);
    }

    #[tokio::test]
    #[ignore = "requires TABLE_ROUTE_TEST_TARGET real MySQL or TiDB"]
    async fn real_routed_redo_batches_restore_target_names_and_preserve_weak_row_counts() {
        use super::{apply, codec::Record};
        use crate::{
            codec::{quote, Table},
            table_route::Name,
        };
        use sqlx::Connection;
        use std::collections::HashSet;
        let uri = std::env::var("TABLE_ROUTE_TEST_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let source_db = format!("redo_route_src_{suffix}");
        let target_db = format!("redo_route_dst_{suffix}");
        sqlx::query(&format!("CREATE DATABASE {}", quote(&target_db)))
            .execute(&mut down)
            .await
            .unwrap();
        let mut fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        for mode in ["pk", "weak"] {
            fixture["tables"][mode]["charset"] = "utf8mb4".into();
            fixture["tables"][mode]["collate"] = "utf8mb4_bin".into();
            for column in fixture["tables"][mode]["cols"].as_array_mut().unwrap() {
                column["type"]["Charset"] = "binary".into();
                column["type"]["Collate"] = "binary".into();
            }
            let mut table =
                Table::from_value_mode(&fixture["tables"][mode], &source_db, mode, mode == "weak")
                    .unwrap();
            table
                .set_target(Name::new(&target_db, &format!("{mode}_routed")))
                .unwrap();
            sqlx::query(&table.create_sql(0).unwrap())
                .execute(&mut down)
                .await
                .unwrap();
            let owner = format!("redo:managed:{suffix}:{mode}");
            let mut validated = HashSet::new();
            let mut rows = apply::Rows::new(&uri, 64 << 10, false).unwrap();
            let values = vec!["1".into(), "10".into(), "100".into()];
            for id in [1, if mode == "weak" { 1 } else { 2 }] {
                let after = vec![id.to_string(), "10".into(), "100".into()];
                let record = Record::from_values(
                    &table,
                    10,
                    20,
                    table.id,
                    Some(&after),
                    None,
                    None,
                    None,
                    None,
                )
                .unwrap();
                let record = Record::decode(&record.encode().unwrap()).unwrap();
                rows.write(&mut down, &record, &mut validated, &owner)
                    .await
                    .unwrap();
            }
            rows.flush(&mut down).await.unwrap();
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(count, 2);
            let keys = if mode == "weak" {
                values.clone()
            } else {
                vec!["1".into()]
            };
            let deleted = Record::from_values(
                &table,
                20,
                30,
                table.id,
                None,
                Some(&values),
                None,
                None,
                Some(keys),
            )
            .unwrap();
            let deleted = Record::decode(&deleted.encode().unwrap()).unwrap();
            let mut rows = apply::Rows::new(&uri, 64 << 10, true).unwrap();
            rows.write(&mut down, &deleted, &mut validated, &owner)
                .await
                .unwrap();
            rows.flush(&mut down).await.unwrap();
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(count, 1);
            validated.clear();
            let mut tx = down.begin().await.unwrap();
            let values = vec!["3".into(), "30".into(), "300".into()];
            let record = Record::from_values(
                &table,
                30,
                40,
                table.id,
                Some(&values),
                None,
                None,
                None,
                None,
            )
            .unwrap();
            let mut rows = apply::Rows::new(&uri, 64 << 10, false).unwrap();
            rows.write(&mut tx, &record, &mut validated, &owner)
                .await
                .unwrap();
            rows.flush(&mut tx).await.unwrap();
            tx.rollback().await.unwrap();
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM {}",
                table.target_qualified()
            ))
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(count, 1);
            let members: Vec<String> = sqlx::query_scalar(
                "SELECT CAST(table_name AS CHAR) FROM tidb_cdc.table_members WHERE feed=?",
            )
            .bind(&owner)
            .fetch_all(&mut down)
            .await
            .unwrap();
            assert_eq!(members, [format!("{target_db}.{mode}_routed")]);
            let source_tables: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=?",
            )
            .bind(&source_db)
            .fetch_one(&mut down)
            .await
            .unwrap();
            assert_eq!(source_tables, 0);
        }
        println!("TABLE_ROUTE_REDO_RECEIPT {{\"source\":\"{source_db}\",\"target\":\"{target_db}\",\"modes\":2}}");
    }
}
