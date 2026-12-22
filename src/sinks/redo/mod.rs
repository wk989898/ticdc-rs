mod apply;
#[cfg(test)]
include!("inline_tests.rs");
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

use anyhow::{ensure, Context, Result};
use std::{collections::BTreeMap, env};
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
mod route_test;
