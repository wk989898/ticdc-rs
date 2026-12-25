#![recursion_limit = "256"]

// Capture.
#[path = "capture/bdr.rs"]
mod bdr;
#[path = "capture/gc_scope.rs"]
mod gc_scope;
#[path = "capture/keyspace.rs"]
pub mod keyspace;
#[path = "capture/metadata.rs"]
mod metadata;
#[path = "capture/metadata_visibility.rs"]
mod metadata_visibility;
#[path = "capture/pipeline.rs"]
mod pipeline;
#[path = "capture/presence/mod.rs"]
mod presence;
#[path = "capture/snapshot/mod.rs"]
mod snapshot;
#[path = "capture/sorter/mod.rs"]
mod sorter;
#[path = "capture/source/mod.rs"]
mod source;
#[path = "capture/source_endpoints/mod.rs"]
mod source_endpoints;

// Control.
#[path = "control/api_auth.rs"]
mod api_auth;
#[path = "control/audit.rs"]
mod audit;
#[path = "control/cli_output.rs"]
mod cli_output;
#[path = "control/delivery.rs"]
mod delivery;
#[path = "control/discovery/mod.rs"]
mod discovery;
#[path = "control/dispatcher/mod.rs"]
mod dispatcher;
#[path = "control/native_create.rs"]
mod native_create;
#[path = "control/resume.rs"]
mod resume;
#[path = "control/server/mod.rs"]
mod server;
#[path = "control/server_options/mod.rs"]
mod server_options;
#[path = "control/synced_status/mod.rs"]
mod synced_status;
#[path = "control/syncpoint/mod.rs"]
mod syncpoint;
#[path = "control/worker/mod.rs"]
mod worker;

// Config.
#[path = "config/config_binding.rs"]
mod config_binding;
#[path = "config/native_toml/mod.rs"]
mod native_toml;
#[path = "config/preflight.rs"]
mod preflight;
#[path = "config/preflight_storage.rs"]
mod preflight_storage;
#[path = "config/replica_validation/mod.rs"]
mod replica_validation;

// Schema.
#[path = "schema/catalog/mod.rs"]
mod catalog;
#[path = "schema/column_selector/mod.rs"]
mod column_selector;
#[path = "schema/database_names.rs"]
mod database_names;
#[path = "schema/ddl/mod.rs"]
mod ddl;
#[path = "schema/ddl_audit.rs"]
mod ddl_audit;
#[path = "schema/ddl_block/mod.rs"]
mod ddl_block;
#[path = "schema/ddl_job/mod.rs"]
mod ddl_job;
#[path = "schema/ddl_ts/mod.rs"]
mod ddl_ts;
#[path = "schema/event_filter.rs"]
mod event_filter;
#[path = "schema/exchange.rs"]
mod exchange;
#[path = "schema/expression.rs"]
mod expression;
#[path = "schema/filter/mod.rs"]
mod filter;
#[path = "schema/foreign_key.rs"]
mod foreign_key;
#[path = "schema/partition.rs"]
mod partition;
#[path = "schema/schema_ddl.rs"]
mod schema_ddl;
#[path = "schema/table_route/mod.rs"]
mod table_route;
#[path = "schema/table_verifier.rs"]
mod table_verifier;
#[path = "schema/ttl.rs"]
mod ttl;
#[path = "schema/view_ddl.rs"]
mod view_ddl;

// Model.
#[path = "model/codec/mod.rs"]
mod codec;
#[path = "model/vector.rs"]
mod vector;

// Protocol.
#[path = "protocol/avro/mod.rs"]
mod avro;
#[path = "protocol/canal/mod.rs"]
mod canal;
#[path = "protocol/claim_check/mod.rs"]
mod claim_check;
#[path = "protocol/codec_config/mod.rs"]
mod codec_config;
#[path = "protocol/debezium/mod.rs"]
mod debezium;
#[path = "protocol/json.rs"]
mod json;
#[path = "protocol/large_message/mod.rs"]
mod large_message;
#[path = "protocol/message/mod.rs"]
mod message;
#[path = "protocol/messaging.rs"]
mod messaging;
#[path = "protocol/open/mod.rs"]
mod open;
#[path = "protocol/simple/mod.rs"]
mod simple;

// Sinks.
#[path = "sinks/blackhole.rs"]
mod blackhole;
#[path = "sinks/integrity.rs"]
mod integrity;
#[path = "sinks/plugin/mod.rs"]
mod sink_plugin;
#[path = "sinks/redo/mod.rs"]
mod redo;
#[path = "sinks/span_sink/mod.rs"]
mod span_sink;

// Sinks / mq.
#[path = "sinks/mq/kafka/mod.rs"]
mod kafka;
#[path = "sinks/mq/kafka_compression.rs"]
mod kafka_compression;
#[path = "sinks/mq/kafka_wire/mod.rs"]
mod kafka_wire;
#[path = "sinks/mq/mq/mod.rs"]
mod mq;
#[path = "sinks/mq/mq_route/mod.rs"]
mod mq_route;
#[path = "sinks/mq/mq_stream/mod.rs"]
mod mq_stream;
#[path = "sinks/mq/pulsar/mod.rs"]
mod pulsar;

// Sinks / sql.
#[path = "sinks/sql/sql_ast.rs"]
mod sql_ast;
#[path = "sinks/sql/sql_batch/mod.rs"]
mod sql_batch;
#[path = "sinks/sql/sql_causality/mod.rs"]
mod sql_causality;
#[path = "sinks/sql/sql_compaction/mod.rs"]
mod sql_compaction;
#[path = "sinks/sql/sql_control/mod.rs"]
mod sql_control;
#[path = "sinks/sql/sql_index/mod.rs"]
mod sql_index;
#[path = "sinks/sql/sql_metadata.rs"]
mod sql_metadata;
#[path = "sinks/sql/sql_metadata_migration.rs"]
mod sql_metadata_migration;
#[path = "sinks/sql/sql_model/mod.rs"]
mod sql_model;
#[path = "sinks/sql/sql_parallel/mod.rs"]
mod sql_parallel;
#[path = "sinks/sql/sql_pool/mod.rs"]
mod sql_pool;
#[path = "sinks/sql/sql_session/mod.rs"]
mod sql_session;
#[path = "sinks/sql/sql_sink/mod.rs"]
mod sql_sink;
#[path = "sinks/sql/sql_timeout/mod.rs"]
mod sql_timeout;
#[path = "sinks/sql/sql_timestamp/mod.rs"]
mod sql_timestamp;
#[path = "sinks/sql/sql_tls.rs"]
mod sql_tls;
#[path = "sinks/sql/sql_transport/mod.rs"]
mod sql_transport;
#[path = "sinks/sql/sql_writer/mod.rs"]
mod sql_writer;

// Sinks / object storage.
#[path = "sinks/object_storage/s3.rs"]
mod s3;
#[path = "sinks/object_storage/s3_native/mod.rs"]
mod s3_native;
#[path = "sinks/object_storage/storage/mod.rs"]
mod storage;

// Runtime.
#[path = "runtime/encryption/mod.rs"]
pub mod encryption;
#[path = "runtime/failpoints.rs"]
mod failpoints;
#[cfg(feature = "pprof")]
#[path = "runtime/profiling.rs"]
mod profiling;
#[path = "runtime/logging/mod.rs"]
mod logging;
#[path = "runtime/ticdc_metrics.rs"]
mod ticdc_metrics;
#[path = "runtime/redaction.rs"]
mod redaction;
#[path = "runtime/retry.rs"]
mod retry;
#[path = "runtime/tls/mod.rs"]
mod tls;

// Compat.
#[path = "compat/go_duration.rs"]
mod go_duration;
#[path = "compat/go_json/mod.rs"]
mod go_json;
#[path = "compat/go_time.rs"]
mod go_time;
#[path = "compat/go_uri/mod.rs"]
mod go_uri;
#[path = "compat/kernel.rs"]
mod kernel;
#[path = "compat/seahash.rs"]
pub mod seahash;

pub mod google_kms {
    tonic::include_proto!("google.cloud.kms.v1");
}

pub mod metapb {
    tonic::include_proto!("metapb");
}
pub mod keyspacepb {
    tonic::include_proto!("keyspacepb");
}
pub mod pdpb {
    tonic::include_proto!("pdpb");
}
pub mod cdcpb {
    tonic::include_proto!("cdcpb");
}
pub mod kvrpcpb {
    tonic::include_proto!("kvrpcpb");
}
pub mod tikvpb {
    tonic::include_proto!("tikvpb");
}
pub mod mvccpb {
    tonic::include_proto!("mvccpb");
}
pub mod etcdserverpb {
    tonic::include_proto!("etcdserverpb");
}

use anyhow::Result;
pub(crate) use sql_sink::configure_session;
use std::env;

fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.into())
}

fn main() -> Result<()> {
    if kafka::sasl::gssapi::worker_requested() {
        return kafka::sasl::gssapi::worker_main();
    }
    tokio::runtime::Builder::new_multi_thread()
        // Catalog, source and sink futures nest several large poll frames in
        // unoptimized builds. Use an explicit worker stack so the normal CLI
        // can run those paths without depending on compiler optimization.
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()?
        .block_on(main_async())
}

async fn main_async() -> Result<()> {
    let result = match run().await {
        Err(error) if error.is::<worker::Finished>() => {
            log::info!("changefeed finished at target_ts");
            Ok(())
        }
        result => result,
    };
    if let Err(error) = &result {
        log::error!("{error:#}");
    }
    log::logger().flush();
    result
}

async fn run() -> Result<()> {
    failpoints::init()?;
    sink_plugin::initialize()?;
    let args = env::args().skip(1).collect::<Vec<_>>();
    if args
        .first()
        .is_none_or(|arg| !matches!(arg.as_str(), "server" | "redo"))
    {
        logging::init(None, log::LevelFilter::Info)?;
    }
    if !args.is_empty() {
        return server::command(&args).await;
    }
    let mut config = worker::Config::from_env()?;
    config.ordered_transactions = sorter::SORTER_TXN && config.mq.is_none();
    let (stop, control) = worker::Control::new(config.upstream.clone());
    let mut task =
        tokio::spawn(async move { worker::Worker::open(config, None).await?.run(control).await });
    tokio::select! {
        result = &mut task => result??,
        result = shutdown_signal() => {
            result?;
            let _ = stop.send(true);
            task.await??;
            log::info!("stopped; resume from persisted progress (GC protection expires after 1 hour)");
        }
    }
    Ok(())
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! { result = tokio::signal::ctrl_c() => result?, _ = term.recv() => {} }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[cfg(test)]
mod compat_mounter_tests {
    use crate::{cdcpb::event::Row, codec::Table};
    use serde_json::Value;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../tests/fixtures/original-mounter-lifecycle-cases.json"
        ))
        .unwrap()
    }

    fn bytes(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn pinned_go_done_jobs_receive_kv_timestamps_and_synced_jobs_are_ignored() {
        let reference = fixture();
        let setup: Value =
            serde_json::from_str(include_str!("../tests/fixtures/exchange-job.json")).unwrap();
        let jobs = Table::from_value(&setup["jobs_info"], "mysql", "tidb_ddl_job").unwrap();
        let cases = reference["jobs"].as_array().unwrap();
        assert_eq!(cases.len(), 4);
        for case in cases {
            // parseJob's original input is JSON. Wrap exactly that JSON in a
            // job_meta row so the production CDC job decoder also participates.
            let data = serde_json::to_vec(&case["raw_job"]).unwrap();
            let mut value = vec![128, 0, 1, 0, 0, 0, 5];
            value.extend_from_slice(&u16::try_from(data.len()).unwrap().to_le_bytes());
            value.extend_from_slice(&data);
            let row = Row {
                op_type: 1,
                start_ts: case["start_ts"].as_u64().unwrap(),
                commit_ts: case["commit_ts"].as_u64().unwrap(),
                value,
                ..Default::default()
            };
            assert!(case["error"].is_null());
            let actual = crate::ddl::read_job(&row, &jobs).unwrap();
            if case["job"].is_null() {
                assert!(actual.is_none(), "{}", case["name"]);
            } else {
                let actual = actual.unwrap();
                assert_eq!(actual["type"], case["job"]["type"]);
                assert_eq!(actual["state"], case["job"]["state"]);
                assert_eq!(actual["start_ts"], case["job"]["start_ts"]);
                assert_eq!(
                    actual["binlog"]["FinishedTS"],
                    case["job"]["binlog"]["FinishedTS"]
                );
                assert_eq!(actual, case["job"], "{}", case["name"]);
            }
        }
    }

    #[test]
    fn schema_store_excludes_only_exact_mvcc_commit_timestamp_before_catalog_admission() {
        let reference = fixture();
        let setup: Value =
            serde_json::from_str(include_str!("../tests/fixtures/exchange-job.json")).unwrap();
        let jobs = Table::from_value(&setup["jobs_info"], "mysql", "tidb_ddl_job").unwrap();
        let case = reference["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| !case["job"].is_null())
            .unwrap();
        let data = serde_json::to_vec(&case["raw_job"]).unwrap();
        let mut value = vec![128, 0, 1, 0, 0, 0, 5];
        value.extend_from_slice(&u16::try_from(data.len()).unwrap().to_le_bytes());
        value.extend_from_slice(&data);
        let row = Row {
            op_type: 1,
            start_ts: case["start_ts"].as_u64().unwrap(),
            commit_ts: case["commit_ts"].as_u64().unwrap(),
            value,
            ..Default::default()
        };
        assert_ne!(row.start_ts, row.commit_ts);
        let mut policy = crate::ddl::schema_store_options::Spec {
            ignore_ddl_commit_ts: vec![row.start_ts, row.commit_ts + 1],
            ..Default::default()
        };
        assert_eq!(
            crate::ddl::read_job_with_schema_store(&row, &jobs, &policy)
                .unwrap()
                .unwrap(),
            case["job"]
        );
        policy.ignore_ddl_commit_ts.push(row.commit_ts);
        assert!(crate::ddl::read_job_with_schema_store(&row, &jobs, &policy)
            .unwrap()
            .is_none());
        let mut next = row.clone();
        next.commit_ts += 2;
        assert_eq!(
            crate::ddl::read_job_with_schema_store(&next, &jobs, &policy)
                .unwrap()
                .unwrap()["binlog"]["FinishedTS"],
            next.commit_ts
        );
    }

    #[test]
    fn pinned_go_chunk_appends_preserve_all_nine_checksum_and_row_index_assertions() {
        let reference = fixture();
        let case = &reference["chunk"];
        let table = Table::from_value(&case["table_info"], "test", "t").unwrap();
        let steps = case["stages"].as_array().unwrap();
        assert_eq!(steps.len(), 9);
        let config = crate::integrity::Spec {
            integrity_check_level: "correctness".into(),
            corruption_handle_level: "error".into(),
        };
        let mut rows = Vec::new();
        let mut checksums = Vec::new();
        for (position, step) in steps.iter().enumerate() {
            assert_eq!(step["stage"], position / 3);
            assert_eq!(step["index"], position % 3);
            let row = Row {
                op_type: 1,
                key: bytes(step["key_hex"].as_str().unwrap()),
                value: bytes(step["row_hex"].as_str().unwrap()),
                old_value: bytes(step["old_row_hex"].as_str().unwrap()),
                ..Default::default()
            };
            config.check(&table, &row).unwrap();
            assert_eq!(step["checksum"]["Corrupted"], false);
            let current = crate::integrity::column_checksum(&table, &row.key, &row.value).unwrap();
            assert_eq!(Value::from(current), step["checksum"]["Current"]);
            let decoded = crate::codec::decode_row_parts(&row.value).unwrap();
            assert_eq!(
                Value::from(decoded.checksum.unwrap().version),
                step["checksum"]["Version"]
            );
            let event =
                crate::canal::event(&table, &row, &crate::canal::Config::default(), 1 << 20)
                    .unwrap()
                    .unwrap();
            let event: Value = serde_json::from_slice(&event.value).unwrap();
            assert_eq!(
                event["data"].as_array().unwrap().len(),
                step["rows_decoded"]
            );
            let values = table.wire_values(&row.key, &row.value).unwrap();
            rows.push(Value::from(table.log_row(&values).unwrap()));
            checksums.push(current);
            assert_eq!(Value::from(rows.clone()), step["chunk_rows"]);
            let selected = step["selected_chunk_index"].as_u64().unwrap() as usize;
            assert_eq!(
                Value::from(checksums[selected]),
                step["calculated_column_checksum"]
            );
            assert_eq!(
                Value::from(checksums[selected] == current),
                step["expected_equal"]
            );
        }
    }

    #[test]
    fn real_ddl_temporal_defaults_decode_all_observed_pre_ddl_rows() {
        let reference: Value = serde_json::from_str(include_str!(
            "../tests/fixtures/temporal-ddl-origin-default-cases.json"
        ))
        .unwrap();
        assert_eq!(reference["actual_formats"], serde_json::json!([2]));
        let cases = reference["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 36);
        for case in cases {
            let table = Table::from_value(
                &case["table_info"],
                case["schema"].as_str().unwrap(),
                case["table"].as_str().unwrap(),
            )
            .unwrap();
            let key = bytes(case["key_hex"].as_str().unwrap());
            let raw = bytes(case["row_hex"].as_str().unwrap());
            assert_eq!(raw[0], 128);
            assert_eq!(case["version"], 2);
            let values = table.wire_values(&key, &raw).unwrap();
            assert_eq!(values.len(), 2);
            assert_eq!(table.log_row(&values).unwrap(), case["row"]);
            let literals = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
            for (index, expected) in case["columns"].as_array().unwrap().iter().enumerate() {
                let bound = crate::sql_transport::observe_original_mounter_parameter(
                    &table.columns[index],
                    &literals[index],
                )
                .unwrap();
                assert_eq!(bound["kind"], expected["type"]);
                assert_eq!(bound["value"], expected["value"], "{}", case["name"]);
            }
        }
    }
}
