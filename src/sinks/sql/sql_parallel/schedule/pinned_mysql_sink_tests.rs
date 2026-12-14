//! The original sink's decoded events through the real graph and SQL writer.
//! This test adapter supplies decoded chunks, not a TiKV subscription.
use super::*;
use crate::{
    codec::Table,
    source::Pd,
    sql_batch::{Kind, Row},
    sql_compaction::{self, Change, Event},
    sql_writer::{transact, Batch, Session},
    worker::Control,
};
use serde_json::{json, Value};
use sqlx::{Connection, Executor, MySqlConnection, Row as _};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const ROOT: &str = "TestMysqlSinkFlushLargeBatchEvent";

fn input() -> (Value, Value, Vec<Value>) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/mysql-sink-original-native.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["source_commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let calls = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|record| record["root"] == ROOT && record["kind"] == "operation_Sink.AddDMLEvent")
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 2);
    let sink = calls[0]["data"]["arguments"]["items"][0]["value"].clone();
    let events = calls
        .iter()
        .map(|call| {
            let arguments = call["data"]["arguments"]["items"].as_array().unwrap();
            assert_eq!(arguments[0]["value"]["max_txn_rows"], sink["max_txn_rows"]);
            let event = arguments[1]["value"].clone();
            assert_eq!(event["physical_chunk_rows_are_source_input_not_KV"], true);
            assert_eq!(event["event"]["length"], 10);
            assert_eq!(event["physical_chunk_rows"].as_array().unwrap().len(), 10);
            assert_eq!(event["flush_callback_count"], 1);
            event
        })
        .collect::<Vec<_>>();
    assert_eq!(sink["max_txn_rows"], 4);
    assert_eq!(sink["config"]["exported"]["MaxTxnRow"], 256);
    (fixture, sink, events)
}

fn table(event: &Value) -> Table {
    let info = &event["table_info"];
    Table::from_value(
        &info["table_info"],
        info["schema"].as_str().unwrap(),
        info["table"].as_str().unwrap(),
    )
    .unwrap()
}
fn bytes(raw: &Value) -> Vec<u8> {
    let raw = raw.as_str().unwrap();
    assert_eq!(raw.len() % 2, 0);
    (0..raw.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).unwrap())
        .collect()
}
fn decoded(event: &Value, table: &Table) -> Event {
    let columns = event["table_info"]["table_info"]["cols"]
        .as_array()
        .unwrap();
    let rows = event["physical_chunk_rows"].as_array().unwrap();
    let types = event["row_types"]["items"].as_array().unwrap();
    assert_eq!(rows.len(), types.len());
    Event {
        commit: event["event"]["commit_ts"].as_u64().unwrap(),
        replicating: event["event"]["replicating_ts"].as_u64().unwrap(),
        rows: rows
            .iter()
            .zip(types)
            .map(|(row, kind)| {
                assert_eq!(kind["value"], 1);
                let cells = row.as_array().unwrap();
                let values = table
                    .columns
                    .iter()
                    .map(|column| {
                        let offset = columns
                            .iter()
                            .position(|raw| raw["id"] == column.id)
                            .unwrap();
                        let cell = &cells[offset];
                        assert_eq!(cell["column_index"], offset);
                        if cell["is_null"] == true {
                            return "NULL".to_owned();
                        }
                        let raw = bytes(&cell["raw_hex"]);
                        match column.tp {
                            3 | 8 => i64::from_le_bytes(raw.try_into().unwrap()).to_string(),
                            15 | 253 | 254 => crate::codec::hex_literal(&raw),
                            other => panic!("unexpected original chunk type {other}"),
                        }
                    })
                    .collect::<Vec<_>>();
                Change {
                    kind: Kind::Insert,
                    before: Vec::new(),
                    after: table
                        .compaction_key(&table.key_literals(&values).unwrap())
                        .unwrap(),
                    row: Row {
                        keys: Vec::new(),
                        values,
                        audit: None,
                    },
                }
            })
            .collect(),
    }
}
fn new_graph(sink: &Value, events: &[Value]) -> Graph {
    let mut graph = Graph::new(
        sink["dml_writers"].as_u64().unwrap() as usize,
        sink["max_txn_rows"].as_u64().unwrap() as usize,
    );
    for event in events {
        let table = table(event);
        graph
            .add(
                event["event"]["commit_ts"].as_u64().unwrap(),
                table.id,
                table.qualified.clone(),
                event["event"]["length"].as_u64().unwrap() as usize,
                BTreeSet::new(),
            )
            .unwrap();
    }
    graph.assign().unwrap();
    graph
}

#[test]
fn original_two_ten_row_events_keep_the_four_row_sink_limit_separate_from_writer_config() {
    let (_, sink, events) = input();
    let mut graph = new_graph(&sink, &events);
    let mut groups = Vec::new();
    for event in &events {
        let jobs = graph.flushes(1 << 20);
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        assert_eq!(job.commits, [event["event"]["commit_ts"].as_u64().unwrap()]);
        assert_eq!(graph.nodes[&job.commits[0]].rows, 10);
        assert!(!graph.nodes[&job.commits[0]].done);
        groups.push(job.commits.clone());
        graph.finish(&job.commits, job.writer);
    }
    assert_eq!(groups, [vec![2], vec![3]]);
    assert_eq!(graph.nodes.values().filter(|node| node.done).count(), 2);
    assert_eq!(graph.through(3), 3);
    assert!(graph.flushes(1 << 20).is_empty());
}

struct NativeBatch {
    feed: String,
    events: Vec<Value>,
    end: u64,
    attempts: usize,
    callbacks: Vec<Box<dyn FnOnce() + Send>>,
}
#[async_trait::async_trait]
impl Batch for NativeBatch {
    fn post_flush(&mut self) {
        for callback in self.callbacks.drain(..) {
            callback();
        }
    }
    async fn has_dml(
        &mut self,
        _: &mut MySqlConnection,
        _: &mut Control,
        _: &mut Pd,
    ) -> Result<bool> {
        Ok(true)
    }
    async fn execute(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        _: &mut Pd,
    ) -> Result<u64> {
        self.attempts += 1;
        let table = table(&self.events[0]);
        let events = self
            .events
            .iter()
            .map(|raw| decoded(raw, &table))
            .collect::<Vec<_>>();
        let count = events.iter().map(|event| event.rows.len() as u64).sum();
        control.synced_ts = events.iter().map(|event| event.commit).max().unwrap();
        let size = self
            .events
            .iter()
            .map(|event| event["event"]["approximate_size"].as_u64().unwrap())
            .sum();
        control
            .sql_transport
            .begin_range(size, control.sorter.memory_quota_bytes);
        let spec = control.sql_batch.clone();
        for batch in sql_compaction::prepare(events, &table, &spec, control.safe_mode, false, None)?
        {
            sql_compaction::execute_prepared(
                down,
                &table,
                batch,
                &spec,
                control.sql_tidb.unwrap(),
                control,
            )
            .await?;
        }
        control.sql_transport.flush(down).await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
            .bind(self.end)
            .bind(&self.feed)
            .execute(down)
            .await?;
        Ok(count)
    }
}
fn expected_commands(fixture: &Value) -> Vec<Value> {
    fixture["records"].as_array().unwrap().iter()
        .filter(|row| row["root"] == ROOT && row["kind"] == "sqlmock_driver_begin" && row["data"]["operation"] == "ExecContext")
        .map(|row| {
            let args = &row["data"]["arguments"]["items"];
            let sql = args[1]["value"].as_str().unwrap().strip_prefix("BEGIN;").unwrap().strip_suffix(";COMMIT;").unwrap();
            json!({"sql":sql,"arguments":args[2]["items"].as_array().unwrap().iter().map(|arg| {
                let value=&arg["value"]["value"];json!({"go_type":value["go_type"],"value":value["value"]})
            }).collect::<Vec<_>>()})
        }).collect()
}
fn make_control(uri: &str, sink: &Value) -> (tokio::sync::watch::Sender<bool>, Control) {
    let (stop, mut control) = Control::new(String::new());
    let cfg = &sink["config"]["exported"];
    control.downstream = uri.to_owned();
    control.safe_mode = cfg["SafeMode"].as_bool().unwrap();
    control.sql_tidb = Some(cfg["IsTiDB"].as_bool().unwrap());
    control.sql_batch = crate::sql_batch::Spec {
        enabled: cfg["BatchDMLEnable"].as_bool().unwrap(),
        max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
        ..Default::default()
    };
    control
        .sql_transport
        .configure(crate::sql_transport::Spec::parse(uri).unwrap(), uri);
    (stop, control)
}

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_DML_TARGET, ADMIN and real PD"]
async fn original_large_events_commit_real_rows_before_completion_and_sql_failure_keeps_them_unacknowledged(
) -> Result<()> {
    let target = std::env::var("MYSQL_SINK_DML_TARGET")?;
    let admin_uri = std::env::var("MYSQL_SINK_DML_ADMIN")?;
    let mut pd = Pd::connect(&std::env::var("MYSQL_SINK_DML_PD")?).await?;
    let (fixture, sink, events) = input();
    let expected = expected_commands(&fixture);
    assert_eq!(expected.len(), 2);
    let table = table(&events[0]);
    let mut admin = crate::sql_sink::connect(&admin_uri).await?;
    crate::worker::metadata(&mut admin).await?;
    admin.execute("CREATE DATABASE IF NOT EXISTS test").await?;
    admin.execute("DROP TABLE IF EXISTS test.t").await?;
    admin.execute(table.create_sql(0)?.as_str()).await?;
    let mut uri = reqwest::Url::parse(&target)?;
    uri.query_pairs_mut()
        .append_pair("worker-count", "1")
        .append_pair("cache-prep-stmts", "false")
        .append_pair("multi-stmt-enable", "true");
    let mut down = crate::sql_sink::connect(uri.as_str()).await?;
    let feed = format!("native-sink-large-{}", uuid::Uuid::new_v4().simple());
    sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
        .bind(&feed)
        .execute(&mut down)
        .await?;
    let (_stop, mut control) = make_control(uri.as_str(), &sink);
    let mut graph = new_graph(&sink, &events);
    let mut checkpoint = 0;
    let mut observations = Vec::new();
    let callback_count = Arc::new(AtomicUsize::new(0));
    crate::sql_transport::native_writer_observer::initialize();
    for (index, event) in events.iter().enumerate() {
        let jobs = graph.flushes(1 << 20);
        assert_eq!(jobs.len(), 1);
        let job = &jobs[0];
        let end = event["event"]["commit_ts"].as_u64().unwrap();
        assert_eq!(job.commits, [end]);
        assert!(!graph.nodes[&end].done);
        let completed = callback_count.clone();
        let completed_stats = control.stats.clone();
        assert_eq!(callback_count.load(Ordering::SeqCst), index);
        let mut batch = NativeBatch {
            feed: feed.clone(),
            events: vec![event.clone()],
            end,
            attempts: 0,
            callbacks: vec![Box::new(move || {
                assert_eq!(completed_stats.last_synced_ts.load(Ordering::SeqCst), end);
                completed.fetch_add(1, Ordering::SeqCst);
            })],
        };
        crate::sql_transport::native_writer_observer::begin();
        let rows = transact(
            &mut down,
            &mut batch,
            Session {
                feed: &feed,
                checkpoint,
                end: Some(end),
                child_hash: None,
            },
            &mut control,
            &mut pd,
        )
        .await?;
        let actual = crate::sql_transport::native_writer_observer::finish();
        assert_eq!(rows, 10);
        assert_eq!(batch.attempts, 1);
        assert_eq!(callback_count.load(Ordering::SeqCst), index + 1);
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0]["sql"], expected[index]["sql"]);
        assert_eq!(actual[0]["arguments"], expected[index]["arguments"]);
        let committed: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut admin)
            .await?;
        assert_eq!(committed, end);
        assert_eq!(crate::synced_status::last(&mut admin, &feed).await?, end);
        assert_eq!(
            control
                .stats
                .last_synced_ts
                .load(std::sync::atomic::Ordering::Relaxed),
            end
        );
        let mut actual_rows = Vec::new();
        for row in sqlx::query("SELECT id,name FROM test.t ORDER BY id")
            .fetch_all(&mut admin)
            .await?
        {
            actual_rows.push((
                row.try_get::<i64, _>(0)?,
                String::from_utf8(row.try_get::<Vec<u8>, _>(1)?)?,
            ));
        }
        let expected_rows = (1..=(index + 1) * 10)
            .map(|id| (id as i64, format!("test{id}")))
            .collect::<Vec<_>>();
        assert_eq!(actual_rows, expected_rows);
        graph.finish(&job.commits, job.writer);
        assert_eq!(
            graph.nodes.values().filter(|node| node.done).count(),
            index + 1
        );
        observations.push(json!({"commit":end,"rows":actual_rows,"commands":actual,"checkpoint":committed,"synced":end,"completed_events":index+1}));
        let replayed = transact(
            &mut down,
            &mut batch,
            Session {
                feed: &feed,
                checkpoint,
                end: Some(end),
                child_hash: None,
            },
            &mut control,
            &mut pd,
        )
        .await?;
        assert_eq!(replayed, 0);
        assert_eq!(batch.attempts, 1);
        assert_eq!(callback_count.load(Ordering::SeqCst), index + 1);
        checkpoint = end;
    }
    assert_eq!(graph.nodes.values().filter(|node| node.done).count(), 2);
    assert_eq!(graph.through(3), 3);
    control.sql_transport.close(&mut down).await?;
    down.close().await?;
    // Supplemental real-server failure: the original Go large-event case has
    // no failure input. Do not count this as its separate DML-error root.
    admin.execute("DROP TABLE test.t").await?;
    let failed_feed = format!("{feed}-failure");
    let mut down = crate::sql_sink::connect(uri.as_str()).await?;
    sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
        .bind(&failed_feed)
        .execute(&mut down)
        .await?;
    let (_stop, mut control) = make_control(uri.as_str(), &sink);
    let mut graph = new_graph(&sink, &events);
    let jobs = graph.flushes(1 << 20);
    assert_eq!(jobs.len(), 1);
    let failed_callback_count = Arc::new(AtomicUsize::new(0));
    let failed_completed = failed_callback_count.clone();
    let mut batch = NativeBatch {
        feed: failed_feed.clone(),
        events: vec![events[0].clone()],
        end: 2,
        attempts: 0,
        callbacks: vec![Box::new(move || {
            failed_completed.fetch_add(1, Ordering::SeqCst);
        })],
    };
    let error = transact(
        &mut down,
        &mut batch,
        Session {
            feed: &failed_feed,
            checkpoint: 0,
            end: Some(2),
            child_hash: None,
        },
        &mut control,
        &mut pd,
    )
    .await
    .unwrap_err();
    assert_eq!(crate::sql_writer::number(&error), Some(1146));
    assert_eq!(batch.attempts, 1);
    let failed_checkpoint: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&failed_feed)
            .fetch_one(&mut admin)
            .await?;
    assert_eq!(failed_checkpoint, 0);
    assert_eq!(failed_callback_count.load(Ordering::SeqCst), 0);
    assert_eq!(
        crate::synced_status::last(&mut admin, &failed_feed).await?,
        0
    );
    assert_eq!(
        control
            .stats
            .last_synced_ts
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    assert_eq!(graph.nodes.values().filter(|node| node.done).count(), 0);
    assert_eq!(graph.through(3), 1);
    control.sql_transport.close(&mut down).await?;
    down.close().await?;
    admin.close().await?;
    println!(
        "MYSQL_SINK_NATIVE_LARGE {}",
        json!({"root":ROOT,"original_events":observations,"completed_events":2,
        "sink_max_rows":sink["max_txn_rows"],"writer_max_rows":sink["config"]["exported"]["MaxTxnRow"],
        "supplemental_missing_table_failure":{"code":1146,"checkpoint":failed_checkpoint,"synced":0,"completed_events":0},
        "source_decoded_chunks_not_TiKV":true,"Go_callback_closures_not_invoked_by_Rust_adapter":true,"Rust_post_flush_callback_executions":callback_count.load(Ordering::SeqCst),
        "Rust_failed_flush_callback_executions":failed_callback_count.load(Ordering::SeqCst),
        "reconciled_success_did_not_reexecute_or_renotify":true})
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_BATCH_TARGET and ADMIN with packet-setting permission"]
async fn original_sink_batch_count_and_bytes_use_actual_workers_and_native_packet_limit(
) -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/mysql-sink-original-native.json"
    ))?;
    let calls = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            row["root"] == "TestMysqlSinkBatchConfig"
                && row["kind"]
                    .as_str()
                    .unwrap()
                    .starts_with("operation_Sink.Batch")
        })
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 2);
    let sink = &calls[0]["data"]["arguments"]["items"][0]["value"];
    assert_eq!(*sink, calls[1]["data"]["arguments"]["items"][0]["value"]);
    let config = &sink["config"]["exported"];
    let actual_writers = sink["dml_writers"].as_u64().unwrap();
    let max_rows = sink["max_txn_rows"].as_u64().unwrap();
    let expected_count = calls
        .iter()
        .find(|call| call["kind"] == "operation_Sink.BatchCount")
        .unwrap()["data"]["returns"]["items"][0]["value"]
        .as_u64()
        .unwrap();
    let expected_bytes = calls
        .iter()
        .find(|call| call["kind"] == "operation_Sink.BatchBytes")
        .unwrap()["data"]["returns"]["items"][0]["value"]
        .as_u64()
        .unwrap();
    assert_eq!(config["WorkerCount"], 64);
    assert_eq!(actual_writers, 3);
    assert_eq!(config["MaxTxnRow"], max_rows);
    assert_eq!(config["MaxAllowedPacket"], expected_bytes);
    let target = std::env::var("MYSQL_SINK_BATCH_TARGET")?;
    let admin_uri = std::env::var("MYSQL_SINK_BATCH_ADMIN")?;
    let mut admin = crate::sql_sink::connect(&admin_uri).await?;
    let saved: u64 = sqlx::query_scalar("SELECT CAST(@@global.max_allowed_packet AS UNSIGNED)")
        .fetch_one(&mut admin)
        .await?;
    admin
        .execute(format!("SET GLOBAL max_allowed_packet = {expected_bytes}").as_str())
        .await?;
    let result: Result<Value> = async {
        let mut url = reqwest::Url::parse(&target)?;
        url.query_pairs_mut()
            .append_pair(
                "worker-count",
                &config["WorkerCount"].as_u64().unwrap().to_string(),
            )
            .append_pair("max-txn-row", &max_rows.to_string())
            .append_pair(
                "cache-prep-stmts",
                &config["CachePrepStmts"].as_bool().unwrap().to_string(),
            );
        let uri = url.as_str();
        let mut down = crate::sql_sink::connect(uri).await?;
        let mut transport = crate::sql_transport::State::default();
        transport.configure(crate::sql_transport::Spec::parse(uri)?, uri);
        // The original synthetic Sink has a 64-worker config and a three-entry
        // writer list. Model its actual writers, plus the transport's spare.
        let pool = crate::sql_pool::Pool::new(uri, actual_writers + 1, 16 * 1024)?;
        transport.attach_pool(pool.clone());
        let workers = transport.workers(&mut down).await?;
        assert_eq!(workers as u64, actual_writers);
        let batch = crate::sql_batch::Spec::parse(uri)?;
        assert_eq!(batch.max_rows as u64, max_rows);
        let mut graph = Graph::new(workers, batch.max_rows);
        // Synthetic one-row events expose the production graph's capacity;
        // the original getter case contains no source rows or SQL execution.
        for ts in 1..=(expected_count * 2 + 3) {
            graph.add(ts, 112, "test.t".to_owned(), 1, BTreeSet::new())?;
        }
        graph.assign()?;
        let flushes = graph.flushes(1 << 20);
        assert_eq!(flushes.len(), workers);
        assert!(flushes
            .iter()
            .all(|flush| flush.commits.len() == batch.max_rows));
        let count = flushes
            .iter()
            .map(|flush| flush.commits.len())
            .sum::<usize>();
        assert_eq!(count as u64, expected_count);
        let bytes = transport.max_packet().unwrap();
        assert_eq!(bytes, expected_bytes);
        transport.close(&mut down).await?;
        pool.close().await?;
        down.close().await?;
        Ok(
            json!({"actual_workers":workers,"configured_workers":config["WorkerCount"],
            "max_rows":max_rows,"batch_count":count,"batch_bytes":bytes,
            "synthetic_backlog_not_original_source_rows":true}),
        )
    }
    .await;
    admin
        .execute(format!("SET GLOBAL max_allowed_packet = {saved}").as_str())
        .await?;
    let restored: u64 = sqlx::query_scalar("SELECT CAST(@@global.max_allowed_packet AS UNSIGNED)")
        .fetch_one(&mut admin)
        .await?;
    assert_eq!(restored, saved);
    admin.close().await?;
    let observed = result?;
    println!(
        "MYSQL_SINK_NATIVE_BATCH_CONFIG {}",
        json!({"completed":true,
        "root":"TestMysqlSinkBatchConfig","observed":observed,
        "packet_limit_restored":true,"original_SQL_driver_calls":0,
        "native_settings_queries_are_supplemental":true})
    );
    Ok(())
}

#[path = "pinned_mysql_sink_tests/basic.rs"]
mod basic;
