//! Native decoded chunk inputs through the real transaction and row executor.
//! This is a controlled Batch adapter, not a TiKV subscription or KV fixture.
use super::*;
use crate::{
    codec::Table,
    sql_batch::{Kind, Row},
    sql_compaction::{self, Change, Event},
};
use serde_json::{json, Value};
use sqlx::{Executor, Row as _};

#[path = "pinned_mysql_writer_live_tests/async_ddl_tests.rs"]
mod async_ddl_tests;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn raw_bytes(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|offset| u8::from_str_radix(&text[offset..offset + 2], 16).unwrap())
        .collect()
}

fn events(input: &Value, table: &Table) -> Vec<Event> {
    input["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|input| {
            let value = &input["value"];
            assert_eq!(value["physical_chunk_rows_are_source_input_not_KV"], true);
            let types = value["row_types"]["items"].as_array().unwrap();
            let rows = value["physical_chunk_rows"].as_array().unwrap();
            assert_eq!(rows.len(), types.len());
            let info = &value["table_info"];
            let columns = info["table_info"]["cols"].as_array().unwrap();
            let metadata = Table::from_value(
                &info["table_info"],
                info["schema"].as_str().unwrap(),
                info["table"].as_str().unwrap(),
            )
            .unwrap();
            assert_eq!(table.fingerprint, metadata.fingerprint);
            Event {
                commit: value["event"]["commit_ts"].as_u64().unwrap(),
                replicating: value["event"]["replicating_ts"].as_u64().unwrap(),
                rows: rows
                    .iter()
                    .zip(types)
                    .map(|(row, kind)| {
                        assert_eq!(kind["value"], 1, "native generateBatchSQL input kind");
                        let row = row.as_array().unwrap();
                        let values = table
                            .columns
                            .iter()
                            .map(|column| {
                                let position = columns
                                    .iter()
                                    .position(|raw| raw["id"] == column.id)
                                    .unwrap();
                                let raw = &row[position];
                                assert_eq!(raw["column_index"], position);
                                if raw["is_null"] == true {
                                    return "NULL".to_owned();
                                }
                                let bytes = raw_bytes(raw["raw_hex"].as_str().unwrap());
                                match column.tp {
                                    3 | 8 => {
                                        i64::from_le_bytes(bytes.try_into().unwrap()).to_string()
                                    }
                                    15 | 253 | 254 => crate::codec::hex_literal(&bytes),
                                    other => panic!("unexpected native chunk type {other}"),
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
        })
        .collect()
}

struct NativeBatch {
    input: Value,
    feed: String,
    end: u64,
    attempts: usize,
}
#[async_trait::async_trait]
impl Batch for NativeBatch {
    async fn has_dml(
        &mut self,
        _: &mut MySqlConnection,
        _: &mut Control,
        _: &mut Pd,
    ) -> Result<bool> {
        Ok(self.input["items"]
            .as_array()
            .is_some_and(|events| !events.is_empty()))
    }
    async fn execute(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        _: &mut Pd,
    ) -> Result<u64> {
        self.attempts += 1;
        let input = self.input["items"].as_array().cloned().unwrap_or_default();
        let mut count = 0;
        if let Some(first) = input.first() {
            let info = &first["value"]["table_info"];
            let table = Table::from_value(
                &info["table_info"],
                info["schema"].as_str().unwrap(),
                info["table"].as_str().unwrap(),
            )?;
            let decoded = events(&self.input, &table);
            count = decoded.iter().map(|event| event.rows.len() as u64).sum();
            control.synced_ts = decoded.iter().map(|event| event.commit).max().unwrap_or(0);
            let size = input
                .iter()
                .map(|event| {
                    event["value"]["event"]["approximate_size"]
                        .as_u64()
                        .unwrap()
                })
                .sum();
            control
                .sql_transport
                .begin_range(size, control.sorter.memory_quota_bytes);
            let spec = control.sql_batch.clone();
            let prepared = sql_compaction::prepare(
                decoded,
                &table,
                &spec,
                control.safe_mode,
                control.sql_writer.safe(false, 0, 0),
                None,
            )?;
            for batch in prepared {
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
        }
        // The Rust owner publishes its progress atomically with user rows.
        // This bookkeeping has no counterpart in the Go Flush input API.
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
            .bind(self.end)
            .bind(&self.feed)
            .execute(down)
            .await?;
        Ok(count)
    }
}
fn projected_argument(arg: &Value) -> Value {
    json!({"go_type":arg["go_type"],"value":arg["value"]})
}
fn native_commands(native: &Value, call: &Value) -> Vec<Value> {
    native["records"].as_array().unwrap().iter().filter(|record|record["test"]==call["test"] && record["kind"]=="sqlmock_driver_begin"
        && record["sequence"].as_u64().unwrap()<call["sequence"].as_u64().unwrap() && record["data"]["operation"]=="ExecContext")
        .filter_map(|record| {
            let args=&record["data"]["arguments"]["items"];
            let query=args[1]["value"].as_str().unwrap();
            let sql=query.strip_prefix("BEGIN;")?.strip_suffix(";COMMIT;")?;
            Some(json!({"sql":sql,"arguments":args[2]["items"].as_array().unwrap().iter().map(|arg|projected_argument(&arg["value"]["value"])).collect::<Vec<_>>()}))
        }).collect()
}

#[tokio::test]
#[ignore = "requires owned MYSQL_WRITER_DML_TARGET, ADMIN, PD, CONTROL and WIRE"]
async fn original_flush_dml_native_chunks_use_real_transactions_and_duplicate_retry() -> Result<()>
{
    let target = std::env::var("MYSQL_WRITER_DML_TARGET")?;
    let admin_uri = std::env::var("MYSQL_WRITER_DML_ADMIN")?;
    let arm = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DML_CONTROL")?);
    let mut pd = Pd::connect(&std::env::var("MYSQL_WRITER_DML_PD")?).await?;
    let mut admin = crate::sql_sink::connect(&admin_uri).await?;
    crate::worker::metadata(&mut admin).await?;
    crate::sql_transport::native_writer_observer::initialize();
    let native = fixture();
    let mut observations = Vec::new();
    for call in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "operation_Writer.Flush")
    {
        let before = &call["data"]["arguments"]["items"][0]["value"];
        let cfg = &before["config"]["exported"];
        let input = &call["data"]["arguments"]["items"][1];
        let raw_events = input["items"].as_array().cloned().unwrap_or_default();
        let mut expected_rows = Vec::new();
        if let Some(first) = raw_events.first() {
            let info = &first["value"]["table_info"];
            let table = Table::from_value(
                &info["table_info"],
                info["schema"].as_str().unwrap(),
                info["table"].as_str().unwrap(),
            )?;
            admin
                .execute(
                    format!(
                        "CREATE DATABASE IF NOT EXISTS {}",
                        crate::codec::quote(&table.db)
                    )
                    .as_str(),
                )
                .await?;
            admin
                .execute(format!("DROP TABLE IF EXISTS {}", table.qualified).as_str())
                .await?;
            admin.execute(table.create_sql(0)?.as_str()).await?;
            for event in &raw_events {
                for row in event["value"]["physical_chunk_rows"].as_array().unwrap() {
                    let row = row.as_array().unwrap();
                    let id = i64::from_le_bytes(
                        raw_bytes(row[0]["raw_hex"].as_str().unwrap())
                            .try_into()
                            .unwrap(),
                    );
                    let value = String::from_utf8(raw_bytes(row[1]["raw_hex"].as_str().unwrap()))?;
                    expected_rows.push((id, value));
                }
            }
        }
        let mut uri = reqwest::Url::parse(&target)?;
        for (key, field) in [
            ("cache-prep-stmts", "CachePrepStmts"),
            ("multi-stmt-enable", "MultiStmtEnable"),
        ] {
            uri.query_pairs_mut()
                .append_pair(key, if cfg[field] == true { "true" } else { "false" });
        }
        uri.query_pairs_mut().append_pair(
            "worker-count",
            &cfg["WorkerCount"].as_u64().unwrap().to_string(),
        );
        let mut down = crate::sql_sink::connect(uri.as_str()).await?;
        let feed = format!("native-writer-{}", uuid::Uuid::new_v4().simple());
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
            .bind(&feed)
            .execute(&mut down)
            .await?;
        let end = raw_events
            .iter()
            .map(|event| event["value"]["event"]["commit_ts"].as_u64().unwrap())
            .max()
            .unwrap_or(1);
        let (_stop, mut control) = Control::new(String::new());
        control.downstream = uri.to_string();
        control.safe_mode = cfg["SafeMode"].as_bool().unwrap();
        control.sql_tidb = Some(cfg["IsTiDB"].as_bool().unwrap());
        control.sql_batch = crate::sql_batch::Spec {
            enabled: cfg["BatchDMLEnable"].as_bool().unwrap(),
            max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
            ..Default::default()
        };
        control.sql_transport.configure(
            crate::sql_transport::Spec::parse(uri.as_str())?,
            uri.as_str(),
        );
        let expected = native_commands(&native, call);
        let duplicate = call["root"] == "TestMysqlWriter_FlushDML_DuplicateEntryRetry";
        if duplicate {
            let failure = native["records"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| {
                    row["test"] == call["test"]
                        && row["kind"] == "sqlmock_driver_end"
                        && row["data"]["operation"] == "ExecContext"
                        && row["data"]["returns"]["items"][1]["go_type"] != "<nil>"
                })
                .unwrap();
            let message = failure["data"]["returns"]["items"][1]["value"]
                .as_str()
                .unwrap();
            // The Go fixture raises a plain formatted error, not a typed
            // MySQLError. Use a non-1062 wire number and preserve that text.
            std::fs::write(&arm,json!({"mode":"ddl_ts_errors","errors":[{"match":"INSERT INTO `test`.`t`","code":9997,"message":message}]}).to_string())?;
        }
        let mut batch = NativeBatch {
            input: input.clone(),
            feed: feed.clone(),
            end,
            attempts: 0,
        };
        crate::sql_transport::native_writer_observer::begin();
        let result = transact(
            &mut down,
            &mut batch,
            Session {
                feed: &feed,
                checkpoint: 0,
                end: Some(end),
                child_hash: None,
            },
            &mut control,
            &mut pd,
        )
        .await;
        let actual = crate::sql_transport::native_writer_observer::finish();
        assert!(result.is_ok(), "{}: {result:?}", call["root"]);
        assert_eq!(actual.len(), expected.len(), "{}", call["root"]);
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual["sql"], expected["sql"]);
            assert_eq!(actual["arguments"], expected["arguments"]);
        }
        assert_eq!(
            control.sql_writer.error_safe,
            call["data"]["after"]["value"]["error_caused_safe_mode"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(batch.attempts, if duplicate { 2 } else { 1 });
        if duplicate {
            let remaining: Value = serde_json::from_slice(&std::fs::read(&arm)?)?;
            assert_eq!(remaining["errors"], json!([]));
            std::fs::remove_file(&arm)?;
        }
        expected_rows.sort();
        let mut rows = Vec::new();
        if !raw_events.is_empty() {
            for row in sqlx::query("SELECT id,name FROM test.t ORDER BY id")
                .fetch_all(&mut admin)
                .await?
            {
                rows.push((
                    row.try_get::<i64, _>(0)?,
                    String::from_utf8(row.try_get::<Vec<u8>, _>(1)?)?,
                ));
            }
            assert_eq!(rows, expected_rows);
        }
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await?;
        assert_eq!(checkpoint, end);
        observations.push(json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],"actual_commands":actual,"expected_commands":expected,"rows":rows,"attempts":batch.attempts,"safe":control.sql_writer.error_safe,"owner_checkpoint":checkpoint,"decoded_chunk_input_not_KV":true}));
        control.sql_transport.close(&mut down).await?;
        down.close().await?;
    }
    assert_eq!(observations.len(), 5);
    admin.close().await?;
    println!("MYSQL_WRITER_NATIVE_FLUSH {}", json!(observations));
    Ok(())
}
