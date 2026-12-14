//! Original sink inputs through owned async execution on real TiDB/TiKV.
//! Prepared downstream rows keep the real backfill observable; source inputs
//! and decoded chunk bytes remain unchanged and are not claimed as TiKV input.
use super::*;
use crate::ddl::Ddl;
use sqlx::Row as _;
use std::{path::Path, time::Duration};

fn trace(path: &Path) -> Result<Vec<Value>> {
    std::fs::read(path)?
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| Ok(serde_json::from_slice(line)?))
        .collect()
}
fn body(call: &Value) -> &Value {
    &call["data"]["arguments"]["items"][1]["value"]
}
fn blocked(call: &Value) -> Vec<(String, String)> {
    body(call)["event"]["blocked_table_names"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|name| {
            (
                name["SchemaName"].as_str().unwrap().into(),
                name["TableName"].as_str().unwrap().into(),
            )
        })
        .collect()
}
fn inject_cancelled_probe(path: &Path, message: &str) -> Result<()> {
    std::fs::write(path, json!({"mode":"ddl_ts_errors","errors":[{"match":"JOB_TYPE LIKE 'add index%'","code":1317,"message":message}]}).to_string())?;
    Ok(())
}
fn cancelled_probe_consumed(path: &Path) -> Result<()> {
    let state: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    assert_eq!(state["errors"], json!([]));
    std::fs::remove_file(path)?;
    Ok(())
}
async fn native_state(down: &mut MySqlConnection, id: u64) -> Result<String> {
    Ok(sqlx::query_scalar(
        "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
    )
    .bind(id)
    .fetch_one(down)
    .await?)
}
async fn mark_pre(
    control: &mut Control,
    feed: &str,
    call: &Value,
) -> Result<Option<crate::ddl_ts::Pending>> {
    crate::ddl_ts::pre_original_mysql_writer_event(control, feed, call).await
}
async fn mark_post(
    control: &mut Control,
    feed: &str,
    call: &Value,
    pending: Option<crate::ddl_ts::Pending>,
) -> Result<()> {
    crate::ddl_ts::post(
        control,
        feed,
        body(call)["event"]["finished_ts"].as_u64().unwrap(),
        pending,
    )
    .await
}
async fn raw_ddl(
    down: &mut MySqlConnection,
    control: &mut Control,
    feed: &str,
    call: &Value,
) -> Result<()> {
    control.authority.as_ref().unwrap().check().await?;
    let pending = mark_pre(control, feed, call).await?;
    crate::redo::execute_mysql_writer_native_event(
        down,
        body(call),
        &uuid::Uuid::new_v4().to_string(),
    )
    .await?;
    mark_post(control, feed, call, pending).await
}

#[tokio::test]
#[ignore = "requires owned real TiDB/TiKV MYSQL_WRITER_ASYNC_TARGET, ADMIN, PD, CONTROL and WIRE"]
async fn original_async_ddl_accepts_real_running_index_and_keeps_native_event_order() -> Result<()>
{
    let target = std::env::var("MYSQL_WRITER_ASYNC_TARGET")?;
    let admin_uri = std::env::var("MYSQL_WRITER_ASYNC_ADMIN")?;
    let pd_uri = std::env::var("MYSQL_WRITER_ASYNC_PD")?;
    let arm = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_ASYNC_CONTROL")?);
    let wire = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_ASYNC_WIRE")?);
    let native = fixture();
    let records = native["records"].as_array().unwrap();
    let root_name = "TestMysqlWriter_AsyncDDL";
    let calls = records
        .iter()
        .filter(|row| {
            row["root"] == root_name
                && (row["kind"] == "operation_Writer.FlushDDLEvent"
                    || row["kind"] == "operation_Writer.Flush")
        })
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 5);
    assert_eq!(
        calls
            .iter()
            .map(|call| call["sequence"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        vec![69, 125, 131, 180, 229]
    );
    let dml_input = &calls[2]["data"]["arguments"]["items"][1];
    let info = &dml_input["items"][0]["value"]["table_info"];
    let context = Table::from_value(
        &info["table_info"],
        info["schema"].as_str().unwrap(),
        info["table"].as_str().unwrap(),
    )?;
    let mut job = json!({"type":body(calls[1])["event"]["type"],"query":body(calls[1])["event"]["query"],"schema_name":body(calls[1])["event"]["schema_name"],"table_name":body(calls[1])["event"]["table_name"],"sql_mode":0,"binlog":{"TableInfo":info["table_info"]}});
    let index = Ddl {
        ts: body(calls[1])["event"]["finished_ts"].as_u64().unwrap(),
        job: job.take(),
        target_job: None,
        table: context.clone(),
        query: body(calls[1])["event"]["query"].as_str().unwrap().into(),
        sql_mode: 0,
        renamed_from: None,
    };
    assert!(calls
        .iter()
        .filter(|call| call["kind"] == "operation_Writer.FlushDDLEvent")
        .all(|call| body(call)["table_info"].is_null()));
    let cancelled_queries = records
        .iter()
        .filter(|row| {
            row["root"] == root_name
                && row["kind"] == "sqlmock_driver_end"
                && row["data"]["operation"] == "QueryContext"
                && row["data"]["returns"]["items"][1]["value"]
                    == "canceling query due to user request"
        })
        .collect::<Vec<_>>();
    assert_eq!(cancelled_queries.len(), 2);
    let cancelled_message = cancelled_queries[0]["data"]["returns"]["items"][1]["value"]
        .as_str()
        .unwrap();
    let original_error = records
        .iter()
        .find(|row| {
            row["root"] == root_name
                && row["kind"] == "sqlmock_driver_end"
                && row["data"]["operation"] == "ExecContext"
                && row["data"]["returns"]["items"][1]["value"] == "invalid connection"
        })
        .unwrap();
    let mut admin = crate::sql_sink::connect(&admin_uri).await?;
    crate::worker::metadata(&mut admin).await?;
    let previous_speed: u64 =
        sqlx::query_scalar("SELECT CAST(@@global.tidb_ddl_reorg_max_write_speed AS UNSIGNED)")
            .fetch_one(&mut admin)
            .await?;
    admin
        .execute("SET GLOBAL tidb_ddl_reorg_max_write_speed=4096")
        .await?;
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence =
        crate::presence::Presence::register(&pd_uri, "default", "127.0.0.1:1", failed).await?;
    assert!(presence.try_lead().await?);
    let authority = presence.authority()?;
    crate::sql_transport::native_writer_observer::initialize();
    let token = &uuid::Uuid::new_v4().simple().to_string()[..12];
    let mut cases = Vec::new();
    let selected_case = std::env::var("MYSQL_WRITER_ASYNC_CASE").ok();
    for (case_index, disconnect) in [false, true].into_iter().enumerate() {
        let case_name = if disconnect {
            "submission_disconnected"
        } else {
            "observed_running"
        };
        if selected_case
            .as_ref()
            .is_some_and(|selected| selected != case_name)
        {
            continue;
        }
        let mut pd = Pd::connect(&pd_uri).await?;
        let feed = format!("{}:managed:{token}:async{case_index}", pd.cluster_id);
        let parent = authority
            .assign(
                &feed,
                b"native-async-writer".to_vec(),
                &authority.capture_id,
            )
            .await?;
        admin.execute("CREATE DATABASE IF NOT EXISTS test").await?;
        admin.execute("DROP TABLE IF EXISTS test.t").await?;
        admin.execute("DROP TABLE IF EXISTS test.t1").await?;
        admin
            .execute("DROP TABLE IF EXISTS tidb_cdc.ddl_ts_v1")
            .await?;
        let cfg = &calls[2]["data"]["arguments"]["items"][0]["value"]["config"]["exported"];
        let mut uri = reqwest::Url::parse(&target)?;
        uri.query_pairs_mut()
            .append_pair(
                "worker-count",
                &cfg["WorkerCount"].as_u64().unwrap().to_string(),
            )
            .append_pair(
                "cache-prep-stmts",
                if cfg["CachePrepStmts"] == true {
                    "true"
                } else {
                    "false"
                },
            )
            .append_pair(
                "multi-stmt-enable",
                if cfg["MultiStmtEnable"] == true {
                    "true"
                } else {
                    "false"
                },
            );
        let mut down = crate::sql_sink::connect(uri.as_str()).await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
            .bind(&feed)
            .execute(&mut down)
            .await?;
        // This is a sink-input fixture; it does not pretend the target PD is a
        // distinct source cluster or bypass an end-to-end source admission.
        crate::sql_session::claim(&mut down, Some(&parent), &feed, None).await?;
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(parent.clone());
        control.downstream = uri.to_string();
        control.sql_tidb = Some(true);
        control.safe_mode = cfg["SafeMode"].as_bool().unwrap();
        control.sql_batch = crate::sql_batch::Spec {
            enabled: cfg["BatchDMLEnable"].as_bool().unwrap(),
            max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
            ..Default::default()
        };
        control.sql_transport.configure(
            crate::sql_transport::Spec::parse(uri.as_str())?,
            uri.as_str(),
        );
        let first_trace = trace(&wire)?.len();
        let mut observations = Vec::new();
        raw_ddl(&mut down, &mut control, &feed, calls[0]).await?;
        observations.push(json!({"sequence":calls[0]["sequence"],"kind":calls[0]["kind"],"query":body(calls[0])["event"]["query"],"returned_error":false}));
        // Disjoint target-only preparation keeps a real native backfill live.
        for batch in 0..4 {
            let values = (0..250)
                .map(|row| format!("({},REPEAT('x',32))", 10000 + batch * 250 + row))
                .collect::<Vec<_>>()
                .join(",");
            admin
                .execute(format!("INSERT INTO test.t(id,name) VALUES {values}").as_str())
                .await?;
        }
        inject_cancelled_probe(&arm, cancelled_message)?;
        crate::ddl_job::refresh(
            &mut down,
            &feed,
            index.ts,
            Some(&blocked(calls[1])),
            &[&context],
            &control,
        )
        .await?;
        cancelled_probe_consumed(&arm)?;
        let pending = mark_pre(&mut control, &feed, calls[1]).await?;
        let started = std::time::Instant::now();
        let mut disconnect_proof = Value::Null;
        if disconnect {
            let (entered, resume) = crate::ddl_job::replay_tests::pause_missing(&feed);
            std::fs::write(&arm,json!({"mode":"gated_disconnect_after_forward","match":index.query,"commands":[3],"once":true,"release":false}).to_string())?;
            let trigger = async {
                tokio::time::timeout(Duration::from_secs(10), entered).await??;
                let mut configured: Value = serde_json::from_slice(&std::fs::read(&arm)?)?;
                configured["release"] = true.into();
                std::fs::write(&arm, configured.to_string())?;
                for _ in 0..500 {
                    if trace(&wire)?
                        .iter()
                        .skip(first_trace)
                        .any(|row| row["kind"] == "submission_client_disconnected")
                    {
                        let resumed = resume.send(()).is_ok();
                        return Ok::<Value, anyhow::Error>(
                            json!({"real_running_job_observed_before_disconnect":true,"proxy_disconnect_completed":true,"observer_resume_receiver_present":resumed}),
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                anyhow::bail!("submission disconnect was not observed")
            };
            let (result, proof) = tokio::join!(
                index.execute_controlled(&mut down, &feed, false, &mut control, &mut pd),
                trigger
            );
            assert!(result?);
            disconnect_proof = proof?;
            assert!(!arm.exists());
        } else {
            assert!(
                index
                    .execute_controlled(&mut down, &feed, false, &mut control, &mut pd)
                    .await?
            );
        }
        let accepted_ms = started.elapsed().as_millis();
        let (job_id, done, floor, session_id): (u64, bool, u64, u64) = sqlx::query_as(
            "SELECT job_id,done,job_floor,session_id FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?",
        )
        .bind(&feed)
        .bind(index.ts)
        .fetch_one(&mut admin)
        .await?;
        assert!(job_id > floor && !done);
        let state = native_state(&mut admin, job_id).await?;
        assert_eq!(state, "running");
        crate::ddl_job::validate(&mut down, &feed, &context).await?;
        mark_post(&mut control, &feed, calls[1], pending).await?;
        observations.push(json!({"sequence":calls[1]["sequence"],"kind":calls[1]["kind"],"query":index.query,"returned_error":false,"job_id":job_id,"job_floor":floor,"native_state":"running","done":done,"accepted_ms":accepted_ms,"submission_session_id":session_id,"disconnect_proof":disconnect_proof}));
        crate::ddl_job::refresh(&mut down, &feed, u64::MAX, None, &[&context], &control).await?;
        let mut batch = NativeBatch {
            input: dml_input.clone(),
            feed: feed.clone(),
            end: 3,
            attempts: 0,
        };
        crate::sql_transport::native_writer_observer::begin();
        let result = transact(
            &mut down,
            &mut batch,
            Session {
                feed: &feed,
                checkpoint: 0,
                end: Some(3),
                child_hash: None,
            },
            &mut control,
            &mut pd,
        )
        .await;
        let actual = crate::sql_transport::native_writer_observer::finish();
        assert_eq!(result?, 1);
        let expected = native_commands(&native, calls[2]);
        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual["sql"], expected["sql"]);
            assert_eq!(actual["arguments"], expected["arguments"]);
        }
        let state = native_state(&mut admin, job_id).await?;
        assert_eq!(state, "running");
        let row: (i64, Vec<u8>) = sqlx::query_as("SELECT id,name FROM test.t WHERE id=3")
            .fetch_one(&mut admin)
            .await?;
        assert_eq!(row, (3, b"test3".to_vec()));
        observations.push(json!({"sequence":calls[2]["sequence"],"kind":calls[2]["kind"],"returned_error":false,"actual_commands":actual,"native_state":"running","attempts":batch.attempts,"rows":1,"decoded_chunk_input_not_KV":true}));
        crate::ddl_job::refresh(
            &mut down,
            &feed,
            2,
            Some(&blocked(calls[3])),
            &[&context],
            &control,
        )
        .await?;
        raw_ddl(&mut down, &mut control, &feed, calls[3]).await?;
        let state = native_state(&mut admin, job_id).await?;
        assert_eq!(state, "running");
        observations.push(json!({"sequence":calls[3]["sequence"],"kind":calls[3]["kind"],"query":body(calls[3])["event"]["query"],"returned_error":false,"native_state":"running"}));
        inject_cancelled_probe(&arm, cancelled_message)?;
        let dependency = blocked(calls[4]);
        let dependency_tables = [&context];
        let mut waiting = Box::pin(crate::ddl_job::refresh(
            &mut down,
            &feed,
            3,
            Some(&dependency),
            &dependency_tables,
            &control,
        ));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut waiting)
                .await
                .is_err()
        );
        let blocked_state = native_state(&mut admin, job_id).await?;
        assert_eq!(blocked_state, "running");
        tokio::time::timeout(Duration::from_secs(60), waiting).await??;
        cancelled_probe_consumed(&arm)?;
        let done: bool =
            sqlx::query_scalar("SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                .bind(&feed)
                .bind(index.ts)
                .fetch_one(&mut admin)
                .await?;
        assert!(done);
        raw_ddl(&mut down, &mut control, &feed, calls[4]).await?;
        let columns = sqlx::query("SHOW COLUMNS FROM test.t")
            .fetch_all(&mut admin)
            .await?
            .iter()
            .map(|row| Ok(String::from_utf8(row.try_get::<Vec<u8>, _>("Field")?)?))
            .collect::<Result<Vec<String>>>()?;
        assert_eq!(columns, vec!["id", "name", "age"]);
        observations.push(json!({"sequence":calls[4]["sequence"],"kind":calls[4]["kind"],"query":body(calls[4])["event"]["query"],"returned_error":false,"wait_observed":true,"state_while_blocked":blocked_state,"job_done_before_DDL":true,"columns":columns}));
        let row_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM test.t")
            .fetch_one(&mut admin)
            .await?;
        assert_eq!(row_count, 1001);
        let jobs:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID>? AND DB_NAME='test' AND TABLE_NAME='t' AND JOB_TYPE LIKE 'add index%'").bind(floor).fetch_one(&mut admin).await?;
        assert_eq!(jobs, 1);
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut admin)
                .await?;
        assert_eq!(checkpoint, 3);
        let commands = trace(&wire)?
            .into_iter()
            .skip(first_trace)
            .filter(|row| row["kind"] == "request" && row["command"] == 3)
            .map(|row| row["sql"].clone())
            .collect::<Vec<_>>();
        let submitted = commands
            .iter()
            .filter(|sql| {
                sql.as_str()
                    .unwrap()
                    .split_once("*/")
                    .map_or(sql.as_str().unwrap(), |(_, body)| body.trim_start())
                    == index.query
            })
            .count();
        assert_eq!(submitted, 1);
        crate::sql_session::release(&mut down, &feed).await?;
        control.sql_control.take().unwrap().close().await?;
        let proof = json!({"case":case_name,"observations":observations,"cancelled_preprobes_retried":2,"prepared_downstream_rows":1000,"prepared_rows_are_not_source_events":true,"total_rows":row_count,"native_index_jobs":jobs,"index_submissions":submitted,"checkpoint":checkpoint,"commands":commands,"source_metadata_context_sequence":calls[2]["sequence"],"source_metadata_context_table_id":context.id,"missing_DDL_metadata_not_replaced":true});
        println!("MYSQL_WRITER_NATIVE_ASYNC_CASE {proof}");
        cases.push(proof);
    }
    assert!(!cases.is_empty());
    admin
        .execute(format!("SET GLOBAL tidb_ddl_reorg_max_write_speed={previous_speed}").as_str())
        .await?;
    presence.close().await;
    println!(
        "MYSQL_WRITER_NATIVE_ASYNC_DDL {}",
        json!({"completed":true,"root":root_name,"cases":cases,"original_connection_error":original_error["data"]["returns"]["items"][1],"original_cancelled_preprobes":cancelled_queries.iter().map(|row|row["data"]["returns"]["items"][1].clone()).collect::<Vec<_>>(),"real_running_jobs_not_timer_acceptance":true,"source_inputs_are_decoded_events_not_KV":true})
    );
    Ok(())
}
