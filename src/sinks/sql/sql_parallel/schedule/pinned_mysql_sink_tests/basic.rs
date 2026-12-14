//! Service witness for the two original successful outer-sink flows.
//! DDL notifications here adapt Rust future completion to the Go callback API;
//! they do not claim that Ddl::apply has an internal callback hook.
use super::*;
use std::future::Future;

struct Completion(Vec<Box<dyn FnOnce() + Send>>);
impl Completion {
    fn counter(counter: &Arc<AtomicUsize>) -> Self {
        let counter = counter.clone();
        Self(vec![Box::new(move || {
            counter.fetch_add(1, Ordering::SeqCst);
        })])
    }
    fn post_flush(&mut self) {
        for callback in self.0.drain(..) {
            callback();
        }
    }
    async fn after<T>(&mut self, future: impl Future<Output = Result<T>>) -> Result<T> {
        let value = future.await?;
        self.post_flush();
        Ok(value)
    }
}

async fn markers(down: &mut MySqlConnection) -> Result<Vec<(i64, String, bool, bool)>> {
    Ok(sqlx::query("SELECT table_id,ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' ORDER BY table_id")
        .fetch_all(down).await?.iter().map(|row|Ok((row.try_get(0)?,row.try_get(1)?,row.try_get(2)?,row.try_get(3)?))).collect::<Result<_>>()?)
}

async fn flush_ddl(
    control: &mut Control,
    feed: &str,
    call: &Value,
    admin: &mut MySqlConnection,
) -> Result<Value> {
    let event = &call["data"]["arguments"]["items"][1]["value"];
    assert_eq!(event["event"]["type"], 0);
    assert!(event["table_info"].is_null());
    let ts = event["event"]["finished_ts"].as_u64().unwrap();
    // Sink snapshots omit changefeed identity. The original marker SQL gives
    // test/test; project that identity into the existing native writer adapter.
    let mut projected = call.clone();
    projected["data"]["arguments"]["items"][0]["value"]["changefeed"] = json!("test/test");
    let pending = crate::ddl_ts::pre_original_mysql_writer_event(control, feed, &projected).await?;
    let before = markers(admin).await?;
    assert_eq!(
        before,
        vec![
            (0, ts.to_string(), false, false),
            (1, ts.to_string(), false, false)
        ]
    );
    let pool = control.control_pool().await?;
    let mut connection = pool.take().await?;
    let connection_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut *connection)
        .await?;
    let result = crate::redo::execute_mysql_writer_native_event(
        &mut connection,
        event,
        &uuid::Uuid::new_v4().to_string(),
    )
    .await;
    connection.release().await?;
    result?;
    assert_eq!(markers(admin).await?, before);
    crate::ddl_ts::post(control, feed, ts, pending).await?;
    let after = markers(admin).await?;
    assert_eq!(
        after,
        vec![
            (0, ts.to_string(), true, false),
            (1, ts.to_string(), true, false)
        ]
    );
    Ok(
        json!({"before":before,"after":after,"DDL_connection_id":connection_id,
        "original_type":0,"source_metadata_missing":true,"identity_from_original_marker_SQL":"test/test"}),
    )
}

fn expected_dml(fixture: &Value, root: &str) -> Value {
    let matches = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            row["root"] == root
                && row["kind"] == "sqlmock_driver_begin"
                && row["data"]["operation"] == "ExecContext"
                && row["data"]["arguments"]["items"][1]["value"]
                    .as_str()
                    .is_some_and(|sql| sql.starts_with("BEGIN;INSERT INTO `test`.`t` "))
        })
        .collect::<Vec<_>>();
    assert_eq!(matches.len(), 1);
    let args = &matches[0]["data"]["arguments"]["items"];
    json!({"sql":args[1]["value"].as_str().unwrap().strip_prefix("BEGIN;").unwrap().strip_suffix(";COMMIT;").unwrap(),
        "arguments":args[2]["items"].as_array().unwrap().iter().map(|arg| {
            let value=&arg["value"]["value"];json!({"go_type":value["go_type"],"value":value["value"]})
        }).collect::<Vec<_>>()})
}

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_BASIC_DML, CONTROL, ADMIN and PD"]
async fn original_basic_and_separate_pool_events_complete_after_native_sql() -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/mysql-sink-original-native.json"
    ))?;
    assert_eq!(
        fixture["source_commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let mut admin = crate::sql_sink::connect(&std::env::var("MYSQL_SINK_BASIC_ADMIN")?).await?;
    crate::worker::metadata(&mut admin).await?;
    admin.execute("CREATE DATABASE IF NOT EXISTS test").await?;
    let mut pd = Pd::connect(&std::env::var("MYSQL_SINK_BASIC_PD")?).await?;
    let mut dml_uri = reqwest::Url::parse(&std::env::var("MYSQL_SINK_BASIC_DML")?)?;
    dml_uri
        .query_pairs_mut()
        .append_pair("worker-count", "1")
        .append_pair("cache-prep-stmts", "false")
        .append_pair("multi-stmt-enable", "true");
    let control_uri = std::env::var("MYSQL_SINK_BASIC_CONTROL")?;
    let records = fixture["records"].as_array().unwrap();
    crate::sql_transport::native_writer_observer::initialize();
    let mut observations = Vec::new();
    for root in [
        "TestMysqlSinkBasicFunctionality",
        "TestMysqlSinkUsesSeparateDMLAndControlDBPools",
    ] {
        admin.execute("DROP TABLE IF EXISTS test.t").await?;
        admin
            .execute("DROP TABLE IF EXISTS tidb_cdc.ddl_ts_v1")
            .await?;
        let calls = |kind: &str| {
            records
                .iter()
                .filter(|row| row["root"] == root && row["kind"] == kind)
                .collect::<Vec<_>>()
        };
        let ddl_calls = calls("operation_Sink.WriteBlockEvent");
        let dml_calls = calls("operation_Sink.AddDMLEvent");
        assert_eq!(ddl_calls.len(), 1);
        assert_eq!(dml_calls.len(), 1);
        let dml_args = &dml_calls[0]["data"]["arguments"]["items"];
        let sink = &dml_args[0]["value"];
        let event = dml_args[1]["value"].clone();
        assert_eq!(event["event"]["commit_ts"], 2);
        assert_eq!(event["event"]["length"], 2);
        assert_eq!(event["flush_callback_count"], 1);
        let source_table = table(&event);
        let job_assertions = calls("assertion")
            .into_iter()
            .filter(|row| row["data"]["helper"] == "NotNil")
            .collect::<Vec<_>>();
        assert_eq!(job_assertions.len(), 1);
        let job = &job_assertions[0]["data"]["arguments"]["items"][0]["value"];
        let job_table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t")?;
        assert_eq!(job_table.id, source_table.id);
        assert_eq!(job_table.qualified, source_table.qualified);
        assert_eq!(
            job["query"],
            ddl_calls[0]["data"]["arguments"]["items"][1]["value"]["event"]["query"]
        );
        assert_eq!(
            sink["same_db_pool"],
            root == "TestMysqlSinkBasicFunctionality"
        );
        let expected = expected_dml(&fixture, root);
        let feed = format!("native-sink-basic-{}", uuid::Uuid::new_v4().simple());
        let (_stop, mut control) = make_control(dml_uri.as_str(), sink);
        let data_pool = crate::sql_pool::Pool::new(dml_uri.as_str(), 2, 16 * 1024)?;
        let control_pool = crate::sql_pool::Pool::new(&control_uri, 2, 16 * 1024)?;
        assert!(!Arc::ptr_eq(&data_pool, &control_pool));
        control.sql_transport.attach_pool(data_pool.clone());
        control.sql_control = Some(control_pool.clone());
        let mut down = data_pool.take().await?;
        let spare = data_pool.take().await?;
        let data_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *down)
            .await?;
        // The DDL and its native markers must complete while every data slot
        // is held. No DML/preparation slot is borrowed by the control path.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), data_pool.reserve())
                .await
                .is_err()
        );
        let callbacks = Arc::new(AtomicUsize::new(0));
        let mut ddl_completion = Completion::counter(&callbacks);
        let ddl = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            ddl_completion.after(flush_ddl(&mut control, &feed, ddl_calls[0], &mut admin)),
        )
        .await??;
        assert_eq!(callbacks.load(Ordering::SeqCst), 1);
        assert_ne!(ddl["DDL_connection_id"].as_u64().unwrap(), data_id);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), data_pool.reserve())
                .await
                .is_err()
        );
        spare.release().await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,1,'{}')")
            .bind(&feed)
            .execute(&mut *down)
            .await?;
        let mut graph = new_graph(sink, std::slice::from_ref(&event));
        let jobs = graph.flushes(1 << 20);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].commits, [2]);
        let completed = callbacks.clone();
        let stats = control.stats.clone();
        let mut batch = NativeBatch {
            feed: feed.clone(),
            events: vec![event],
            end: 2,
            attempts: 0,
            callbacks: vec![Box::new(move || {
                assert_eq!(stats.last_synced_ts.load(Ordering::SeqCst), 2);
                completed.fetch_add(1, Ordering::SeqCst);
            })],
        };
        crate::sql_transport::native_writer_observer::begin();
        let rows = transact(
            &mut down,
            &mut batch,
            Session {
                feed: &feed,
                checkpoint: 1,
                end: Some(2),
                child_hash: None,
            },
            &mut control,
            &mut pd,
        )
        .await?;
        let commands = crate::sql_transport::native_writer_observer::finish();
        assert_eq!(rows, 2);
        assert_eq!(batch.attempts, 1);
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["sql"], expected["sql"]);
        assert_eq!(commands[0]["arguments"], expected["arguments"]);
        assert_eq!(callbacks.load(Ordering::SeqCst), 2);
        graph.finish(&jobs[0].commits, jobs[0].writer);
        assert_eq!(graph.through(2), 2);
        let actual_rows = sqlx::query("SELECT id,name FROM test.t ORDER BY id")
            .fetch_all(&mut admin)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.try_get::<i64, _>(0)?,
                    String::from_utf8(row.try_get::<Vec<u8>, _>(1)?)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(
            actual_rows,
            [(1, "test".to_owned()), (2, "test2".to_owned())]
        );
        let explicit = calls("operation_DDLEvent.PostFlush");
        if root == "TestMysqlSinkBasicFunctionality" {
            assert_eq!(explicit.len(), 1);
            let event = &explicit[0]["data"]["arguments"]["items"][0]["value"];
            assert_eq!(event["event"]["finished_ts"], 4);
            assert_eq!(event["flush_callback_count"], 1);
            let mut completion = Completion::counter(&callbacks);
            completion.post_flush();
            completion.post_flush();
            assert_eq!(callbacks.load(Ordering::SeqCst), 3);
            // The original explicit notification does not run a second DDL.
            assert_eq!(
                markers(&mut admin).await?,
                vec![(0, "1".into(), true, false), (1, "1".into(), true, false)]
            );
        } else {
            assert!(explicit.is_empty());
        }
        let expected_count = if root == "TestMysqlSinkBasicFunctionality" {
            3
        } else {
            2
        };
        assert_eq!(callbacks.load(Ordering::SeqCst), expected_count);
        let failed_callbacks = Arc::new(AtomicUsize::new(0));
        let mut failed_completion = Completion::counter(&failed_callbacks);
        let mut failed_call = ddl_calls[0].clone();
        failed_call["data"]["arguments"]["items"][1]["value"]["event"]["finished_ts"] = json!(5);
        let error = failed_completion
            .after(flush_ddl(&mut control, &feed, &failed_call, &mut admin))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("already exists"), "{error:#}");
        assert_eq!(failed_callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(
            markers(&mut admin).await?,
            vec![(0, "5".into(), false, false), (1, "5".into(), false, false)]
        );
        control.sql_transport.close(&mut down).await?;
        down.release().await?;
        data_pool.close().await?;
        control.sql_control.take().unwrap().close().await?;
        observations.push(json!({"root":root,"DDL":ddl,"DML":commands,"rows":actual_rows,"completed_events":expected_count,
            "DDL_success_future_continuation_callbacks":1,"DML_production_post_flush_callbacks":1,"explicit_DDL_post_flush_callbacks":expected_count-2,
            "all_data_slots_held_during_DDL":true,"control_pool_distinct":true,"supplemental_existing_table_failure_callbacks":0,
            "original_shared_pool":sink["same_db_pool"],"Rust_control_pool_independence_is_intentional":true}));
    }
    admin.close().await?;
    println!(
        "MYSQL_SINK_NATIVE_BASIC {}",
        json!({"completed":true,"observations":observations,
        "DDL_callbacks_are_test_adapter_Rust_success_continuations":true,"DDL_production_internal_callback_hook_claimed":false,
        "Go_callback_closures_invoked":false,"source_decoded_chunks_not_TiKV":true,"new_original_root_credit":0,
        "supplemental_failure_is_not_either_original_error_root":true})
    );
    Ok(())
}

#[path = "basic/production.rs"]
mod production;

#[path = "basic/dml_retry.rs"]
mod dml_retry;

#[path = "basic/ddl_error.rs"]
mod ddl_error;
