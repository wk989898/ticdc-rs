//! Preserve the raw event and its separately observed complete source job.
use super::*;
use crate::sql_timestamp::native_driver_fault;

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_BASIC_DML, CONTROL, ADMIN and PD"]
async fn original_plain_ddl_driver_error_leaves_actual_apply_and_raw_event_unacknowledged(
) -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/mysql-sink-original-native.json"
    ))?;
    let root = "TestMysqlSinkMeetsDDLError";
    let records = fixture["records"].as_array().unwrap();
    let calls = records
        .iter()
        .filter(|r| r["root"] == root && r["kind"] == "operation_Sink.WriteBlockEvent")
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 1);
    let call = calls[0];
    let args = &call["data"]["arguments"]["items"];
    let sink = &args[0]["value"];
    let raw = &args[1]["value"];
    assert_eq!(raw["event"]["type"], 0);
    assert!(raw["table_info"].is_null());
    assert_eq!(raw["event"]["finished_ts"], 2);
    assert_eq!(raw["flush_callback_count"], 1);
    let jobs = records
        .iter()
        .filter(|r| {
            r["root"] == root && r["kind"] == "assertion" && r["data"]["helper"] == "NotNil"
        })
        .collect::<Vec<_>>();
    assert_eq!(jobs.len(), 1);
    let job = jobs[0]["data"]["arguments"]["items"][0]["value"].clone();
    assert_eq!(job["type"], 3);
    assert_eq!(job["query"], raw["event"]["query"]);
    let errors = records
        .iter()
        .filter(|r| {
            r["root"] == root
                && r["kind"] == "sqlmock_driver_end"
                && r["data"]["operation"] == "ExecContext"
                && r["data"]["returns"]["items"][1]["value"] == "connect: connection refused"
        })
        .collect::<Vec<_>>();
    assert_eq!(errors.len(), 1);
    let original = &errors[0]["data"]["returns"]["items"][1];
    assert_eq!(original["go_type"], "*errors.errorString");
    let message = original["value"].as_str().unwrap();
    assert_eq!(call["data"]["after"]["value"]["normal"], false);
    let mut admin = crate::sql_sink::connect(&std::env::var("MYSQL_SINK_BASIC_ADMIN")?).await?;
    crate::worker::metadata(&mut admin).await?;
    admin.execute("CREATE DATABASE IF NOT EXISTS test").await?;
    let mut pd = Pd::connect(&std::env::var("MYSQL_SINK_BASIC_PD")?).await?;
    let uri = std::env::var("MYSQL_SINK_BASIC_DML")?;
    let control_uri = std::env::var("MYSQL_SINK_BASIC_CONTROL")?;
    let mut observations = Vec::new();
    for mode in ["raw_type_zero_event", "complete_original_source_job"] {
        admin.execute("DROP TABLE IF EXISTS test.t").await?;
        admin
            .execute("DROP TABLE IF EXISTS tidb_cdc.ddl_ts_v1")
            .await?;
        let baseline: u64 = if mode == "raw_type_zero_event" { 0 } else { 1 };
        let feed = format!("native-DDL-plain-{}", uuid::Uuid::new_v4().simple());
        let (_stop, mut control) = make_control(&uri, sink);
        let data_pool = crate::sql_pool::Pool::new(&uri, 2, 16 * 1024)?;
        let control_pool = crate::sql_pool::Pool::new(&control_uri, 2, 16 * 1024)?;
        assert!(!Arc::ptr_eq(&data_pool, &control_pool));
        control.sql_transport.attach_pool(data_pool.clone());
        control.sql_control = Some(control_pool.clone());
        let mut down = data_pool.take().await?;
        let before = Table::absent("test", "t");
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
            .bind(&feed)
            .bind(baseline)
            .bind(&before.fingerprint)
            .execute(&mut *down)
            .await?;
        crate::synced_status::record(&mut down, &feed, "serial", baseline).await?;
        control
            .stats
            .last_synced_ts
            .store(baseline, Ordering::SeqCst);
        let callbacks = Arc::new(AtomicUsize::new(0));
        let attempts = Arc::new(AtomicUsize::new(0));
        let mut completion = Completion::counter(&callbacks);
        let query;
        let error;
        if mode == "raw_type_zero_event" {
            query = raw["event"]["query"].as_str().unwrap().to_owned();
            error = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                native_driver_fault::scope(
                    &query,
                    message,
                    attempts.clone(),
                    completion.after(Box::pin(flush_ddl(&mut control, &feed, call, &mut admin))),
                ),
            )
            .await?
            .err()
            .expect("raw DDL driver failure unexpectedly succeeded");
            assert_eq!(
                markers(&mut admin).await?,
                [
                    (0, "2".to_owned(), false, false),
                    (1, "2".to_owned(), false, false)
                ]
            );
        } else {
            let ddl = crate::ddl::Ddl::from_source_job(job.clone(), 2, &before)?;
            query = ddl.query.clone();
            error = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                native_driver_fault::scope(
                    &query,
                    message,
                    attempts.clone(),
                    completion.after(Box::pin(ddl.apply(
                        &mut down,
                        &feed,
                        baseline,
                        &before,
                        &mut control,
                        &mut pd,
                        None,
                    ))),
                ),
            )
            .await?
            .err()
            .expect("actual DDL apply driver failure unexpectedly succeeded");
            let saved: String = sqlx::query_scalar(
                "SELECT job_json FROM tidb_cdc.pending_ddl WHERE feed=? AND ts=2",
            )
            .bind(&feed)
            .fetch_one(&mut admin)
            .await?;
            assert_eq!(serde_json::from_str::<Value>(&saved)?, job);
        }
        if mode == "raw_type_zero_event" {
            assert!(error.to_string().contains(message), "{error:#}");
        }
        // The original assertion requires an error, without asserting its
        // display. TiDB may reconcile an uncertain submission through its
        // persisted job identity and return MissingJob instead of the driver
        // payload. Keep that observable result rather than inventing a cause.
        assert_eq!(crate::sql_writer::number(&error), None);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert_eq!(callbacks.load(Ordering::SeqCst), 0);
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut admin)
                .await?;
        let history: u64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.schema_history WHERE feed=?",
        )
        .bind(&feed)
        .fetch_one(&mut admin)
        .await?;
        assert_eq!((checkpoint, history), (baseline, 0));
        assert_eq!(
            crate::synced_status::last(&mut admin, &feed).await?,
            baseline
        );
        assert_eq!(
            control.stats.last_synced_ts.load(Ordering::SeqCst),
            baseline
        );
        assert!(crate::ddl::table_engine(&mut admin, "test", "t")
            .await?
            .is_none());
        control.sql_transport.close(&mut down).await?;
        down.release().await?;
        data_pool.close().await?;
        control.sql_control.take().unwrap().close().await?;
        observations.push(
            json!({"mode":mode,"query":query,"original_error_message":message,
            "driver_errno":null,"driver_attempts":1,"delivery_returned_error":true,
            "returned_error":format!("{error:#}"),
            "completion_callbacks":0,"previous_checkpoint":baseline,"checkpoint":checkpoint,"history_rows":history,"synced":baseline,
            "raw_event_type_preserved":0,"original_source_job_type":3,
            "fault_is_task_scoped_native_SQLx_Protocol":true,"target_table_absent":true,
            "persistent_health_flag_synthesized":false}),
        );
    }
    println!(
        "MYSQL_SINK_DDL_PLAIN_ERROR {}",
        json!({"completed":true,"root":root,
        "observations":observations,"original_plain_error_not_replaced_by_protocol_errno":true,
        "production_future_and_source_ack_mapping_still_requires_qualification":true,
        "new_original_root_credit":0})
    );
    Ok(())
}
