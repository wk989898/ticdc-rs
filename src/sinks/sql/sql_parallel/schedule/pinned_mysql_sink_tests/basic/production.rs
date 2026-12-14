//! The actual production Ddl::apply future, using jobs observed in the Go roots.
//! The raw type-zero events remain covered by the separate native witness.
use super::*;

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_BASIC_DML, CONTROL, ADMIN, PD and CONTROL_FAULT"]
async fn original_jobs_complete_only_after_actual_ddl_apply_and_committed_dml() -> Result<()> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/mysql-sink-original-native.json"
    ))?;
    let records = fixture["records"].as_array().unwrap();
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
    let fault = std::path::PathBuf::from(std::env::var("MYSQL_SINK_BASIC_CONTROL_FAULT")?);
    crate::sql_transport::native_writer_observer::initialize();
    let mut observations = Vec::new();
    for root in [
        "TestMysqlSinkBasicFunctionality",
        "TestMysqlSinkUsesSeparateDMLAndControlDBPools",
    ] {
        admin.execute("DROP TABLE IF EXISTS test.t").await?;
        let calls = |kind: &str| {
            records
                .iter()
                .filter(|row| row["root"] == root && row["kind"] == kind)
                .collect::<Vec<_>>()
        };
        let assertions = calls("assertion");
        let jobs = assertions
            .iter()
            .filter(|row| row["data"]["helper"] == "NotNil")
            .collect::<Vec<_>>();
        assert_eq!(jobs.len(), 1);
        let job = jobs[0]["data"]["arguments"]["items"][0]["value"].clone();
        assert_eq!(job["type"], 3);
        let dml = calls("operation_Sink.AddDMLEvent");
        assert_eq!(dml.len(), 1);
        let args = &dml[0]["data"]["arguments"]["items"];
        let sink = &args[0]["value"];
        let event = args[1]["value"].clone();
        let source_table = table(&event);
        let before = Table::absent("test", "t");
        let ddl = crate::ddl::Ddl::from_source_job(job.clone(), 1, &before)?;
        assert_eq!(ddl.table.id, source_table.id);
        assert_eq!(ddl.table.qualified, source_table.qualified);
        let submitted_query = ddl.query.clone();
        let feed = format!("native-sink-DDL-entry-{}", uuid::Uuid::new_v4().simple());
        let (_stop, mut control) = make_control(dml_uri.as_str(), sink);
        let data_pool = crate::sql_pool::Pool::new(dml_uri.as_str(), 2, 16 * 1024)?;
        let control_pool = crate::sql_pool::Pool::new(&control_uri, 2, 16 * 1024)?;
        control.sql_transport.attach_pool(data_pool.clone());
        control.sql_control = Some(control_pool.clone());
        assert!(!Arc::ptr_eq(&data_pool, &control_pool));
        let mut down = data_pool.take().await?;
        let spare = data_pool.take().await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,?)")
            .bind(&feed)
            .bind(&before.fingerprint)
            .execute(&mut *down)
            .await?;
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), data_pool.reserve())
                .await
                .is_err()
        );
        let counter = Arc::new(AtomicUsize::new(0));
        let mut completion = Completion::counter(&counter);
        let applied = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            completion.after(Box::pin(ddl.apply(
                &mut down,
                &feed,
                0,
                &before,
                &mut control,
                &mut pd,
                None,
            ))),
        )
        .await??;
        assert_eq!(counter.load(Ordering::SeqCst), 1);
        assert_eq!(applied.id, source_table.id);
        assert_eq!(applied.qualified, source_table.qualified);
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut admin)
                .await?;
        let history: u64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.schema_history WHERE feed=? AND ts=1",
        )
        .bind(&feed)
        .fetch_one(&mut admin)
        .await?;
        let pending: u64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.pending_ddl WHERE feed=?",
        )
        .bind(&feed)
        .fetch_one(&mut admin)
        .await?;
        assert_eq!((checkpoint, history, pending), (1, 1, 0));
        assert_eq!(crate::synced_status::last(&mut admin, &feed).await?, 1);
        assert_eq!(control.stats.last_synced_ts.load(Ordering::SeqCst), 1);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), data_pool.reserve())
                .await
                .is_err()
        );
        spare.release().await?;
        let expected = expected_dml(&fixture, root);
        let completed = counter.clone();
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
        let count = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            transact(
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
            ),
        )
        .await??;
        let commands = crate::sql_transport::native_writer_observer::finish();
        assert_eq!(count, 2);
        assert_eq!(batch.attempts, 1);
        assert_eq!(commands.len(), 1);
        assert_eq!(commands[0]["sql"], expected["sql"]);
        assert_eq!(commands[0]["arguments"], expected["arguments"]);
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        let rows = sqlx::query("SELECT id,name FROM test.t ORDER BY id")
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
        assert_eq!(rows, [(1, "test".to_owned()), (2, "test2".to_owned())]);
        let explicit = calls("operation_DDLEvent.PostFlush");
        let expected_completed = if root == "TestMysqlSinkBasicFunctionality" {
            assert_eq!(explicit.len(), 1);
            assert_eq!(
                explicit[0]["data"]["arguments"]["items"][0]["value"]["event"]["finished_ts"],
                4
            );
            Completion::counter(&counter).post_flush();
            3
        } else {
            assert!(explicit.is_empty());
            2
        };
        assert_eq!(counter.load(Ordering::SeqCst), expected_completed);
        // Fail the actual DDL submission after its durable intent, retaining
        // the original job and query. This is an owned protocol fault, not
        // either original plain-Go-error root.
        let failed_feed = format!("{feed}-failure");
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,?)")
            .bind(&failed_feed)
            .bind(&before.fingerprint)
            .execute(&mut *down)
            .await?;
        let failed = crate::ddl::Ddl::from_source_job(job.clone(), 1, &before)?;
        assert_eq!(failed.query, submitted_query);
        std::fs::write(
            &fault,
            serde_json::to_vec(
                &json!({"mode":"ddl_ts_errors","errors":[{"match":submitted_query,"code":1064,"message":"owned actual DDL failure after intent"}]}),
            )?,
        )?;
        let failed_count = Arc::new(AtomicUsize::new(0));
        let mut failed_completion = Completion::counter(&failed_count);
        let error = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            failed_completion.after(Box::pin(failed.apply(
                &mut down,
                &failed_feed,
                0,
                &before,
                &mut control,
                &mut pd,
                None,
            ))),
        )
        .await?
        .err()
        .expect("actual DDL fault unexpectedly succeeded");
        assert!(error.is::<crate::ddl::Fatal>(), "{error:#}");
        assert!(
            error
                .to_string()
                .contains("owned actual DDL failure after intent"),
            "{error:#}"
        );
        let consumed: Value = serde_json::from_slice(&std::fs::read(&fault)?)?;
        assert_eq!(consumed["errors"], json!([]));
        std::fs::remove_file(&fault)?;
        let saved: String =
            sqlx::query_scalar("SELECT job_json FROM tidb_cdc.pending_ddl WHERE feed=? AND ts=1")
                .bind(&failed_feed)
                .fetch_one(&mut admin)
                .await?;
        assert_eq!(serde_json::from_str::<Value>(&saved)?, job);
        let failed_checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&failed_feed)
                .fetch_one(&mut admin)
                .await?;
        assert_eq!(failed_checkpoint, 0);
        assert_eq!(failed_count.load(Ordering::SeqCst), 0);
        assert_eq!(control.stats.last_synced_ts.load(Ordering::SeqCst), 2);
        assert_eq!(
            crate::synced_status::last(&mut admin, &failed_feed).await?,
            0
        );
        control.sql_transport.close(&mut down).await?;
        down.release().await?;
        data_pool.close().await?;
        control.sql_control.take().unwrap().close().await?;
        observations.push(json!({"root":root,"original_job_type":3,"source_job_preserved":true,"submitted_query":submitted_query,
            "DDL_checkpoint":checkpoint,"DDL_schema_history_rows":history,"DDL_pending_rows":pending,"DDL_synced":1,
            "all_data_slots_held_during_actual_DDL_apply":true,"control_pool_distinct":true,
            "DML":commands,"rows":rows,"completed_events":expected_completed,"DML_original_one_second_deadline_enforced":true,
            "DDL_notification_source":"actual Ddl::apply successful Future return","DML_production_post_flush_callbacks":1,
            "supplemental_failure":{"code":1064,"intent_committed":true,"checkpoint":failed_checkpoint,"callback_executions":0,"synced":0,"Rust_error_class":"Fatal","code_is_owned_wire_fault_not_outer_SQLx_type":true},
            "original_raw_type_zero_events_not_retyped":true}));
    }
    admin.close().await?;
    println!(
        "MYSQL_SINK_NATIVE_DDL_ENTRY {}",
        json!({"completed":true,"observations":observations,
        "actual_production_DDL_apply_executed":true,"test_completion_adapter_contains_no_DDL_state_machine":true,
        "Go_callback_closures_invoked":false,"source_decoded_chunks_not_TiKV":true,
        "supplemental_protocol_failure_is_not_an_original_plain_Go_error_root":true,"new_original_root_credit":0})
    );
    Ok(())
}
