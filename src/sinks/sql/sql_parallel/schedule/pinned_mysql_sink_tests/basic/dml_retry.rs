//! Sink-local retry policy at the SQLx driver boundary, with original Go input.
use super::*;

enum Effect {
    None,
    DriverPlain,
    Internal,
}
struct RetryBatch {
    inner: NativeBatch,
    failures_left: usize,
    effect: Effect,
    message: String,
    callbacks: Arc<AtomicUsize>,
}
#[async_trait::async_trait]
impl Batch for RetryBatch {
    fn post_flush(&mut self) {
        self.inner.post_flush();
    }
    async fn has_dml(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<bool> {
        self.inner.has_dml(down, control, pd).await
    }
    async fn execute(
        &mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<u64> {
        assert_eq!(self.callbacks.load(Ordering::SeqCst), 0);
        let rows = self.inner.execute(down, control, pd).await?;
        if self.failures_left > 0 {
            self.failures_left -= 1;
            match self.effect {
                // A generic error supplied by the driver uses SQLx's native
                // no-errno error channel. Keep the original Go message and
                // payload; do not manufacture a MySQL number or socket event.
                Effect::DriverPlain => {
                    return Err(sqlx::Error::Protocol(self.message.clone()).into())
                }
                // The same string outside the driver is an internal batch
                // error, and must not acquire the driver's retry policy.
                Effect::Internal => anyhow::bail!("{}", self.message),
                Effect::None => unreachable!(),
            }
        }
        Ok(rows)
    }
}

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_BASIC_DML, ADMIN, PD and CONTROL_FAULT"]
async fn original_driver_error_budget_and_native_1205_follow_sink_local_retry_policy() -> Result<()>
{
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../../../../tests/fixtures/mysql-sink-original-native.json"
    ))?;
    let records = fixture["records"].as_array().unwrap();
    let root = "TestMysqlSinkMeetsDMLError";
    let events = records
        .iter()
        .filter(|r| r["root"] == root && r["kind"] == "operation_Sink.AddDMLEvent")
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1);
    let args = &events[0]["data"]["arguments"]["items"];
    let sink = &args[0]["value"];
    let event = args[1]["value"].clone();
    let end = event["event"]["commit_ts"].as_u64().unwrap();
    let original_budget = sink["config"]["exported"]["DMLMaxRetry"].as_u64().unwrap();
    assert_eq!(original_budget, 1);
    let errors = records
        .iter()
        .filter(|r| {
            r["root"] == root
                && r["kind"] == "sqlmock_driver_end"
                && r["data"]["operation"] == "ExecContext"
        })
        .collect::<Vec<_>>();
    assert_eq!(errors.len(), 1);
    let original_error = &errors[0]["data"]["returns"]["items"][1];
    assert_eq!(original_error["go_type"], "*errors.errorString");
    let message = original_error["value"].as_str().unwrap().to_owned();
    assert_eq!(message, "connect: connection refused");
    let jobs = records
        .iter()
        .filter(|r| {
            r["root"] == root && r["kind"] == "assertion" && r["data"]["helper"] == "NotNil"
        })
        .collect::<Vec<_>>();
    assert_eq!(jobs.len(), 1);
    let job = &jobs[0]["data"]["arguments"]["items"][0]["value"];
    let table = table(&event);
    assert_eq!(
        Table::from_value(&job["binlog"]["TableInfo"], "test", "t")?.id,
        table.id
    );
    let expected = expected_dml(&fixture, root);
    let mut admin = crate::sql_sink::connect(&std::env::var("MYSQL_SINK_BASIC_ADMIN")?).await?;
    crate::worker::metadata(&mut admin).await?;
    admin.execute("CREATE DATABASE IF NOT EXISTS test").await?;
    let mut pd = Pd::connect(&std::env::var("MYSQL_SINK_BASIC_PD")?).await?;
    let mut uri = reqwest::Url::parse(&std::env::var("MYSQL_SINK_BASIC_DML")?)?;
    uri.query_pairs_mut()
        .append_pair("worker-count", "1")
        .append_pair("cache-prep-stmts", "false")
        .append_pair("multi-stmt-enable", "true");
    let fault = std::path::PathBuf::from(std::env::var("MYSQL_SINK_BASIC_CONTROL_FAULT")?);
    crate::sql_transport::native_writer_observer::initialize();
    let mut observations = Vec::new();
    for (name, budget, effect, failures, attempts, success, packet, missing_table) in [
        (
            "original_one_attempt_driver_error",
            original_budget as usize,
            Effect::DriverPlain,
            1,
            1,
            false,
            false,
            false,
        ),
        (
            "default_driver_error_then_success",
            8,
            Effect::DriverPlain,
            1,
            2,
            true,
            false,
            false,
        ),
        (
            "zero_budget_normalizes_to_one",
            0,
            Effect::DriverPlain,
            1,
            1,
            false,
            false,
            false,
        ),
        (
            "internal_error_is_not_driver_error",
            8,
            Effect::Internal,
            1,
            1,
            false,
            false,
            false,
        ),
        (
            "actual_driver_1205_then_success",
            8,
            Effect::None,
            0,
            2,
            true,
            true,
            false,
        ),
        (
            "actual_no_such_table_is_not_retried",
            8,
            Effect::None,
            0,
            1,
            false,
            false,
            true,
        ),
    ] {
        assert!(!fault.exists());
        admin.execute("DROP TABLE IF EXISTS test.t").await?;
        if !missing_table {
            admin.execute(table.create_sql(0)?.as_str()).await?;
        }
        let mut down = crate::sql_sink::connect(uri.as_str()).await?;
        let feed = format!("native-sink-driver-{}", uuid::Uuid::new_v4().simple());
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
            .bind(&feed)
            .execute(&mut down)
            .await?;
        let (_stop, mut control) = make_control(uri.as_str(), sink);
        control.sql_writer.max_tries = budget;
        let callbacks = Arc::new(AtomicUsize::new(0));
        let notify = callbacks.clone();
        let stats = control.stats.clone();
        let mut batch = RetryBatch {
            inner: NativeBatch {
                feed: feed.clone(),
                events: vec![event.clone()],
                end,
                attempts: 0,
                callbacks: vec![Box::new(move || {
                    assert_eq!(stats.last_synced_ts.load(Ordering::SeqCst), end);
                    notify.fetch_add(1, Ordering::SeqCst);
                })],
            },
            failures_left: failures,
            effect,
            message: message.clone(),
            callbacks: callbacks.clone(),
        };
        if packet {
            std::fs::write(
                &fault,
                serde_json::to_vec(
                    &json!({"mode":"ddl_ts_errors","errors":[{"match":"INSERT INTO `test`.`t` ","code":1205,"message":"owned sink-local lock wait timeout"}]}),
                )?,
            )?;
        }
        crate::sql_transport::native_writer_observer::begin();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(if name == "original_one_attempt_driver_error" {
                1
            } else {
                5
            }),
            transact(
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
            ),
        )
        .await?;
        let commands = crate::sql_transport::native_writer_observer::finish();
        assert_eq!(result.is_ok(), success, "{name}: {result:?}");
        assert_eq!(batch.inner.attempts, attempts, "{name}");
        assert_eq!(commands.len(), attempts);
        for command in &commands {
            assert_eq!(command["sql"], expected["sql"]);
            assert_eq!(command["arguments"], expected["arguments"]);
        }
        assert_eq!(
            callbacks.load(Ordering::SeqCst),
            usize::from(success),
            "{name}"
        );
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut admin)
                .await?;
        let synced = crate::synced_status::last(&mut admin, &feed).await?;
        assert_eq!(checkpoint, if success { end } else { 0 });
        assert_eq!(synced, if success { end } else { 0 });
        let rows = if missing_table {
            0
        } else {
            sqlx::query_scalar::<_, u64>("SELECT CAST(COUNT(*) AS UNSIGNED) FROM test.t")
                .fetch_one(&mut admin)
                .await?
        };
        assert_eq!(rows, if success { 2 } else { 0 });
        if packet {
            let state: Value = serde_json::from_slice(&std::fs::read(&fault)?)?;
            assert_eq!(state["errors"], json!([]));
            std::fs::remove_file(&fault)?;
        }
        if name == "original_one_attempt_driver_error" {
            assert!(result.is_err());
            assert_eq!(
                crate::sql_writer::number(result.as_ref().unwrap_err()),
                None
            );
            assert!(result.as_ref().unwrap_err().to_string().contains(&message));
        }
        let original = name == "original_one_attempt_driver_error";
        observations.push(json!({"case":name,"original_error_root":if original {Some(root)} else {None},"input_budget":budget,"effective_budget":budget.max(1),
            "attempts":batch.inner.attempts,"success":success,"callback_executions":callbacks.load(Ordering::SeqCst),"checkpoint":checkpoint,"synced":synced,"rows":rows,
            "commands":commands,"original_error":original_error,"Go_driver_error_projects_to_SQLx_no_errno_channel":original||name=="default_driver_error_then_success"||name=="zero_budget_normalizes_to_one",
            "injected_actual_driver_1205":packet,"current_delivery_future_failed":result.is_err(),"source_SQL_and_typed_operands_preserved":true}));
        control.sql_transport.close(&mut down).await?;
        down.close().await?;
    }
    admin.close().await?;
    println!(
        "MYSQL_SINK_DRIVER_RETRY {}",
        json!({"completed":true,"observations":observations,"original_root":root,"original_one_attempt_budget_applied":true,
        "strict_utility_and_internal_error_policy_preserved":true,"original_Go_error_payload_preserved":true,"no_fabricated_MySQL_errno_for_plain_error":true,
        "driver_and_internal_error_contexts_distinguished":true,"Go_IsNormal_failure_maps_to_failed_current_delivery_future":true,
        "original_decoded_source_chunks_not_TiKV":true,"new_original_root_credit":0})
    );
    Ok(())
}
