//! Native raw DDL inputs with the production pre/post marker state machine.
use super::*;
use serde_json::{json, Value};
use sqlx::Row;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn wire(path: &std::path::Path) -> Result<Vec<Value>> {
    std::fs::read(path)?
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| Ok(serde_json::from_slice(line)?))
        .collect()
}
async fn markers(down: &mut MySqlConnection) -> Result<Vec<(i64, String, bool, bool)>> {
    Ok(sqlx::query("SELECT table_id,ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' ORDER BY table_id").fetch_all(down).await?.iter().map(|row|Ok((row.try_get(0)?,row.try_get(1)?,row.try_get(2)?,row.try_get(3)?))).collect::<Result<_>>()?)
}
#[tokio::test]
#[ignore = "requires owned MYSQL_WRITER_DDL_TARGET, PD and WIRE"]
async fn original_raw_flush_ddl_events_publish_unfinished_then_finished_markers_around_real_ddl(
) -> Result<()> {
    let target = std::env::var("MYSQL_WRITER_DDL_TARGET")?;
    let pd = std::env::var("MYSQL_WRITER_DDL_PD")?;
    let trace = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DDL_WIRE")?);
    let mut down = crate::sql_sink::connect(&target).await?;
    crate::worker::metadata(&mut down).await?;
    down.execute("CREATE DATABASE IF NOT EXISTS test").await?;
    down.execute("DROP TABLE IF EXISTS test.t").await?;
    down.execute("DROP TABLE IF EXISTS tidb_cdc.ddl_ts_v1")
        .await?;
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence =
        crate::presence::Presence::register(&pd, "default", "127.0.0.1:1", failed).await?;
    ensure!(
        presence.try_lead().await?,
        "native marker owner did not lead"
    );
    let root = presence.authority()?;
    let source = crate::source::Pd::connect(&pd).await?.cluster_id;
    let feed = format!("{source}:managed:native-writer:test");
    let parent = root
        .assign(&feed, b"native-writer".to_vec(), &root.capture_id)
        .await?;
    let (_stop, mut control) = Control::new(String::new());
    control.authority = Some(parent);
    control.downstream = target;
    let native = fixture();
    let mut observations = Vec::new();
    for call in native["records"].as_array().unwrap().iter().filter(|row| {
        row["root"] == "TestMysqlWriter_FlushDDLEvent"
            && row["kind"] == "operation_Writer.FlushDDLEvent"
    }) {
        let value = &call["data"]["arguments"]["items"][1]["value"];
        let input = &value["event"];
        assert!(value["table_info"].is_null());
        let ts = input["finished_ts"].as_u64().unwrap();
        let mut ids = input["blocked_tables"]["TableIDs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_i64().unwrap())
            .collect::<Vec<_>>();
        if let Some(added) = input["need_added_tables"].as_array() {
            ids.extend(added.iter().map(|table| table["TableID"].as_i64().unwrap()));
        }
        ids.sort();
        ids.dedup();
        let first = wire(&trace)?.len();
        let ready_before = control
            .control_pool()
            .await?
            .ddl_ts_ready
            .load(Ordering::Acquire);
        // Native sink tests use the explicit test/test namespace. The normal
        // owner path calls this same implementation after deriving Identity.
        let pending = pre_identified(
            &mut control,
            &feed,
            ts,
            Plan {
                ids: ids.clone(),
                dropped: Vec::new(),
            },
            false,
            Identity {
                cluster: "default".into(),
                changefeed: "test/test".into(),
            },
        )
        .await?;
        assert!(!pending.as_ref().unwrap().completed);
        let before = markers(&mut down).await?;
        for id in &ids {
            assert!(before.contains(&(*id, ts.to_string(), false, false)));
        }
        crate::redo::execute_mysql_writer_native_event(
            &mut down,
            value,
            &uuid::Uuid::new_v4().to_string(),
        )
        .await?;
        let after_ddl = markers(&mut down).await?;
        assert_eq!(after_ddl, before);
        post(&mut control, &feed, ts, pending).await?;
        let after = markers(&mut down).await?;
        for id in &ids {
            assert!(after.contains(&(*id, ts.to_string(), true, false)));
        }
        let columns = sqlx::query("SHOW COLUMNS FROM test.t")
            .fetch_all(&mut down)
            .await?
            .iter()
            .map(|row| row.try_get::<String, _>("Field"))
            .collect::<sqlx::Result<Vec<_>>>()?;
        assert_eq!(
            columns,
            if ts == 1 {
                vec!["id", "name"]
            } else {
                vec!["id", "name", "age"]
            }
        );
        let commands = wire(&trace)?
            .into_iter()
            .skip(first)
            .filter(|row| row["kind"] == "request" && row["command"] == 3)
            .map(|row| row["sql"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        observations.push(json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],"query":input["query"],"type":input["type"],"finished_ts":ts,"ids":ids,"before":before,"after_ddl":after_ddl,"after":after,"columns":columns,"ready_before":ready_before,"ready_after":control.control_pool().await?.ddl_ts_ready.load(Ordering::Acquire),"commands":commands,"source_metadata_missing":true}));
    }
    assert_eq!(observations.len(), 2);
    control.sql_control.take().unwrap().close().await?;
    presence.close().await;
    println!(
        "MYSQL_WRITER_NATIVE_FLUSH_DDL {}",
        json!({"completed":true,"observations":observations,"real_PD_authority_and_control_sessions":true,"original_explicit_identity_preserved":true,"raw_native_queries_not_generated_metadata":true})
    );
    Ok(())
}

/// Supply the explicit native writer identity while retaining the production
/// marker implementation. The sink event may have no table metadata.
pub(crate) async fn pre_original_mysql_writer_event(
    control: &mut Control,
    feed: &str,
    call: &Value,
) -> Result<Option<Pending>> {
    let args = &call["data"]["arguments"]["items"];
    let input = &args[1]["value"]["event"];
    let mut ids = input["blocked_tables"]["TableIDs"]
        .as_array().unwrap().iter().map(|id| id.as_i64().unwrap()).collect::<Vec<_>>();
    if let Some(added) = input["need_added_tables"].as_array() {
        ids.extend(added.iter().map(|table| table["TableID"].as_i64().unwrap()));
    }
    ids.sort(); ids.dedup();
    pre_identified(control,feed,input["finished_ts"].as_u64().unwrap(),
        Plan{ids,dropped:Vec::new()},false,
        Identity{cluster:"default".into(),changefeed:args[0]["value"]["changefeed"].as_str().unwrap().into()}).await
}
