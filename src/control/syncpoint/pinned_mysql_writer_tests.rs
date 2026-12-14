//! Original three-point writer sequence through production syncpoint delivery.
use super::*;
use serde_json::{json, Value};
use sqlx::Row as _;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn current_ts_reply(native: &Value, call: &Value, after: u64) -> Value {
    let records = native["records"].as_array().unwrap();
    let begin = records
        .iter()
        .find(|row| {
            row["kind"] == "sqlmock_driver_begin"
                && row["test"] == call["test"]
                && row["sequence"].as_u64().unwrap() > after
                && row["sequence"].as_u64().unwrap() < call["sequence"].as_u64().unwrap()
                && row["data"]["operation"] == "QueryContext"
                && row["data"]["arguments"]["items"][1]["value"] == "select @@tidb_current_ts"
        })
        .unwrap();
    let end = records
        .iter()
        .find(|row| {
            row["kind"] == "sqlmock_driver_end"
                && row["data"]["id"] == begin["data"]["id"]
                && row["data"]["dsn"] == begin["data"]["dsn"]
                && row["data"]["operation"] == "QueryContext"
        })
        .unwrap();
    let result = &end["data"]["returns"]["items"];
    assert_eq!(result[1]["go_type"], "<nil>");
    let sets = result[0]["value"]["sets"].as_array().unwrap();
    assert_eq!(sets.len(), 1);
    json!({"match":"select @@tidb_current_ts","columns":sets[0]["columns"],
        "rows":sets[0]["rows"].as_array().unwrap().iter().map(|row|row["items"].as_array().unwrap().iter().map(|cell|cell["value"].clone()).collect::<Vec<_>>()).collect::<Vec<_>>()})
}
#[test]
fn original_syncpoint_event_sequence_preserves_native_receiver_state_and_tso_inputs() {
    let native = fixture();
    let mut previous = 0;
    let mut points = Vec::new();
    for call in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "operation_Writer.FlushSyncPointEvent")
    {
        let before = &call["data"]["arguments"]["items"][0]["value"];
        let ts = call["data"]["arguments"]["items"][1]["value"]["commit_ts"]
            .as_u64()
            .unwrap();
        let reply = current_ts_reply(&native, call, previous);
        previous = call["sequence"].as_u64().unwrap();
        assert_eq!(before["syncpoint_table_init"], !points.is_empty());
        assert_eq!(before["ddl_ts_table_init"], !points.is_empty());
        assert_eq!(call["data"]["after"]["value"]["syncpoint_table_init"], true);
        assert_eq!(call["data"]["after"]["value"]["ddl_ts_table_init"], true);
        points.push((ts, reply["rows"][0][0].as_u64().unwrap()));
    }
    assert_eq!(points, [(1, 0), (2, 2), (3, 3)]);
}

#[tokio::test]
#[ignore = "requires owned MYSQL_WRITER_SYNC_TARGET, ADMIN, CONTROL and WIRE relay"]
async fn original_three_syncpoint_events_publish_real_mappings_and_completion_markers() -> Result<()>
{
    let target = std::env::var("MYSQL_WRITER_SYNC_TARGET")?;
    let admin_uri = std::env::var("MYSQL_WRITER_SYNC_ADMIN")?;
    let arm = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_SYNC_CONTROL")?);
    let wire = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_SYNC_WIRE")?);
    let mut admin = crate::sql_sink::connect(&admin_uri).await?;
    admin.execute("DROP DATABASE IF EXISTS tidb_cdc").await?;
    let pool = crate::sql_control::open(&target).await?;
    let native = fixture();
    let mut state = State::default();
    let mut previous = 0;
    let mut observations = Vec::new();
    for call in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "operation_Writer.FlushSyncPointEvent")
    {
        let args = &call["data"]["arguments"]["items"];
        let before = &args[0]["value"];
        let cfg = &before["config"]["exported"];
        let spec = Spec {
            interval_ns: 30_000_000_000,
            retention_ns: cfg["SyncPointRetention"].as_u64().unwrap(),
        };
        if observations.is_empty() {
            state.configure(Some(spec));
            let started = call["data"]["started_at"]["unix_nano"]
                .as_str()
                .unwrap()
                .parse::<i128>()?;
            let last = before["last_clean_syncpoint_time"]["unix_nano"]
                .as_str()
                .unwrap()
                .parse::<i128>()?;
            state.last_clean =
                Some(Instant::now() - Duration::from_nanos(u64::try_from(started - last)?));
        }
        assert_eq!(
            state.ready,
            before["syncpoint_table_init"].as_bool().unwrap()
        );
        assert_eq!(
            pool.ddl_ts_ready.load(std::sync::atomic::Ordering::Acquire),
            before["ddl_ts_table_init"].as_bool().unwrap()
        );
        let ts = args[1]["value"]["commit_ts"].as_u64().unwrap();
        let reply = current_ts_reply(&native, call, previous);
        previous = call["sequence"].as_u64().unwrap();
        let start = std::fs::read(&wire)?
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .count();
        std::fs::write(
            &arm,
            json!({"mode":"mysql_writer_reference","responses":[reply.clone()]}).to_string(),
        )?;
        let clean = state.clean_due(spec);
        let old_clean = state.last_clean;
        let cleaned = Delivery {
            pool: pool.clone(),
            authority: None,
            identity: crate::ddl_ts::Identity {
                cluster: "default".into(),
                changefeed: before["changefeed"].as_str().unwrap().into(),
            },
            feed: "native-mysql-writer-syncpoint".into(),
            ts,
            spec,
            ready: state.ready,
            clean,
            publish_marker: cfg["EnableDDLTs"].as_bool().unwrap(),
            pending: false,
            event_feed: None,
        }
        .run()
        .await?;
        state.written(ts, cleaned, spec);
        assert!(!cleaned);
        assert_eq!(state.last_clean, old_clean);
        assert_eq!(
            state.ready,
            call["data"]["after"]["value"]["syncpoint_table_init"]
                .as_bool()
                .unwrap()
        );
        assert_eq!(
            pool.ddl_ts_ready.load(std::sync::atomic::Ordering::Acquire),
            call["data"]["after"]["value"]["ddl_ts_table_init"]
                .as_bool()
                .unwrap()
        );
        let remaining: Value = serde_json::from_slice(&std::fs::read(&arm)?)?;
        assert_eq!(remaining["responses"], json!([]));
        std::fs::remove_file(&arm)?;
        let marker:(String,bool,bool)=sqlx::query_as("SELECT ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' AND table_id=-1").fetch_one(&mut admin).await?;
        assert_eq!(marker, (ts.to_string(), true, true));
        let external: String = sqlx::query_scalar("SELECT CAST(@@GLOBAL.tidb_external_ts AS CHAR)")
            .fetch_one(&mut admin)
            .await?;
        assert_eq!(external, reply["rows"][0][0].as_u64().unwrap().to_string());
        let commands = std::fs::read(&wire)?
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .skip(start)
            .map(|line| serde_json::from_slice::<Value>(line).unwrap())
            .filter(|row| row["kind"] == "request" && row["command"] == 3)
            .map(|row| row["sql"].clone())
            .collect::<Vec<_>>();
        observations.push(json!({"sequence":call["sequence"],"commit_ts":ts,"secondary_ts":reply["rows"][0][0],"commands":commands,"marker":marker,"external_ts":external,"initialized":state.ready,"ddl_ts_ready":true,"last_clean_unchanged":true}));
    }
    let mut mappings = Vec::new();
    for row in sqlx::query("SELECT primary_ts,secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' ORDER BY CAST(primary_ts AS UNSIGNED)").fetch_all(&mut admin).await? {mappings.push((row.try_get::<String,_>(0)?,row.try_get::<String,_>(1)?));}
    assert_eq!(
        mappings,
        [
            ("1".into(), "0".into()),
            ("2".into(), "2".into()),
            ("3".into(), "3".into())
        ]
    );
    assert_eq!(observations.len(), 3);
    pool.close().await?;
    admin.close().await?;
    println!(
        "MYSQL_WRITER_NATIVE_SYNC {}",
        json!({"observations":observations,"mappings":mappings,"scope":"production syncpoint delivery and completion;native mocked TSO replies;real marker and global variable effects"})
    );
    Ok(())
}
