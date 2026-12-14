//! Query external index jobs even when this feed has no registered DDL.
use super::*;
use serde_json::{json, Value};
use std::{path::Path, time::Instant};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn arm(path: &Path, replies: &[Value]) -> Result<()> {
    std::fs::write(
        path,
        json!({"mode":"mysql_writer_reference","responses":replies}).to_string(),
    )?;
    Ok(())
}
fn consumed(path: &Path) -> Result<()> {
    let value: Value = serde_json::from_slice(&std::fs::read(path)?)?;
    assert_eq!(value["responses"], json!([]));
    std::fs::remove_file(path)?;
    Ok(())
}
fn wire(path: &Path) -> Result<Vec<Value>> {
    std::fs::read(path)?
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| Ok(serde_json::from_slice(line)?))
        .collect()
}

#[tokio::test]
#[ignore = "requires owned MYSQL_WRITER_DEPENDENCY_TARGET, CONTROL and WIRE"]
async fn create_like_queries_external_add_index_without_local_jobs_and_waits_for_completion(
) -> Result<()> {
    let uri = std::env::var("MYSQL_WRITER_DEPENDENCY_TARGET")?;
    let control_file = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DEPENDENCY_CONTROL")?);
    let trace = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DEPENDENCY_WIRE")?);
    let mut down = crate::sql_sink::connect(&uri).await?;
    crate::worker::metadata(&mut down).await?;
    let native = fixture();
    let records = native["records"].as_array().unwrap();
    let root = "TestWaitAsyncDDLDone_CreateTableLikeShouldQueryDownstreamAddIndexJob";
    let call = records
        .iter()
        .find(|row| row["root"] == root && row["kind"] == "operation_Writer.waitAsyncDDLDone")
        .unwrap();
    let event = &call["data"]["arguments"]["items"][1]["value"]["event"];
    let blocked = event["blocked_table_names"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| {
            (
                name["SchemaName"].as_str().unwrap().to_owned(),
                name["TableName"].as_str().unwrap().to_owned(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(blocked, vec![("test".to_owned(), "a".to_owned())]);
    let original = records
        .iter()
        .find(|row| {
            row["root"] == root
                && row["kind"] == "sqlmock_driver_end"
                && row["data"]["operation"] == "QueryContext"
        })
        .unwrap();
    let original_set = &original["data"]["returns"]["items"][0]["value"]["sets"][0];
    assert_eq!(original_set["rows"], json!([]));
    let version = down.server_version_text().to_owned();
    assert!(version.contains("TiDB"));
    let mut sql = adoption::active_query(&version).to_owned();
    for value in [&blocked[0].0, &blocked[0].1] {
        sql = sql.replacen(
            "?",
            &format!(
                "CONVERT({} USING utf8mb4)",
                crate::codec::hex_literal(value.as_bytes())
            ),
            1,
        );
    }
    let empty = json!({"match":sql,"columns":original_set["columns"],"rows":original_set["rows"]});
    let mut running = empty.clone();
    running["rows"] = json!([[
        "123",
        "add index",
        "write reorganization",
        "running",
        "alter table a add index idx(id)"
    ]]);
    let mut queueing = running.clone();
    queueing["rows"][0][3] = "queueing".into();
    let feed = format!("native-dependency-{}", uuid::Uuid::new_v4().simple());
    let (stop, control) = Control::new(String::new());
    assert!(load(&mut down, &feed).await?.is_empty());
    let mut observations = Vec::new();
    for (label, replies, wait) in [
        ("original_empty", vec![empty.clone()], false),
        (
            "running_then_finished",
            vec![running.clone(), empty.clone()],
            true,
        ),
        (
            "queueing_then_finished",
            vec![queueing, empty.clone()],
            true,
        ),
    ] {
        let first = wire(&trace)?.len();
        arm(&control_file, &replies)?;
        let started = Instant::now();
        tokio::time::timeout(
            Duration::from_secs(5),
            refresh(&mut down, &feed, 1, Some(&blocked), &[], &control),
        )
        .await??;
        let elapsed = started.elapsed();
        consumed(&control_file)?;
        if wait {
            assert!(elapsed >= Duration::from_millis(450));
        }
        let actual = wire(&trace)?
            .into_iter()
            .skip(first)
            .filter(|row| row["kind"] == "native_variable_response")
            .collect::<Vec<_>>();
        assert_eq!(actual.len(), replies.len());
        assert_eq!(
            actual
                .iter()
                .map(|row| row["reply"].clone())
                .collect::<Vec<_>>(),
            replies
        );
        assert!(load(&mut down, &feed).await?.is_empty());
        observations.push(json!({"case":label,"root":call["root"],"site":call["site"],"sequence":call["sequence"],"blocked":blocked,"local_jobs":0,"queries":actual.len(),"responses":replies,"elapsed_ms":elapsed.as_millis()}));
    }
    // DML has no DDL dependencies and must not wait for an unrelated job.
    arm(&control_file, &[running.clone()])?;
    refresh(&mut down, &feed, 1, None, &[], &control).await?;
    let unconsumed: Value = serde_json::from_slice(&std::fs::read(&control_file)?)?;
    assert_eq!(unconsumed["responses"], json!([running.clone()]));
    std::fs::remove_file(&control_file)?;
    observations.push(json!({"case":"no_dependencies","queries":0,"local_jobs":0}));
    // A metadata-query failure cannot release a blocked table for DDL.
    let error = json!({"match":sql,"error":{"code":9997,"message":"owned external job metadata unavailable"}});
    arm(&control_file, &[error])?;
    let result = refresh(&mut down, &feed, 1, Some(&blocked), &[], &control).await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("external job metadata unavailable"));
    consumed(&control_file)?;
    observations.push(json!({"case":"query_error","returned_error":true}));
    // Cancellation while a job is active exits before another poll.
    stop.send(true)?;
    arm(&control_file, &[running])?;
    let result = refresh(&mut down, &feed, 1, Some(&blocked), &[], &control).await;
    assert!(result
        .unwrap_err()
        .downcast_ref::<crate::worker::Stopped>()
        .is_some());
    consumed(&control_file)?;
    observations.push(json!({"case":"cancelled","returned_stopped":true}));
    assert!(load(&mut down, &feed).await?.is_empty());
    println!(
        "MYSQL_WRITER_NATIVE_DEPENDENCY {}",
        json!({"completed":true,"observations":observations,"original_columns":original_set["columns"],"original_rows":original_set["rows"],"query":sql,"native_root":root,"controlled_replies_on_real_sqlx_not_real_background_job":true})
    );
    Ok(())
}
