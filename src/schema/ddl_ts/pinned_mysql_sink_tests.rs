//! Original outer sink recovery calls replayed against disposable real SQL.
use super::*;
use serde_json::{json, Value};
use std::path::Path;

fn items(value: &Value) -> &[Value] {
    value["items"].as_array().unwrap()
}

fn native_cases() -> Vec<Value> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/mysql-sink-original-native.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["source_commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    let records = fixture["records"].as_array().unwrap();
    let roots = [
        "TestGetTableRecoveryInfo_StartTsGreaterThanDDLTs",
        "TestGetTableRecoveryInfo_RemoveDDLTs",
    ];
    roots
        .iter()
        .map(|root| {
            let calls = records
                .iter()
                .filter(|record| {
                    record["root"] == *root
                        && record["kind"] == "operation_Sink.GetTableRecoveryInfo"
                })
                .collect::<Vec<_>>();
            assert_eq!(calls.len(), 1);
            let arguments = items(&calls[0]["data"]["arguments"]);
            assert_eq!(arguments.len(), 4);
            assert_eq!(
                arguments[0]["value"]["config"]["exported"]["EnableDDLTs"],
                true
            );
            let ids = items(&arguments[1])
                .iter()
                .map(|id| id["value"].clone())
                .collect::<Vec<_>>();
            let starts = items(&arguments[2])
                .iter()
                .map(|ts| ts["value"].clone())
                .collect::<Vec<_>>();
            let returns = items(&calls[0]["data"]["returns"]);
            assert_eq!(returns.len(), 4);
            assert_eq!(returns[3]["go_type"], "<nil>");
            let expected = (0..ids.len())
                .map(|index| {
                    json!({"ts":items(&returns[0])[index]["value"],
                    "skip_syncpoint":items(&returns[1])[index]["value"],
                    "skip_dml":items(&returns[2])[index]["value"]})
                })
                .collect::<Vec<_>>();
            let mut commands = Vec::new();
            let mut rows = Vec::new();
            for begin in records.iter().filter(|record| {
                record["root"] == *root && record["kind"] == "sqlmock_driver_begin"
            }) {
                let data = &begin["data"];
                let operation = data["operation"].as_str().unwrap();
                match operation {
                    "BeginTx" => commands.push("BEGIN".to_owned()),
                    "Commit" => commands.push("COMMIT".to_owned()),
                    "QueryContext" | "ExecContext" => {
                        commands.push(
                            items(&data["arguments"])[1]["value"]
                                .as_str()
                                .unwrap()
                                .to_owned(),
                        );
                        let end = records
                            .iter()
                            .find(|record| {
                                record["kind"] == "sqlmock_driver_end"
                                    && record["data"]["id"] == data["id"]
                                    && record["data"]["dsn"] == data["dsn"]
                                    && record["data"]["operation"] == operation
                            })
                            .unwrap();
                        let output = items(&end["data"]["returns"]);
                        assert_eq!(output.last().unwrap()["go_type"], "<nil>");
                        if operation == "QueryContext" {
                            let sets = output[0]["value"]["sets"].as_array().unwrap();
                            assert_eq!(sets.len(), 1);
                            rows = sets[0]["rows"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|row| {
                                    items(row)
                                        .iter()
                                        .map(|cell| cell["value"].clone())
                                        .collect::<Vec<_>>()
                                })
                                .collect();
                        }
                    }
                    _ => (),
                }
            }
            json!({"root":root,"ids":ids,"starts":starts,"remove":arguments[3]["value"],
                "expected":expected,"native_rows":rows,"commands":commands})
        })
        .collect()
}

fn wire_commands(path: &Path) -> Vec<String> {
    std::fs::read(path)
        .unwrap()
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice::<Value>(line).unwrap())
        .filter(|row| row["kind"] == "request" && row["command"] == 3)
        .map(|row| {
            let sql = row["sql"].as_str().unwrap();
            if sql == "START TRANSACTION" {
                "BEGIN".to_owned()
            } else {
                sql.to_owned()
            }
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires owned MYSQL_SINK_RECOVERY_TARGET, ADMIN and WIRE relay"]
async fn original_sink_recovery_resets_newer_start_flags_and_removes_only_its_identity() {
    let target = std::env::var("MYSQL_SINK_RECOVERY_TARGET").unwrap();
    let admin_uri = std::env::var("MYSQL_SINK_RECOVERY_ADMIN").unwrap();
    let wire = std::path::PathBuf::from(std::env::var("MYSQL_SINK_RECOVERY_WIRE").unwrap());
    let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
    let identity = Identity {
        cluster: "default".into(),
        changefeed: "test/test".into(),
    };
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let processlist = if version.contains("TiDB") {
        "cluster_processlist"
    } else {
        "processlist"
    };
    let mut observed = Vec::new();
    for case in native_cases() {
        admin
            .execute("DROP DATABASE IF EXISTS tidb_cdc")
            .await
            .unwrap();
        create(&mut admin).await.unwrap();
        let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
        let starts: Vec<i64> = serde_json::from_value(case["starts"].clone()).unwrap();
        let remove = case["remove"].as_bool().unwrap();
        let rows = case["native_rows"].as_array().unwrap();
        if remove {
            assert!(rows.is_empty());
            // Go supplied only a mocked affected-row count for cleanup. These
            // real witness rows come from the original arguments, not a Go DB capture.
            for (id, ts) in ids.iter().zip(&starts) {
                admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{ts}',{id},0,0)").as_str()).await.unwrap();
            }
        } else {
            for row in rows {
                admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{}',{}, {}, {})",
                    row[1],row[0],u8::from(row[2].as_bool().unwrap()),u8::from(row[3].as_bool().unwrap())).as_str()).await.unwrap();
            }
        }
        // Supplemental isolation witness; not an extra observed Go input.
        admin
            .execute("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','other/feed','987',1,0,0)")
            .await
            .unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 1, 1).unwrap();
        let mut down = pool.take().await.unwrap();
        let connection_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *down)
            .await
            .unwrap();
        let start = wire_commands(&wire).len();
        let recovery = table_recovery(&mut down, Some(&identity), &ids, &starts, remove)
            .await
            .unwrap();
        assert_eq!(recovery.len(), ids.len());
        assert_eq!(
            serde_json::to_value(&recovery).unwrap(),
            case["expected"],
            "{}",
            case["root"]
        );
        down.release().await.unwrap();
        let commands = wire_commands(&wire)
            .into_iter()
            .skip(start)
            .collect::<Vec<_>>();
        assert_eq!(
            serde_json::to_value(&commands).unwrap(),
            case["commands"],
            "{}",
            case["root"]
        );
        let own_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test'")
            .fetch_one(&mut admin).await.unwrap();
        assert_eq!(own_rows, if remove { 0 } else { rows.len() as i64 });
        let other_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='other/feed' AND ddl_ts='987'")
            .fetch_one(&mut admin).await.unwrap();
        assert_eq!(other_rows, 1);
        pool.close().await.unwrap();
        let mut gone = false;
        for _ in 0..100 {
            let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={connection_id}"
            ))
            .fetch_one(&mut admin)
            .await
            .unwrap();
            if count == 0 {
                gone = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(gone, "sink recovery connection survived pool close");
        observed.push(json!({"root":case["root"],"ids":ids,"starts":starts,"remove":remove,
            "result":recovery,"commands":commands,"own_rows_after":own_rows,"other_identity_rows":other_rows,
            "connection_closed":gone,"cleanup_seed_from_native_arguments_not_Go_database_capture":remove}));
    }
    admin.close().await.unwrap();
    println!("MYSQL_SINK_NATIVE_RECOVERY {}", json!(observed));
}
