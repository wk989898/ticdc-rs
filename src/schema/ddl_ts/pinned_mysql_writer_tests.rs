//! Bind comprehensive Go writer recovery cases to actual SQLx recovery calls.
use super::*;
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path};

fn native_cases() -> Vec<Value> {
    let native: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap();
    let records = native["records"].as_array().unwrap();
    let mut previous = BTreeMap::new();
    let mut cases = Vec::new();
    for call in records.iter().filter(|call| {
        matches!(
            call["kind"].as_str(),
            Some("operation_Writer.GetTableRecoveryInfo" | "operation_Writer.RemoveDDLTsItem")
        )
    }) {
        let test = call["test"].as_str().unwrap();
        let sequence = call["sequence"].as_u64().unwrap();
        let start = previous.insert(test, sequence).unwrap_or(0);
        let mut commands = Vec::new();
        let mut errors = Vec::new();
        let mut rows = Vec::new();
        let mut metadata_count = None;
        for begin in records.iter().filter(|record| {
            record["test"] == test
                && record["kind"] == "sqlmock_driver_begin"
                && record["sequence"].as_u64().unwrap() > start
                && record["sequence"].as_u64().unwrap() < sequence
        }) {
            let data = &begin["data"];
            let operation = data["operation"].as_str().unwrap();
            let query = match operation {
                "BeginTx" => "BEGIN",
                "Commit" => "COMMIT",
                "Rollback" => "ROLLBACK",
                "QueryContext" | "ExecContext" => {
                    data["arguments"]["items"][1]["value"].as_str().unwrap()
                }
                _ => continue,
            };
            commands.push(query.to_owned());
            let end = records
                .iter()
                .find(|record| {
                    record["kind"] == "sqlmock_driver_end"
                        && record["data"]["id"] == data["id"]
                        && record["data"]["dsn"] == data["dsn"]
                        && record["data"]["operation"] == operation
                })
                .unwrap();
            let returns = end["data"]["returns"]["items"].as_array().unwrap();
            let error = returns.last().unwrap();
            if error["go_type"] != "<nil>" {
                assert!(matches!(operation, "QueryContext" | "ExecContext"));
                // Plain Go driver errors need a wire code on the real server.
                // Preserve native MySQL numbers; use an unrecognized number
                // for plain errors so they follow the metadata fallback.
                let code = error["native_json"]["Number"].as_u64().unwrap_or(9997);
                errors.push(json!({"match":query,"code":code,"native_error":error}));
            } else if operation == "QueryContext" {
                let sets = returns[0]["value"]["sets"].as_array().unwrap();
                assert_eq!(sets.len(), 1);
                let result = sets[0]["rows"].as_array().unwrap();
                if query.starts_with("SELECT table_id, ddl_ts") {
                    rows = result
                        .iter()
                        .map(|row| {
                            row["items"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|cell| cell["value"].clone())
                                .collect::<Vec<_>>()
                        })
                        .collect();
                } else if query == EXISTS {
                    metadata_count = Some(result[0]["items"][0]["value"].as_i64().unwrap());
                } else {
                    panic!("unexpected recovery query {query}");
                }
            }
        }
        let input = &call["data"]["arguments"]["items"];
        let ids = if call["kind"] == "operation_Writer.GetTableRecoveryInfo" {
            input[1]["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id["value"].clone())
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let output = &call["data"]["returns"]["items"];
        let expected_error = output.as_array().unwrap().last().unwrap()["go_type"] != "<nil>";
        let expected = if !expected_error && call["kind"] == "operation_Writer.GetTableRecoveryInfo"
        {
            (0..ids.len()).map(|i|json!({"ts":output[0]["items"][i]["value"],
                "skip_syncpoint":output[1]["items"][i]["value"],"skip_dml":output[2]["items"][i]["value"]})).collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        let identity = Identity {
            cluster: "default".into(),
            changefeed: input[0]["value"]["changefeed"].as_str().unwrap().into(),
        };
        cases.push(json!({"test":test,"root":call["root"],"sequence":sequence,"read":call["kind"]=="operation_Writer.GetTableRecoveryInfo",
            "changefeed":identity.changefeed,"ids":ids,"commands":commands,"errors":errors,
            "rows":rows,"metadata_count":metadata_count,"expected_error":expected_error,"expected":expected}));
    }
    assert_eq!(cases.len(), 23);
    cases
}
fn normal(sql: &str) -> String {
    sql.split_ascii_whitespace().collect::<Vec<_>>().join(" ")
}
fn wire_commands(path: &Path) -> Vec<String> {
    std::fs::read(path)
        .unwrap()
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice::<Value>(line).unwrap())
        .filter(|row| row["kind"] == "request" && row["command"] == 3)
        .map(|row| {
            let sql = row["sql"].as_str().unwrap();
            normal(if sql == "START TRANSACTION" {
                "BEGIN"
            } else {
                sql
            })
        })
        .collect()
}

#[test]
fn comprehensive_native_writer_recovery_and_cleanup_queries_keep_identity_and_duplicates() {
    let mut reads = 0;
    let mut deletes = 0;
    for case in native_cases() {
        let identity = Identity {
            cluster: "default".into(),
            changefeed: case["changefeed"].as_str().unwrap().into(),
        };
        let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
        let query = if case["read"] == true {
            reads += 1;
            identity.select(&ids)
        } else {
            deletes += 1;
            identity.delete()
        };
        assert!(
            case["commands"]
                .as_array()
                .unwrap()
                .iter()
                .any(|command| command == &query),
            "{}",
            case["test"]
        );
    }
    assert_eq!((reads, deletes), (16, 7));
}

#[tokio::test]
#[ignore = "requires owned DDL_TS_TEST_TARGET, ADMIN, CONTROL and WIRE relay"]
async fn comprehensive_native_writer_recovery_and_cleanup_replay_actual_sqlx_calls() {
    let target = std::env::var("DDL_TS_TEST_TARGET").unwrap();
    let admin_uri = std::env::var("DDL_TS_TEST_ADMIN").unwrap();
    let arm = std::path::PathBuf::from(std::env::var("DDL_TS_CONTROL").unwrap());
    let wire = std::path::PathBuf::from(std::env::var("DDL_TS_WIRE").unwrap());
    let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
    let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
    let mut observed = Vec::new();
    for case in native_cases() {
        let _ = std::fs::remove_file(&arm);
        admin
            .execute("DROP DATABASE IF EXISTS tidb_cdc")
            .await
            .unwrap();
        if case["metadata_count"] != 0 {
            create(&mut admin).await.unwrap();
            for row in case["rows"].as_array().unwrap() {
                let ts = if let Some(ts) = row[1].as_str() {
                    ts.to_owned()
                } else {
                    row[1].to_string()
                };
                let query = format!(
                    "INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default',{}, {}, {}, {}, {})",
                    crate::codec::sql_string(case["changefeed"].as_str().unwrap(), 0),
                    crate::codec::sql_string(&ts, 0),
                    row[0],
                    u8::from(row[2].as_bool().unwrap()),
                    u8::from(row[3].as_bool().unwrap())
                );
                admin.execute(query.as_str()).await.unwrap();
            }
        }
        let mut down = pool.take().await.unwrap();
        let start = wire_commands(&wire).len();
        std::fs::write(
            &arm,
            json!({"mode":"ddl_ts_errors","errors":case["errors"]}).to_string(),
        )
        .unwrap();
        let identity = Identity {
            cluster: "default".into(),
            changefeed: case["changefeed"].as_str().unwrap().into(),
        };
        let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
        let result = if case["read"] == true {
            recovery(&mut down, &identity, &ids)
                .await
                .map(|rows| serde_json::to_value(rows).unwrap())
        } else {
            remove(&mut down, &identity).await.map(|_| Value::Null)
        };
        assert_eq!(
            result.is_err(),
            case["expected_error"].as_bool().unwrap(),
            "{}: {result:?}",
            case["test"]
        );
        if case["read"] == true && !case["expected_error"].as_bool().unwrap() {
            assert_eq!(
                result.as_ref().unwrap(),
                &case["expected"],
                "{}",
                case["test"]
            );
        }
        let remaining: Value = serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert_eq!(remaining["errors"], json!([]), "{}", case["test"]);
        down.release().await.unwrap();
        let actual = wire_commands(&wire)
            .into_iter()
            .skip(start)
            .collect::<Vec<_>>();
        let expected = case["commands"]
            .as_array()
            .unwrap()
            .iter()
            .map(|sql| normal(sql.as_str().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "{}", case["test"]);
        observed.push(json!({"test":case["test"],"commands":actual,"returned_error":result.is_err(),"result":result.ok()}));
    }
    pool.close().await.unwrap();
    admin.close().await.unwrap();
    println!("MYSQL_WRITER_NATIVE_DDL_TS {}", json!(observed));
}
