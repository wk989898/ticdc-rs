use super::*;
use serde_json::{json, Value};
use std::path::PathBuf;

fn fixture() -> Vec<Value> {
    serde_json::from_str(include_str!("../../../tests/fixtures/ddl-ts-native.json")).unwrap()
}
fn identity() -> Identity {
    Identity {
        cluster: "default".into(),
        changefeed: "test/test".into(),
    }
}
fn wire_commands(wire: &std::path::Path, start: usize) -> Vec<String> {
    std::fs::read_to_string(wire)
        .unwrap()
        .lines()
        .skip(start)
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|e| e["kind"] == "request" && e["command"] == 3)
        .map(|e| match e["sql"].as_str().unwrap() {
            sql if sql.starts_with("CREATE TABLE IF NOT EXISTS ddl_ts_v1") => {
                "CREATE TABLE IF NOT EXISTS ddl_ts_v1".to_owned()
            }
            "START TRANSACTION" => "BEGIN".to_owned(),
            sql => sql.to_owned(),
        })
        .collect()
}
#[test]
fn native_query_identity_duplicates_and_boolean_options() {
    for case in fixture() {
        let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
        let query = if case["operation"] == "read" {
            identity().select(&ids)
        } else {
            identity().delete()
        };
        assert_eq!(query, case["query"], "{}", case["name"]);
    }
    for value in ["", "1", "t", "T", "TRUE", "true", "True"] {
        assert!(enabled(&format!("mysql://root@localhost?enable-ddl-ts={value}")).unwrap());
    }
    for value in ["0", "f", "F", "FALSE", "false", "False"] {
        let uri = format!("mysql://root@localhost?enable-ddl-ts={value}");
        assert!(!enabled(&uri).unwrap());
        assert!(!crate::sql_sink::driver_uri(&uri)
            .unwrap()
            .contains("enable-ddl-ts"));
        assert!(!enabled(&crate::sql_sink::connection_uri(&uri).unwrap()).unwrap());
    }
    assert!(enabled("mysql://root@localhost?enable-ddl-ts=yes").is_err());
    assert!(enabled("mysql://root@localhost?enable-ddl-ts=&enable-ddl-ts=false").unwrap());
}

#[tokio::test]
#[ignore = "requires disposable SQL and the owned deadline relay via DDL_TS_TEST_TARGET"]
async fn real_native_ddl_ts_recovery_and_cleanup() {
    let target = std::env::var("DDL_TS_TEST_TARGET").expect("DDL_TS_TEST_TARGET");
    let admin_uri = std::env::var("DDL_TS_TEST_ADMIN").expect("DDL_TS_TEST_ADMIN");
    let arm = PathBuf::from(std::env::var("DDL_TS_CONTROL").expect("DDL_TS_CONTROL"));
    let proof = PathBuf::from(std::env::var("DDL_TS_PROOF").expect("DDL_TS_PROOF"));
    let wire = PathBuf::from(std::env::var("DDL_TS_WIRE").expect("DDL_TS_WIRE"));
    let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
    let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
    let mut findings = Vec::new();
    for case in fixture() {
        let _ = std::fs::remove_file(&arm);
        admin
            .execute("DROP DATABASE IF EXISTS tidb_cdc")
            .await
            .unwrap();
        let fault = case["fault"].as_str().unwrap();
        if fault != "missing_database" {
            admin.execute("CREATE DATABASE tidb_cdc").await.unwrap();
            if !matches!(fault, "missing_table" | "metadata_absent") {
                create(&mut admin).await.unwrap();
            }
        }
        for row in case["rows"].as_array().unwrap() {
            admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{}',{}, {}, {})",
                row["ddl_ts"],row["table_id"],u8::from(row["finished"].as_bool().unwrap()),u8::from(row["is_syncpoint"].as_bool().unwrap())).as_str()).await.unwrap();
        }
        let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
        let mut connection = pool.take().await.unwrap();
        let mut errors = Vec::new();
        let query = case["query"].as_str().unwrap();
        if fault == "missing_database" {
            errors.push(json!({"match":query,"code":1049}));
        }
        if matches!(
            fault,
            "metadata_absent" | "metadata_present" | "retry" | "create_fail" | "retry_fail"
        ) {
            errors.push(json!({"match":query,"code":9999}));
        }
        if matches!(fault, "retry" | "create_fail" | "retry_fail") {
            errors.push(json!({"match":EXISTS,"code":9997}));
        }
        if fault == "create_fail" {
            errors.push(json!({"match":"CREATE DATABASE IF NOT EXISTS tidb_cdc","code":9996}));
        }
        if fault == "retry_fail" {
            errors.push(json!({"match":query,"code":9998}));
        }
        std::fs::write(
            &arm,
            json!({"mode":"ddl_ts_errors","errors":errors}).to_string(),
        )
        .unwrap();
        let start = std::fs::read_to_string(&wire).unwrap().lines().count();
        let result = if case["operation"] == "read" {
            recovery(&mut connection, &identity(), &ids)
                .await
                .map(|rows| serde_json::to_value(rows).unwrap())
        } else {
            remove(&mut connection, &identity())
                .await
                .map(|_| Value::Null)
        };
        assert_eq!(
            result.is_err(),
            case["error"].as_bool().unwrap(),
            "{}: {result:?}",
            case["name"]
        );
        if case["operation"] == "read" && !case["error"].as_bool().unwrap() {
            assert_eq!(result.unwrap(), case["recovery"], "{}", case["name"]);
        }
        let remaining: Value = serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert_eq!(remaining["errors"], json!([]), "{}", case["name"]);
        connection.release().await.unwrap();
        let commands = wire_commands(&wire, start);
        assert_eq!(
            serde_json::to_value(&commands).unwrap(),
            case["sequence"],
            "{}/{}",
            case["operation"],
            case["name"]
        );
        let finding = json!({"operation":case["operation"],"name":case["name"],"native_query":case["query"],"expected_error":case["error"],"sql_sequence":commands});
        println!("PASS: DDL-ts native {}/{}", case["operation"], case["name"]);
        findings.push(finding);
    }
    pool.close().await.unwrap();
    admin.execute("DROP DATABASE tidb_cdc").await.unwrap();
    std::fs::write(
        proof,
        json!({"completed":true,"findings":findings}).to_string(),
    )
    .unwrap();
}

#[tokio::test]
#[ignore = "requires disposable SQL and the owned deadline relay via DDL_TS_TEST_TARGET"]
async fn real_native_ddl_ts_start_merge() {
    let target = std::env::var("DDL_TS_TEST_TARGET").expect("DDL_TS_TEST_TARGET");
    let admin_uri = std::env::var("DDL_TS_TEST_ADMIN").expect("DDL_TS_TEST_ADMIN");
    let arm = PathBuf::from(std::env::var("DDL_TS_CONTROL").expect("DDL_TS_CONTROL"));
    let proof = PathBuf::from(std::env::var("DDL_TS_PROOF").expect("DDL_TS_PROOF"));
    let wire = PathBuf::from(std::env::var("DDL_TS_WIRE").expect("DDL_TS_WIRE"));
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/ddl-ts-start-native.json"
    ))
    .unwrap();
    let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
    let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
    let mut findings = Vec::new();
    for case in cases {
        let _ = std::fs::remove_file(&arm);
        admin
            .execute("DROP DATABASE IF EXISTS tidb_cdc")
            .await
            .unwrap();
        admin.execute("CREATE DATABASE tidb_cdc").await.unwrap();
        if case["fault"] != "missing_table" {
            create(&mut admin).await.unwrap();
        }
        for row in case["rows"].as_array().unwrap() {
            admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{}',{}, {}, {})",
                row["ddl_ts"],row["table_id"],u8::from(row["finished"].as_bool().unwrap()),u8::from(row["is_syncpoint"].as_bool().unwrap())).as_str()).await.unwrap();
        }
        let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
        let starts: Vec<i64> = serde_json::from_value(case["starts"].clone()).unwrap();
        let mut connection = pool.take().await.unwrap();
        let errors = if case["fault"] == "metadata_present" {
            vec![json!({"match":case["query"],"code":9999})]
        } else {
            Vec::new()
        };
        std::fs::write(
            &arm,
            json!({"mode":"ddl_ts_errors","errors":errors}).to_string(),
        )
        .unwrap();
        let start = std::fs::read_to_string(&wire).unwrap().lines().count();
        let result = table_recovery(
            &mut connection,
            Some(&identity()),
            &ids,
            &starts,
            case["remove"].as_bool().unwrap(),
        )
        .await;
        assert_eq!(
            result.is_err(),
            case["error"].as_bool().unwrap(),
            "{}: {result:?}",
            case["name"]
        );
        if let Ok(recovery) = result {
            assert_eq!(
                serde_json::to_value(recovery).unwrap(),
                case["recovery"],
                "{}",
                case["name"]
            );
        } else if let Err(error) = result {
            assert!(error.to_string().contains("9999"), "{error:#}");
        }
        let remaining: Value = serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert_eq!(remaining["errors"], json!([]));
        let commands = wire_commands(&wire, start);
        assert_eq!(
            serde_json::to_value(&commands).unwrap(),
            case["sequence"],
            "{}",
            case["name"]
        );
        connection.release().await.unwrap();
        findings.push(json!({"name":case["name"],"native_test":case["native_test"],"recovery":case["recovery"],"expected_error":case["error"],"sql_sequence":commands}));
        println!("PASS: DDL-ts start merge {}", case["name"]);
    }
    pool.close().await.unwrap();
    admin.execute("DROP DATABASE tidb_cdc").await.unwrap();
    std::fs::write(
        proof,
        json!({"completed":true,"findings":findings}).to_string(),
    )
    .unwrap();
}
