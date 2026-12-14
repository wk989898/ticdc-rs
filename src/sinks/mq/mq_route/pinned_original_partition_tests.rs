//! Replay the original partition tests using their actual decoded TestKit
//! chunks. The fixture preserves source column order and original column case.
use super::pinned_original_router_tests::{chunk_values, items};
use super::*;
use serde_json::json;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mq-partition-original-native.json"
    ))
    .unwrap()
}

fn witness(record: &Value, phase: &str, actual: &Value) {
    eprintln!(
        "MQ_PARTITION_ORIGINAL_WITNESS {}",
        json!({"root":record["root"],"test":record["test"],
            "sequence":record["sequence"],"site":record["qualified_site"],
            "phase":phase,"actual":actual})
    );
}

fn check_assertion(record: &Value, actual: Value) {
    let helper = record["data"]["helper"].as_str().unwrap();
    match helper {
        "Equal" => assert_eq!(actual, items(record, "arguments")[0]["value"], "{record}"),
        "NoError" => assert!(actual.is_null(), "{record}: {actual}"),
        "NotNil" => assert!(!actual.is_null(), "{record}"),
        "True" => assert_eq!(actual, true, "{record}"),
        _ => panic!("unhandled original partition assertion {helper}"),
    }
    witness(record, "assertion", &actual);
}

fn replay(root: &str) {
    let fixture = fixture();
    let records: Vec<_> = fixture["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["root"] == root)
        .collect();
    assert!(!records.is_empty());
    let generated: Vec<_> = records
        .iter()
        .copied()
        .filter(|r| r["kind"] == "operation_Generator.GeneratePartitionIndexAndKey")
        .collect();
    let mut row_index = 0;
    let mut router = None;
    let mut index = Value::Null;
    let mut failure: Option<anyhow::Error> = None;
    let mut assertions = 0;
    for record in &records {
        let kind = record["kind"].as_str().unwrap();
        if kind == "assertion" {
            let helper = record["data"]["helper"].as_str().unwrap();
            if helper == "ErrorIs" {
                let error = failure
                    .as_ref()
                    .expect("original dispatcher error must be returned");
                let matches = error.downcast_ref::<DispatchError>().is_some();
                assert!(matches, "wrong Rust error class: {error:#}");
                witness(
                    record,
                    "assertion",
                    &json!({"is_dispatcher_failed":matches,"error":error.to_string()}),
                );
            } else {
                let actual = match helper {
                    "NotNil" => {
                        // This assertion checks the original TestKit scaffold.
                        // Rust consumes the real completed DDL job's schema.
                        let job = &items(record, "arguments")[0]["value"];
                        let table = Table::from_metadata(
                            &job["binlog"]["TableInfo"],
                            job["schema_name"].as_str().unwrap(),
                            job["table_name"].as_str().unwrap(),
                        )
                        .unwrap();
                        json!({"table_id":table.id,"columns":table.columns.len()})
                    }
                    "True" => {
                        let rows = vec![chunk_values(generated[row_index])];
                        row_index += 1;
                        let mut rows = rows.into_iter();
                        let first = rows.next().filter(|row| !row.is_empty());
                        assert!(rows.next().is_none());
                        json!(first.is_some())
                    }
                    "NoError" => failure
                        .as_ref()
                        .map(|error| json!(error.to_string()))
                        .unwrap_or(Value::Null),
                    "Equal" => index.clone(),
                    _ => panic!("unhandled original partition assertion {helper}"),
                };
                check_assertion(record, actual);
            }
            assertions += 1;
            continue;
        }
        let arguments = items(record, "arguments");
        match kind {
            "operation_newIndexValuePartitionGenerator"
            | "operation_newColumnsPartitionGenerator" => {
                let is_index = kind == "operation_newIndexValuePartitionGenerator";
                let index_name = if is_index {
                    arguments[0]["value"].as_str().unwrap().into()
                } else {
                    String::new()
                };
                let columns = if is_index {
                    Vec::new()
                } else {
                    arguments[0]["items"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v["value"].as_str().unwrap().to_owned())
                        .collect()
                };
                let compiled = Spec {
                    case_sensitive: true,
                    rules: vec![Rule {
                        matcher: vec!["*.*".into()],
                        topic: String::new(),
                        partition: if is_index { "index-value" } else { "columns" }.into(),
                        index: index_name,
                        columns,
                    }],
                }
                .compile(false)
                .unwrap();
                let expected = if is_index {
                    PartitionKind::IndexValue
                } else {
                    PartitionKind::Columns
                };
                assert_eq!(compiled.partition_rule("test", "t1").1, expected);
                let rule = compiled.rule("test", "t1").unwrap();
                witness(
                    record,
                    kind,
                    &json!({"partition":rule.partition,"index":rule.index,"columns":rule.columns}),
                );
                router = Some(compiled);
            }
            "operation_Generator.GeneratePartitionIndexAndKey" => {
                let info = &arguments[3]["value"];
                assert_eq!(info["column_schema_present"], true);
                let table = Table::from_metadata(
                    &info["table_info"],
                    info["schema"].as_str().unwrap(),
                    info["table"].as_str().unwrap(),
                )
                .unwrap();
                let result = router.as_ref().unwrap().partition(
                    &table,
                    &chunk_values(record),
                    arguments[4]["value"].as_u64().unwrap(),
                );
                let native = items(record, "returns");
                match result {
                    Ok(partition) => {
                        assert!(
                            native[2]["value"].is_null(),
                            "original returned an error: {record}"
                        );
                        index = json!(partition
                            .index(arguments[2]["value"].as_u64().unwrap() as usize, false));
                        assert_eq!(index, native[0]["value"]);
                        assert_eq!(partition.key, native[1]["value"].as_str().unwrap());
                        witness(
                            record,
                            kind,
                            &json!({"index":index,"key":partition.key,"error":null,"hash":partition.hash}),
                        );
                        failure = None;
                    }
                    Err(error) => {
                        assert!(
                            !native[2]["value"].is_null(),
                            "original returned success: {record}"
                        );
                        let matches = error.downcast_ref::<DispatchError>().is_some();
                        assert!(matches, "unexpected Rust dispatcher failure: {error:#}");
                        // Go's discarded zero index/key have no equivalent in
                        // Result::Err; preserve the actual Rust error instead.
                        witness(
                            record,
                            kind,
                            &json!({"index":null,"key":null,"is_dispatcher_failed":matches,"error":error.to_string()}),
                        );
                        failure = Some(error);
                        index = Value::Null;
                    }
                }
            }
            _ => panic!("unhandled original partition operation {kind}"),
        }
    }
    assert_eq!(
        row_index,
        if root == "TestIndexValueDispatcher" {
            7
        } else {
            1
        }
    );
    assert_eq!(
        assertions,
        match root {
            "TestColumnsDispatcher" => 7,
            "TestIndexValueDispatcher" => 23,
            "TestIndexValueDispatcherWithIndexName" => 9,
            _ => unreachable!(),
        }
    );
}

#[test]
fn original_index_value_dispatcher() {
    replay("TestIndexValueDispatcher");
}
#[test]
fn original_index_value_dispatcher_with_index_name() {
    replay("TestIndexValueDispatcherWithIndexName");
}
#[test]
fn original_columns_dispatcher() {
    replay("TestColumnsDispatcher");
}
