//! Original Go eligibility and schema-index assertions, using observed Go inputs and results.
use super::{uniform, Change, Event};
use crate::{
    codec::Table,
    sql_batch::{Kind, Row, Spec},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;

fn cases(operation: &str) -> Vec<Value> {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/batch-eligibility-original-go.json"
    ))
    .unwrap();
    assert_eq!(rows.len(), 16);
    rows.into_iter()
        .filter(|row| row["operation"] == operation)
        .collect()
}

fn events(case: &Value) -> Vec<Event> {
    case["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| Event {
            commit: event["commit"].as_u64().unwrap(),
            replicating: event["replicating"].as_u64().unwrap(),
            rows: (0..event["length"].as_u64().unwrap())
                .map(|_| Change {
                    kind: Kind::Insert,
                    before: Vec::new(),
                    after: Vec::new(),
                    row: Row {
                        keys: Vec::new(),
                        values: Vec::new(),
                        audit: None,
                    },
                })
                .collect(),
        })
        .collect()
}

#[test]
fn original_mysql_should_gen_batch_sql_go_assertions() {
    let cases = cases("should_batch");
    assert_eq!(cases.len(), 8);
    for case in cases {
        let table = Table::from_value_mode(
            &case["table_info"],
            case["schema"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let spec = Spec {
            enabled: case["enabled"].as_bool().unwrap(),
            ..Spec::default()
        };
        let events = events(&case);
        let count = events.iter().map(|event| event.rows.len() as u64).sum();
        let actual =
            spec.eligible(&table, count) && uniform(&events, case["safe_mode"].as_bool().unwrap());
        assert_eq!(case["actual"], case["original_expected"], "{case}");
        assert_eq!(actual, case["actual"].as_bool().unwrap(), "{case}");
    }
}

#[test]
fn original_mysql_all_row_in_same_safe_mode_go_assertions() {
    let cases = cases("uniform");
    assert_eq!(cases.len(), 7);
    for case in cases {
        let actual = uniform(&events(&case), case["safe_mode"].as_bool().unwrap());
        assert_eq!(case["actual"], case["original_expected"], "{case}");
        assert_eq!(actual, case["actual"].as_bool().unwrap(), "{case}");
    }
}

#[test]
fn original_mysql_gen_key_list_preserves_schema_index_with_virtual_column() {
    let cases = cases("key");
    assert_eq!(cases.len(), 1);
    let case = &cases[0];
    let table = Table::from_value_mode(
        &case["table_info"],
        case["schema"].as_str().unwrap(),
        case["table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    let columns = table
        .keys
        .iter()
        .map(|(index, _)| table.columns[*index].id)
        .collect::<Vec<_>>();
    assert_eq!(serde_json::json!(columns), case["handle_column_ids"]);
    let values = case["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            if value["is_null"] == true {
                "NULL".to_owned()
            } else {
                value["value"].as_i64().unwrap().to_string()
            }
        })
        .collect::<Vec<_>>();
    // Select handles from schema positions before serializing the complete key.
    // The preceding virtual column is absent from the CDC-visible row offsets.
    let keys = table.key_literals(&values).unwrap();
    let actual = table.compaction_key(&keys).unwrap();
    assert_eq!(
        actual,
        STANDARD
            .decode(case["actual_base64"].as_str().unwrap())
            .unwrap()
    );
}
