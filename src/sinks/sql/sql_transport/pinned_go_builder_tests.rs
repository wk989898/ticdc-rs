//! Observe real SQL transport commands at the original Go decoded-row boundary.
//! This is a differential baseline; it does not claim original-root equivalence.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

fn literal(column: &Column, value: &Value) -> String {
    let raw = &value["value"];
    if raw.is_null() {
        return "NULL".into();
    }
    match column.tp {
        1 | 2 | 3 | 4 | 5 | 8 | 9 | 13 | 16 | 247 | 248 => raw.to_string(),
        246 => raw.as_str().unwrap().to_owned(),
        7 | 10 | 11 | 12 => crate::codec::temporal_literal(raw.as_str().unwrap()).unwrap(),
        245 => format!(
            "CAST(CONVERT({} USING utf8mb4) AS JSON)",
            crate::codec::hex_literal(raw.as_str().unwrap().as_bytes())
        ),
        _ => {
            let bytes = match value["type"].as_str().unwrap() {
                "string" => raw.as_str().unwrap().as_bytes().to_vec(),
                "[]uint8" => STANDARD.decode(raw.as_str().unwrap()).unwrap(),
                kind => panic!("unsupported original decoded-column operand {kind}: {value}"),
            };
            crate::codec::hex_literal(&bytes)
        }
    }
}

fn values(table: &Table, row: &Value) -> Vec<String> {
    let Some(row) = row.as_array() else {
        assert!(row.is_null());
        return Vec::new();
    };
    assert_eq!(table.columns.len(), row.len());
    table
        .columns
        .iter()
        .zip(row)
        .map(|(column, value)| literal(column, value))
        .collect()
}

fn typed_argument(value: &Arg) -> Value {
    match value {
        Arg::Null => json!({"type":"<nil>","value":null}),
        Arg::Signed(value) => json!({"type":"int64","value":value}),
        Arg::Unsigned(value) => json!({"type":"uint64","value":value}),
        Arg::Float(value) => {
            json!({"type":"float32","value":serde_json::from_str::<Value>(&value.to_string()).unwrap()})
        }
        Arg::Double(value) => json!({"type":"float64","value":value}),
        Arg::Text(value) => json!({"type":"string","value":value}),
        Arg::TextBytes(value) => {
            json!({"type":"string","value":std::str::from_utf8(value).unwrap()})
        }
        Arg::Bytes(value) => json!({"type":"[]uint8","value":STANDARD.encode(value)}),
    }
}

pub(super) fn command(case: &Value) -> (Table, Command) {
    let mut table = Table::from_value_mode(
        &case["table_info"],
        case["source_schema"].as_str().unwrap(),
        case["source_table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    table
        .set_target(crate::table_route::Name::new(
            case["target_schema"].as_str().unwrap(),
            case["target_table"].as_str().unwrap(),
        ))
        .unwrap();
    let row = values(&table, &case["row"]);
    let previous = values(&table, &case["previous"]);
    let kind = match case["kind"].as_str().unwrap() {
        "insert" => Kind::Insert,
        "delete" => Kind::Delete,
        "update" => Kind::Update,
        kind => panic!("unknown original SQL constructor {kind}"),
    };
    let keys = if kind == Kind::Insert {
        Vec::new()
    } else if table.keyless() {
        table
            .columns
            .iter()
            .zip(&previous)
            .filter(|(column, _)| !column.generated())
            .map(|(_, value)| value.clone())
            .collect()
    } else {
        table.key_literals(&previous).unwrap()
    };
    let command = Command::single(
        &table,
        &row,
        &keys,
        kind,
        case["safe_mode"].as_bool().unwrap(),
        true,
    )
    .unwrap();
    (table, command)
}

#[test]
fn capture_original_sql_builder_differential() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-sql-builder-cases.json"
    ))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    assert_eq!(fixture["roots"].as_array().unwrap().len(), 4);
    let mut observations = Vec::new();
    for case in fixture["operations"].as_array().unwrap() {
        let (table, command) = command(case);
        assert!(command.template.contains(&table.target_qualified()));
        assert_eq!(command.template.matches('?').count(), command.args.len());
        let arguments = command.args.iter().map(typed_argument).collect::<Vec<_>>();
        observations.push(json!({
            "root":case["root"], "sequence":case["sequence"], "kind":case["kind"],
            "go_sql":case["sql"], "rust_sql":command.template, "rust_literal":command.literal,
            "go_arguments":case["arguments"], "rust_arguments":arguments,
            "go_handle_column_ids":case["handle_column_ids"],
            "rust_key_column_ids":table.keys.iter().map(|(index,_)|table.columns[*index].id).collect::<Vec<_>>(),
            "raw_sql_equal":case["sql"]==command.template,
            "raw_arguments_equal":case["arguments"]==json!(arguments)
        }));
    }
    assert_eq!(observations.len(), 12);
    println!(
        "SQL_BUILDER_DIFFERENTIAL {}",
        json!({"completed":true,"component_baseline_only":true,"original_root_credit":0,
            "rust_equivalence_verified":false,"observations":observations})
    );
}

#[test]
fn pinned_go_dml_target_routes_preserve_original_assertions() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-sql-builder-cases.json"
    ))
    .unwrap();
    let cases = fixture["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["root"] == "TestBuildDMLUsesRoutedTargetTable")
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), 3);
    for case in cases {
        let (table, command) = command(case);
        assert_eq!(
            (&table.db, &table.name),
            (&"test".to_owned(), &"t".to_owned())
        );
        let prefix = match case["kind"].as_str().unwrap() {
            "insert" => "INSERT INTO `target_db`.`target_table`",
            "delete" => "DELETE FROM `target_db`.`target_table`",
            "update" => "UPDATE `target_db`.`target_table`",
            kind => panic!("unknown original command {kind}"),
        };
        assert!(command.template.contains(prefix));
        assert!(!command.template.contains("`test`.`t`"));
        assert!(command.literal.contains(prefix));
        assert!(!command.literal.contains("`test`.`t`"));
    }
}

fn assert_original_builder(root: &str, count: usize) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-sql-builder-cases.json"
    ))
    .unwrap();
    let cases = fixture["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|case| case["root"] == root)
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), count);
    for case in cases {
        let (table, command) = command(case);
        let original = case["sql"].as_str().unwrap();
        let expected = if root == "TestBuildDelete" && table.keyless() {
            // A keyless DELETE must compare text as stored bytes, even when
            // the source column uses a case-insensitive collation.
            assert_eq!(case["sequence"], 5);
            original.replace(
                "`name` = ?",
                "CAST(CONVERT(`name` USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY)",
            )
        } else {
            original.to_owned()
        };
        assert_eq!(
            command.template,
            expected,
            "{root} case {}",
            case["sequence"]
        );
        assert_eq!(
            command.args.len(),
            case["arguments"].as_array().unwrap().len()
        );
        let actual = command.args.iter().map(typed_argument).collect::<Vec<_>>();
        assert_eq!(
            json!(actual),
            case["arguments"],
            "{root} case {}",
            case["sequence"]
        );
    }
}
#[test]
fn pinned_go_test_build_insert_exact_original_assertions() {
    assert_original_builder("TestBuildInsert", 2);
}
#[test]
fn pinned_go_test_build_delete_exact_original_assertions() {
    assert_original_builder("TestBuildDelete", 5);
}
#[test]
fn pinned_go_test_build_update_exact_original_assertions() {
    assert_original_builder("TestBuildUpdate", 2);
}
#[test]
fn driver_text_preserves_string_type_and_non_utf8_payload() {
    use sqlx::{Encode, Type};
    assert_eq!(
        <DriverText as Type<sqlx::MySql>>::type_info(),
        <str as Type<sqlx::MySql>>::type_info()
    );
    assert_ne!(
        <DriverText as Type<sqlx::MySql>>::type_info(),
        <Vec<u8> as Type<sqlx::MySql>>::type_info()
    );
    let mut encoded = Vec::new();
    let nullness = DriverText(vec![b'f', 0x80, 0xff])
        .encode_by_ref(&mut encoded)
        .unwrap();
    assert!(matches!(nullness, sqlx::encode::IsNull::No));
    assert_eq!(encoded, vec![3, b'f', 0x80, 0xff]);
}
