//! The pinned original regressions use native schema-order chunks, not KV input.
use super::*;
use serde_json::Value;

fn fixture() -> Value {
    let value: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mysql-sink-original-native.json"
    ))
    .unwrap();
    assert_eq!(
        value["source_commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    assert_eq!(value["roots"].as_array().unwrap().len(), 12);
    assert_eq!(
        value["source_chunks_are_decoded_inputs_not_TiKV_subscription"],
        true
    );
    value
}

fn calls<'a>(value: &'a Value, root: &str, kind: &str) -> Vec<&'a Value> {
    value["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|record| record["root"] == root && record["kind"] == kind)
        .collect()
}

fn items(value: &Value) -> &[Value] {
    value["items"].as_array().unwrap()
}

fn bytes(value: &Value) -> Vec<u8> {
    assert_eq!(value["go_type"], "[]uint8");
    items(value)
        .iter()
        .map(|byte| {
            assert_eq!(byte["go_type"], "uint8");
            u8::try_from(byte["value"].as_u64().unwrap()).unwrap()
        })
        .collect()
}

fn table(value: &Value) -> Table {
    assert_eq!(value["go_type"], "*common.TableInfo");
    let native = &value["value"];
    Table::from_value(
        &native["table_info"],
        native["schema"].as_str().unwrap(),
        native["table"].as_str().unwrap(),
    )
    .unwrap()
}

fn dispatcher(value: &Value) -> u64 {
    assert_eq!(value["go_type"], "common.DispatcherID");
    assert_eq!(value["value"]["high"], 2);
    value["value"]["low"].as_u64().unwrap()
}

fn literals(table: &Table, native: &Value, row: &Value) -> Vec<String> {
    assert_eq!(row["empty"], false);
    assert_eq!(row["schema_order_not_visible_column_order"], true);
    let columns = native["value"]["table_info"]["cols"].as_array().unwrap();
    let cells = row["cells"].as_array().unwrap();
    assert_eq!(columns.len(), cells.len());
    table
        .columns
        .iter()
        .map(|column| {
            let position = columns
                .iter()
                .position(|value| value["id"] == column.id)
                .unwrap();
            let cell = &cells[position];
            assert_eq!(cell["column_index"], position);
            if cell["is_null"] == true {
                return "NULL".into();
            }
            assert!(matches!(column.tp, 3 | 8));
            let raw = cell["raw_hex"].as_str().unwrap();
            assert_eq!(raw.len(), 16);
            let raw = (0..8)
                .map(|offset| u8::from_str_radix(&raw[offset * 2..offset * 2 + 2], 16).unwrap())
                .collect::<Vec<_>>();
            i64::from_le_bytes(raw.try_into().unwrap()).to_string()
        })
        .collect()
}

#[test]
fn original_virtual_generated_column_key_uses_the_schema_column_id() {
    let value = fixture();
    let calls = calls(
        &value,
        "TestGenKeyListUsesSchemaIndexWithVirtualGeneratedColumn",
        "operation_genKeyList",
    );
    assert_eq!(calls.len(), 1);
    let arguments = items(&calls[0]["data"]["arguments"]);
    assert_eq!(arguments.len(), 5);
    let table = table(&arguments[4]);
    assert_eq!(arguments[1]["value"], 0);
    let native_indexes = items(&arguments[4]["value"]["index_columns"]);
    assert_eq!(native_indexes.len(), 1);
    assert_eq!(native_indexes[0], arguments[2]);
    let keys = Keys::new(&table, dispatcher(&arguments[3])).unwrap();
    assert_eq!(keys.indexes.len(), 1);
    let actual = keys
        .image(
            &table,
            &literals(&table, &arguments[4], &arguments[0]["value"]),
        )
        .unwrap();
    assert_eq!(actual.len(), 1);
    assert!(!actual[0].is_empty());
    assert_eq!(&actual[0][..2], b"1\0");
    assert_eq!(actual[0], bytes(&items(&calls[0]["data"]["returns"])[0]));
}

#[test]
fn original_update_and_delete_share_the_key_after_a_virtual_generated_column() {
    let value = fixture();
    let calls = calls(
        &value,
        "TestGenRowKeysStableAcrossUpdateAndDeleteWithVirtualGeneratedColumn",
        "operation_genRowKeys",
    );
    assert_eq!(calls.len(), 2);
    let mut observed = Vec::new();
    for (call, kind) in calls.iter().zip([2, 0]) {
        let arguments = items(&call["data"]["arguments"]);
        assert_eq!(arguments.len(), 3);
        assert_eq!(arguments[0]["go_type"], "event.RowChange");
        assert_eq!(arguments[0]["value"]["row_type"], kind);
        let table = table(&arguments[1]);
        let keys = Keys::new(&table, dispatcher(&arguments[2])).unwrap();
        let mut actual = Vec::new();
        for field in ["row", "pre_row"] {
            let row = &arguments[0]["value"][field];
            if row["empty"] == true {
                continue;
            }
            actual.extend(
                keys.image(&table, &literals(&table, &arguments[1], row))
                    .unwrap(),
            );
        }
        assert!(!actual.is_empty());
        let expected = items(&items(&call["data"]["returns"])[0])
            .iter()
            .map(bytes)
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        observed.push(actual);
    }
    assert!(observed[1].iter().any(|key| observed[0].contains(key)));
}
