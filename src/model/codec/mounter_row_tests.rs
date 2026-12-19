use super::*;

fn bytes(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

fn original_row(root: &str, expected_assertions: usize) {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-mounter-rows.json"
    ))
    .unwrap();
    let case = &fixture[root];
    assert_eq!(case["root"], root);
    let assertions = case["assertions"].as_array().unwrap();
    assert_eq!(assertions.len(), expected_assertions);
    // Binary's original table has no key; force mode permits decoding that
    // same physical row without inventing a primary or unique column.
    let table = Table::from_value_mode(
        &case["table_info"],
        case["schema"].as_str().unwrap(),
        case["table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    let row = crate::cdcpb::event::Row {
        op_type: case["op_type"].as_i64().unwrap() as i32,
        key: bytes(case["key"].as_str().unwrap()),
        value: bytes(case["value"].as_str().unwrap()),
        ..Default::default()
    };
    let literals = table
        .decode(&row.value, table.handle(&row.key).unwrap())
        .unwrap();
    let values = table.wire_values(&row.key, &row.value).unwrap();
    assert_eq!(values.len(), table.columns.len());
    assert_eq!(literals.len(), table.columns.len());
    let message = crate::canal::event(&table, &row, &crate::canal::Config::default(), 1 << 20)
        .unwrap()
        .expect("original row must produce a native event");
    let event: Value = serde_json::from_slice(&message.value).unwrap();
    for assertion in assertions {
        assert_eq!(assertion["actual"], assertion["expected"]);
        let index = assertion["column_index"].as_i64().unwrap();
        let expected = &assertion["expected"];
        if index == -1 {
            assert_eq!(assertion["reader"], "RowType");
            let kind = match event["type"].as_str().unwrap() {
                "DELETE" => 0,
                "INSERT" => 1,
                "UPDATE" => 2,
                kind => panic!("unknown native row type: {kind}"),
            };
            assert_eq!(kind, expected["value"], "{root}: {assertion}");
            continue;
        }
        let index = usize::try_from(index).unwrap();
        let column = &table.columns[index];
        let bound =
            crate::sql_transport::observe_original_mounter_parameter(column, &literals[index])
                .unwrap_or_else(|error| panic!("{root}: {assertion}: {error:#}"));
        match expected["kind"].as_str().unwrap() {
            "nil" | "int64" | "uint64" | "[]uint8" => {
                assert_eq!(&bound, expected, "{root}: {assertion}");
            }
            "float32" => {
                assert_eq!(bound["kind"], "float32");
                assert_eq!(
                    bound["value"].as_f64().unwrap() as f32,
                    expected["value"].as_f64().unwrap() as f32,
                    "{root}: {assertion}"
                );
            }
            "float64" => {
                assert_eq!(bound["kind"], "float64");
                assert_eq!(
                    bound["value"].as_f64(),
                    expected["value"].as_f64(),
                    "{root}: {assertion}"
                );
            }
            "int" => {
                // The original BIT assertion explicitly converts the uint64
                // datum to Go int on the pinned amd64 reference platform.
                assert_eq!(column.tp, 16);
                assert_eq!(assertion["reader"], "GetDatum");
                assert_eq!(values[index].as_u64(), expected["value"].as_u64());
            }
            "string" => {
                // Use the native chunk-compatible field formatter for Go's
                // GetEnum/GetSet/GetJSON and temporal/string getters. Binding
                // the original numeric enum/set representation remains above.
                let mut field = table.clone();
                field.columns = vec![column.clone()];
                let text = field.log_row(&[values[index].clone()]).unwrap();
                assert_eq!(
                    Value::String(text),
                    expected["value"],
                    "{root}: {assertion}"
                );
            }
            kind => panic!("unsupported original scalar kind: {kind}"),
        }
    }
}

#[test]
fn pinned_go_mounter_all_types_decodes_every_original_column_assertion() {
    original_row("TestAllTypes", 46);
}

#[test]
fn pinned_go_mounter_null_column_preserves_every_original_null_assertion() {
    original_row("TestNullColumn", 8);
}

#[test]
fn pinned_go_mounter_binary_preserves_original_bytes_without_a_primary_key() {
    original_row("TestBinary", 2);
}

#[test]
fn wire_bytes_reject_malformed_hex_without_slicing_utf8() {
    let column = Column {
        id: 1,
        name: "payload".into(),
        tp: 253,
        flag: 128,
        meta: Value::Null,
    };
    assert_eq!(column.wire_literal("X'00Ff'").unwrap(), r"\x00\xff");
    for literal in ["X'0界'", "X'+1'", "X'0'", "X'gg'"] {
        assert!(column.wire_literal(literal).is_err(), "{literal}");
    }
}
