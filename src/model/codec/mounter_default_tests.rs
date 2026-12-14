use super::*;

fn bytes(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

#[test]
fn pinned_go_mounter_default_and_zero_values_match_original_typed_parameters() {
    let cases: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-mounter-defaults.json"
    ))
    .unwrap();
    assert!(!cases.is_empty());
    for case in cases {
        assert_eq!(case["expected"], case["actual"]);
        let metadata = &case["column"];
        // Original helper tests intentionally use bare ColumnInfo values;
        // exercise the same scalar helper without introducing table validation.
        let column = Column {
            id: metadata["id"].as_u64().unwrap(),
            name: metadata["name"]["O"].as_str().unwrap().into(),
            tp: metadata["type"]["Tp"].as_u64().unwrap(),
            flag: metadata["type"]["Flag"].as_u64().unwrap(),
            meta: metadata.clone(),
        };
        let literal = column.original_default().unwrap_or_else(|error| {
            panic!("{}: {error:#}", case["name"]);
        });
        let actual = crate::sql_transport::observe_original_mounter_parameter(&column, &literal)
            .unwrap_or_else(|error| panic!("{}: {error:#}", case["name"]));
        let expected = &case["expected"];
        assert_eq!(actual["kind"], expected["kind"], "{}", case["name"]);
        match expected["kind"].as_str().unwrap() {
            "float32" => assert_eq!(
                actual["value"].as_f64().unwrap() as f32,
                expected["value"].as_f64().unwrap() as f32,
                "{}",
                case["name"]
            ),
            "float64" => assert_eq!(
                actual["value"].as_f64(),
                expected["value"].as_f64(),
                "{}",
                case["name"]
            ),
            _ => assert_eq!(&actual, expected, "{}", case["name"]),
        }
    }
}

#[test]
fn pinned_go_mounter_timezone_default_decodes_original_kv_and_insert_event() {
    let case: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-mounter-timezone.json"
    ))
    .unwrap();
    let table = Table::from_value(
        &case["table_info"],
        case["schema"].as_str().unwrap(),
        case["table"].as_str().unwrap(),
    )
    .unwrap();
    let row = crate::cdcpb::event::Row {
        op_type: case["op_type"].as_i64().unwrap() as i32,
        key: bytes(case["key"].as_str().unwrap()),
        value: bytes(case["value"].as_str().unwrap()),
        ..Default::default()
    };
    let values = table
        .decode(&row.value, table.handle(&row.key).unwrap())
        .unwrap();
    assert_eq!(values.len(), 2);
    let id =
        crate::sql_transport::observe_original_mounter_parameter(&table.columns[0], &values[0])
            .unwrap();
    let timestamp =
        crate::sql_transport::observe_original_mounter_parameter(&table.columns[1], &values[1])
            .unwrap();
    assert_eq!(id["kind"], "int64");
    assert_eq!(id["value"], case["expected_id"]);
    assert_eq!(timestamp["kind"], "string");
    assert_eq!(timestamp["value"], case["expected_time"]);
    assert_eq!(case["id"], case["expected_id"]);
    assert_eq!(case["time"], case["expected_time"]);
    let message = crate::canal::event(&table, &row, &crate::canal::Config::default(), 1 << 20)
        .unwrap()
        .expect("original insert must produce a native event");
    let event: Value = serde_json::from_slice(&message.value).unwrap();
    let go_row_type = match event["type"].as_str().unwrap() {
        "DELETE" => 0,
        "INSERT" => 1,
        "UPDATE" => 2,
        kind => panic!("unknown native row kind: {kind}"),
    };
    assert_eq!(go_row_type, case["expected_row_type"]);
    assert_eq!(case["row_type"], case["expected_row_type"]);
}
