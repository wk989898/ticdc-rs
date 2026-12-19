use super::*;

fn schema(fields: usize, blob: bool) -> Value {
    let mut value: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/redo-wide-ycsb-schema.json"
    ))
    .unwrap();
    let key = value["cols"][0].clone();
    let template = value["cols"][1].clone();
    let mut cols = vec![key];
    for index in 0..fields {
        let mut col = template.clone();
        col["id"] = ((index + 2) as u64).into();
        col["name"] = serde_json::json!({"O":format!("FIELD{index}"),"L":format!("field{index}")});
        col["offset"] = (index as u64 + 1).into();
        col["type"]["Flen"] = if blob { u32::MAX as u64 } else { 15000 }.into();
        if blob {
            col["type"]["Tp"] = 252.into();
            col["type"]["Charset"] = "binary".into();
            col["type"]["Collate"] = "binary".into();
            col["type"]["Flag"] = 128.into();
        }
        cols.push(col);
    }
    value["cols"] = cols.into();
    value
}
fn row(table: &Table, fields: usize, bytes: &[u8]) -> (Record, Vec<String>) {
    let mut values = vec![crate::codec::hex_literal(b"row-key")];
    values.extend((0..fields).map(|_| crate::codec::hex_literal(bytes)));
    let record = Record::from_values(
        table,
        10,
        20,
        table.id,
        Some(&values),
        None,
        None,
        None,
        None,
    )
    .unwrap();
    (record, values)
}
fn extension_json(record: &Record) -> Value {
    serde_json::from_str(record.value.get("_ticdc_rs").text().unwrap()).unwrap()
}
fn set_extension(record: &mut Record, value: Value) {
    *field_mut(&mut record.value, "_ticdc_rs").unwrap() = M::String(value.to_string());
}
#[test]
fn wide_redo_rows_store_binary_payload_once_without_changing_replay_values() {
    let table = Table::from_value(&schema(1000, false), "", "").unwrap();
    let data: Vec<u8> = (0..15000).map(|i| b'a' + (i % 26) as u8).collect();
    let (record, expected) = row(&table, 1000, &data);
    let encoded = record.encode().unwrap();
    println!(
        "REDO_LITERAL_BUDGET {}",
        serde_json::json!({"fields":1000,"field_length":15000,"native_payload_bytes":15000000,"encoded_bytes":encoded.len()})
    );
    assert!(
        encoded.len() <= 15_000_000 + (2 << 20),
        "SQL literal copies inflate the native row: {}",
        encoded.len()
    );
    let decoded = Record::decode(&encoded).unwrap();
    // Positive signed integers normalize to unsigned MessagePack on decode.
    // Compare native wire bytes, including every descriptor and payload byte.
    let mut original_native = Vec::new();
    let mut decoded_native = Vec::new();
    record
        .value
        .get("row")
        .encode(&mut original_native)
        .unwrap();
    decoded
        .value
        .get("row")
        .encode(&mut decoded_native)
        .unwrap();
    assert_eq!(original_native, decoded_native);
    assert_eq!(
        decoded.extension().unwrap().unwrap().values.as_ref(),
        Some(&expected)
    );
    let raw = extension_json(&decoded);
    assert_eq!(raw["literal_refs_v1"].as_array().unwrap().len(), 1000);
    assert!(raw["values"].as_array().unwrap()[1..]
        .iter()
        .all(|v| v == ""));
    let framed = decoded
        .clone()
        .for_timezone(chrono_tz::Asia::Shanghai)
        .unwrap()
        .with_char_values(Some(vec![]))
        .unwrap();
    let mut bytes = Vec::new();
    write_frame(&mut bytes, &framed).unwrap();
    let restored = read_frame(&mut bytes.as_slice()).unwrap().unwrap();
    assert_eq!(
        restored.extension().unwrap().unwrap().values.as_ref(),
        Some(&expected)
    );
    assert!(restored.encode().unwrap().len() <= 15_000_000 + (2 << 20));
    assert_eq!(
        restored.encode().unwrap(),
        Record::decode(&restored.encode().unwrap())
            .unwrap()
            .encode()
            .unwrap()
    );
    // An old full extension remains readable, including an unreferenced custom literal.
    let mut old = record.clone();
    let mut ext = extension_json(&record);
    ext.as_object_mut().unwrap().remove("literal_refs_v1");
    ext["values"] = serde_json::to_value(&expected).unwrap();
    set_extension(&mut old, ext);
    let mut legacy = vec![255, 255, 0, 2];
    old.value.encode(&mut legacy).unwrap();
    assert_eq!(
        Record::decode(&legacy)
            .unwrap()
            .extension()
            .unwrap()
            .unwrap()
            .values
            .as_ref(),
        Some(&expected)
    );
}
#[test]
fn native_sized_binary_redo_row_is_not_rejected_by_duplicate_literal_storage() {
    let table = Table::from_value(&schema(1, true), "", "").unwrap();
    let data: Vec<u8> = (0..24 << 20).map(|i| (i % 256) as u8).collect();
    let (record, expected) = row(&table, 1, &data);
    let encoded = record.encode().unwrap();
    println!(
        "REDO_LITERAL_BOUNDARY {}",
        serde_json::json!({"native_payload_bytes":data.len(),"encoded_bytes":encoded.len(),"native_frame_limit":MAX_RECORD})
    );
    assert!(encoded.len() <= data.len() + (1 << 20));
    assert_eq!(
        Record::decode(&encoded)
            .unwrap()
            .extension()
            .unwrap()
            .unwrap()
            .values
            .as_ref(),
        Some(&expected)
    );
}
#[test]
fn compact_literal_references_validate_all_bindings_before_replay() {
    let table = Table::from_value(&schema(1, true), "", "").unwrap();
    let data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();
    let (record, expected) = row(&table, 1, &data);
    let good = Record::decode(&record.encode().unwrap()).unwrap();
    assert_eq!(
        extension_json(&good)["literal_refs_v1"],
        serde_json::json!([1])
    );
    for case in [
        "duplicate",
        "outside",
        "empty",
        "missing-values",
        "missing-schema",
        "literal-present",
        "nil-native",
        "name",
        "type",
        "flags",
        "wrong-kind",
    ] {
        let mut bad = good.clone();
        let mut ext = extension_json(&bad);
        match case {
            "duplicate" => ext["literal_refs_v1"] = serde_json::json!([1, 1]),
            "outside" => ext["literal_refs_v1"] = serde_json::json!([2]),
            "empty" => ext["literal_refs_v1"] = serde_json::json!([]),
            "missing-values" => ext["values"] = Value::Null,
            "missing-schema" => ext["schema"] = Value::Null,
            "literal-present" => ext["values"][1] = "X'00'".into(),
            "wrong-kind" => *field_mut(&mut bad.value, "type").unwrap() = M::UInt(2),
            "nil-native" | "flags" => {
                let M::Array(values) =
                    field_mut(field_mut(&mut bad.value, "row").unwrap(), "columns").unwrap()
                else {
                    panic!()
                };
                *field_mut(
                    &mut values[1],
                    if case == "flags" { "flag" } else { "column" },
                )
                .unwrap() = if case == "flags" { M::UInt(0) } else { M::Nil };
            }
            "name" | "type" => {
                let M::Array(cols) = field_mut(
                    field_mut(field_mut(&mut bad.value, "row").unwrap(), "row").unwrap(),
                    "columns",
                )
                .unwrap() else {
                    panic!()
                };
                *field_mut(&mut cols[1], case).unwrap() = if case == "name" {
                    M::String("other".into())
                } else {
                    M::UInt(253)
                };
            }
            _ => unreachable!(),
        }
        set_extension(&mut bad, ext);
        assert!(bad.extension().is_err(), "{case}");
    }
    // A literal that does not match the native bytes exactly must stay explicit.
    let mut plain = good.clone();
    let mut ext = extension_json(&plain);
    ext.as_object_mut().unwrap().remove("literal_refs_v1");
    ext["values"] = serde_json::to_value(&expected).unwrap();
    ext["values"][1] = expected[1].to_uppercase().into();
    set_extension(&mut plain, ext.clone());
    assert_eq!(
        Record::decode(&plain.encode().unwrap())
            .unwrap()
            .extension()
            .unwrap()
            .unwrap()
            .values
            .as_ref()
            .unwrap()[1],
        ext["values"][1].as_str().unwrap()
    );
}

#[test]
fn redo_requires_complete_wire_projections_when_supplied() {
    let table = Table::from_value(&schema(1, true), "", "").unwrap();
    let (_, values) = row(&table, 1, b"payload");
    let result = Record::from_values(
        &table,
        10,
        20,
        table.id,
        Some(&values),
        None,
        Some(&[]),
        None,
        None,
    );
    assert!(result.is_err());
}
