use super::*;
use crate::redo::{codec, msgpack::Value as M};
use std::time::Instant;

pub(super) fn wide_record() -> Record {
    let mut schema: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/sql-batch-native.json"
    ))
    .unwrap();
    let schema = &mut schema["tables"]["pk"];
    let mut column = schema["cols"][1].clone();
    column["type"]["Tp"] = 252.into();
    column["type"]["Charset"] = "binary".into();
    column["type"]["Collate"] = "binary".into();
    column["type"]["Flen"] = (u32::MAX as u64).into();
    schema["cols"][1] = column;
    let table = crate::codec::Table::from_value(schema, "db", "items").unwrap();
    let values = vec![
        "1".into(),
        crate::codec::hex_literal(&vec![0xa5; 1 << 20]),
        "3".into(),
    ];
    let mut key = vec![b't'];
    key.extend(((table.id as u64) ^ (1 << 63)).to_be_bytes());
    key.extend(b"_r");
    key.extend((1u64 ^ (1 << 63)).to_be_bytes());
    let mut record = Record::from_values(
        &table,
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
    let mut ext: serde_json::Value =
        serde_json::from_str(record.value.get("_ticdc_rs").text().unwrap()).unwrap();
    ext["source_key"] = serde_json::to_value(key).unwrap();
    let M::Map(fields) = &mut record.value else {
        panic!("record")
    };
    fields
        .iter_mut()
        .find(|(k, _)| matches!(k,M::String(s)if s=="_ticdc_rs"))
        .unwrap()
        .1 = M::String(ext.to_string());
    record
}

fn metadata_pass(record: &Record) {
    let shape = root_shape(record).unwrap();
    assert!(shape.accepts(record).unwrap());
    let saved = vec![Progress {
        span: shape.span.clone(),
        done: record.ts().unwrap(),
        deleted: record.ts().unwrap(),
    }];
    assert!(covered(&saved, record, Phase::Insert).unwrap());
    let members = [window::Member {
        ts: record.ts().unwrap(),
        rows: 1,
    }];
    let mut cursor = window::Cursor::new(record.ts().unwrap() - 1, &members).unwrap();
    assert!(!cursor.accept(1, record, &shape).unwrap());
    cursor.finish().unwrap();
}

#[test]
fn row_identity_preserves_schema_and_key_without_rendering_sql_values() {
    let record = wide_record();
    let full = record.extension().unwrap().unwrap();
    Record::restored_literal_bytes();
    let identity = record.row_identity().unwrap().unwrap();
    assert_eq!(identity.schema, full.schema);
    assert_eq!(
        identity.row_key(&record).unwrap(),
        full.row_key(&record).unwrap()
    );
    assert_eq!(
        Record::restored_literal_bytes(),
        0,
        "identity lookup rendered SQL payload"
    );
}

#[test]
fn range_routing_and_receipts_do_not_render_dml_literals() {
    let record = wide_record();
    Record::restored_literal_bytes();
    metadata_pass(&record);
    assert_eq!(
        Record::restored_literal_bytes(),
        0,
        "range metadata checks rendered SQL payload"
    );
}

#[test]
fn archive_receiver_validates_changed_schemas_without_rendering_literals() {
    let record = wide_record();
    let shape = root_shape(&record).unwrap();
    let span = shape.span.as_ref().unwrap();
    let mut schema = None;
    record.extension().unwrap();
    assert_eq!(Record::restored_literal_bytes(), (2 << 20) + 3);
    for _ in 0..2 {
        crate::redo::distributed::validate_range_row(&record, shape.table, span, &mut schema)
            .unwrap();
    }
    assert!(crate::redo::distributed::validate_range_row(
        &record,
        shape.table + 1,
        span,
        &mut schema
    )
    .is_err());
    let mut different_table = record.clone();
    let M::Map(fields) = &mut different_table.value else {
        panic!("record")
    };
    let extension = &mut fields
        .iter_mut()
        .find(|(key, _)| matches!(key, M::String(name) if name == "_ticdc_rs"))
        .unwrap()
        .1;
    let mut changed: serde_json::Value = serde_json::from_str(extension.text().unwrap()).unwrap();
    changed["schema"]["id"] = (shape.table + 1).into();
    *extension = M::String(changed.to_string());
    let error = crate::redo::distributed::validate_range_row(
        &different_table,
        shape.table,
        span,
        &mut schema,
    )
    .unwrap_err();
    assert!(error.to_string().contains("belongs to another table"));
    assert_eq!(Record::restored_literal_bytes(), 0);
}

#[test]
fn row_identity_still_rejects_invalid_compact_bindings() {
    let original = wide_record();
    for case in [
        "duplicate",
        "outside",
        "missing-schema",
        "literal-present",
        "wrong-type",
        "wrong-flag",
    ] {
        let mut record = original.clone();
        if case == "wrong-type" || case == "wrong-flag" {
            fn field<'a>(value: &'a mut M, key: &str) -> &'a mut M {
                let M::Map(fields) = value else { panic!("map") };
                &mut fields
                    .iter_mut()
                    .find(|(k, _)| matches!(k,M::String(s)if s==key))
                    .unwrap()
                    .1
            }
            let row = field(&mut record.value, "row");
            if case == "wrong-flag" {
                let M::Array(columns) = field(row, "columns") else {
                    panic!("columns")
                };
                *field(&mut columns[1], "flag") = M::UInt(0);
            } else {
                let M::Array(columns) = field(field(row, "row"), "columns") else {
                    panic!("columns")
                };
                *field(&mut columns[1], "type") = M::UInt(8);
            }
        } else {
            let mut ext: serde_json::Value =
                serde_json::from_str(record.value.get("_ticdc_rs").text().unwrap()).unwrap();
            match case {
                "duplicate" => ext["literal_refs_v1"] = serde_json::json!([1, 1]),
                "outside" => ext["literal_refs_v1"] = serde_json::json!([usize::MAX]),
                "missing-schema" => ext["schema"] = serde_json::Value::Null,
                "literal-present" => ext["values"][1] = "X'00'".into(),
                _ => unreachable!(),
            }
            let M::Map(fields) = &mut record.value else {
                panic!("record")
            };
            fields
                .iter_mut()
                .find(|(k, _)| matches!(k,M::String(s)if s=="_ticdc_rs"))
                .unwrap()
                .1 = M::String(ext.to_string());
        }
        assert!(record.row_identity().is_err(), "{case}");
        assert!(record.extension().is_err(), "{case}");
    }
}

#[test]
#[ignore = "requires a retained native wide-row frame; performance evidence only"]
fn native_wide_row_metadata_profile() {
    let path = std::env::var("TICDC_REDO_IDENTITY_FRAME").unwrap();
    let mut file = File::open(path).unwrap();
    let start = Instant::now();
    let record = codec::read_frame(&mut file).unwrap().unwrap();
    let decode = start.elapsed();
    let start = Instant::now();
    Record::restored_literal_bytes();
    for _ in 0..3 {
        metadata_pass(&record);
    }
    let elapsed = start.elapsed();
    println!(
        "REDO_IDENTITY_PROFILE {}",
        serde_json::json!({"iterations":3,"decode_seconds":decode.as_secs_f64(),"metadata_seconds":elapsed.as_secs_f64(),"restored_literal_bytes":Record::restored_literal_bytes()})
    );
}
