//! Original Go typed CSV cases start at their native rowcodec bytes. The
//! fixture retains original partial metadata and a separate catalog bridge;
//! synthetic table IDs and row keys are test setup, without SQL registration.
use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};

fn fixture() -> Vec<Value> {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/original-csv-typed-kv-go.json"
    ))
    .unwrap()
}

fn decoded(group: &Value) -> (Table, Vec<Value>) {
    assert_eq!(group["kind"], "row");
    assert_eq!(group["catalog_bridge_only"], true);
    assert_eq!(group["original_column_info_unchanged"], true);
    let raw = STANDARD.decode(group["row_v2"].as_str().unwrap()).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&raw)),
        group["row_v2_sha256"].as_str().unwrap()
    );
    let table = Table::from_value(
        &group["decode_table_info"],
        group["source_schema"].as_str().unwrap(),
        group["source_table"].as_str().unwrap(),
    )
    .unwrap();
    let mut key = table.prefix.clone();
    key.extend_from_slice(&[0x80, 0, 0, 0, 0, 0, 0, 1]);
    let values = table.wire_values(&key, &raw).unwrap();
    assert_eq!(
        values.len(),
        group["column_count"].as_u64().unwrap() as usize
    );
    (table, values)
}

#[test]
fn original_typed_columns_decode_go_kv_before_csv_conversion() {
    let fixture = fixture();
    let groups = fixture.iter().filter(|row| row["kind"] == "row");
    let mut checked = 0;
    for group in groups {
        let (table, values) = decoded(group);
        let config = Config {
            delimiter: "\t".into(),
            binary_encoding_method: group["binary_encoding_method"].as_str().unwrap().into(),
            ..Default::default()
        };
        config.validate().unwrap();
        let go_record =
            String::from_utf8(STANDARD.decode(group["value"].as_str().unwrap()).unwrap()).unwrap();
        let go_fields = go_record
            .strip_suffix('\n')
            .unwrap()
            .split('\t')
            .collect::<Vec<_>>();
        assert_eq!(go_fields.len(), 4 + values.len());
        for original in fixture
            .iter()
            .filter(|row| row["kind"] == "column" && row["group"] == group["group"])
        {
            let index = original["index"].as_u64().unwrap() as usize;
            let column = &table.columns[index];
            let actual = config
                .field(column, &values[index], column.metadata())
                .unwrap();
            // Every original fixture value lacks a literal tab/newline.
            // Use actual Go-produced scalar field bytes, including quoting,
            // rather than recomputing expected escaping with Rust code.
            if let Some(value) = original["expected"].as_str() {
                assert!(!value.contains(['\t', '\r', '\n']));
            }
            let expected = go_fields[4 + index].to_owned();
            assert_eq!(
                actual, expected,
                "group {} column {} ({}) decoded from native Go KV",
                group["group"], index, original["name"],
            );
            println!(
                "CSV_TYPED_NATIVE_FIELD {}",
                json!({"group":group["group"],"index":index,"name":original["name"],
                    "actual":actual,"expected":expected,"decoded_wire":values[index]})
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 44);
}

#[test]
fn original_row_groups_decode_go_kv_and_match_complete_csv_bytes() {
    let fixture = fixture();
    let mut checked = 0;
    for group in fixture.iter().filter(|row| row["kind"] == "row") {
        let (table, values) = decoded(group);
        let config = Config {
            delimiter: "\t".into(),
            include_commit_ts: true,
            binary_encoding_method: group["binary_encoding_method"].as_str().unwrap().into(),
            ..Default::default()
        };
        config.validate().unwrap();
        // The original conversion root intentionally supplies identical row
        // images in its U groups. This checks the same post-filter encoder
        // boundary, rather than an upstream no-op filter or TiKV subscription.
        let (after, before) = match group["operation"].as_str().unwrap() {
            "D" => (None, Some(values.as_slice())),
            "I" => (Some(values.as_slice()), None),
            "U" => (Some(values.as_slice()), Some(values.as_slice())),
            other => panic!("unexpected original operation {other}"),
        };
        let actual = config
            .row(
                &table,
                group["commit_ts"].as_u64().unwrap(),
                after,
                before,
                "\n",
            )
            .unwrap();
        assert_eq!(
            actual,
            STANDARD.decode(group["value"].as_str().unwrap()).unwrap(),
            "original typed row group {}",
            group["group"],
        );
        println!(
            "CSV_TYPED_NATIVE_ROW {}",
            json!({"group":group["group"],"operation":group["operation"],
                "column_count":values.len(),"value":STANDARD.encode(&actual)})
        );
        checked += 1;
    }
    assert_eq!(checked, 12);
}

#[test]
fn original_mounter_json_object_text_survives_csv_field_encoding() {
    let original: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/original-mounter-rows.json"
    ))
    .unwrap();
    let case = &original["TestAllTypes"];
    let table = Table::from_value(
        &case["table_info"],
        case["schema"].as_str().unwrap(),
        case["table"].as_str().unwrap(),
    )
    .unwrap();
    let assertion = case["assertions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["reader"] == "GetJSON")
        .unwrap();
    assert_eq!(assertion["expected"], assertion["actual"]);
    let index = assertion["column_index"].as_u64().unwrap() as usize;
    let column = &table.columns[index];
    assert_eq!(column.tp, 245);
    let expected = assertion["expected"]["value"].as_str().unwrap();
    assert!(expected.starts_with('{') && !expected.contains(['\t', '\r', '\n', '\\']));
    let hex = case["value"].as_str().unwrap();
    assert_eq!(hex.len() % 2, 0);
    let raw = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect::<Vec<_>>();
    let cells = crate::codec::decode_row(&raw).unwrap();
    let wire = Value::String(crate::json::binary_text(cells[&column.id].unwrap()).unwrap());
    let config = Config {
        quote: String::new(),
        delimiter: "\t".into(),
        ..Default::default()
    };
    config.validate().unwrap();
    let actual = config.field(column, &wire, column.metadata()).unwrap();
    assert_eq!(actual, expected, "original Go JSON object text in CSV");
    println!(
        "CSV_TYPED_JSON_OBJECT {}",
        json!({"column_index":index,"expected":expected,"actual":actual,"decoded_wire":wire})
    );
}
