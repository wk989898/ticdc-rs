use super::*;
use serde_json::json;

fn unhex(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    text.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[test]
fn native_go_bit_defaults_preserve_raw_strings() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/bit-ddl-redo-default-cases.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 6);
    let mut invalid_utf8 = 0;
    for case in cases {
        let bytes = unhex(case["origin_default_hex"].as_str().unwrap());
        let mut go_bytes = vec![255, 255, 0, 2];
        go_bytes.extend(unhex(case["msgpack_hex"].as_str().unwrap()));
        let go_record = Record::decode(&go_bytes).unwrap();
        let go_body = go_record.value.get("ddl").get("ddl");
        let go_columns = go_body.get("columns").array().unwrap();
        let go_value = go_columns[1].get("origin_default");
        assert_eq!(go_value.string_bytes().unwrap(), bytes);
        assert!(!matches!(go_value, M::Binary(_)));
        if std::str::from_utf8(&bytes).is_err() {
            invalid_utf8 += 1;
            assert!(matches!(go_value, M::RawString(_)));
            assert!(go_value.text().is_err());
        }
        // Re-encoding the original Go record keeps every native byte and tag.
        assert_eq!(go_record.encode().unwrap(), go_bytes);
        let event = &case["event"];
        let name = &case["table_name"];
        let mut schema = case["table_info"].clone();
        schema["db_name"] = name["Schema"].clone();
        schema["table_name"] = name["Table"].clone();
        let record = Record::ddl_with_partition(
            name["Schema"].as_str().unwrap(),
            name["Table"].as_str().unwrap(),
            name["TableID"].as_i64().unwrap(),
            event["finished_ts"].as_u64().unwrap(),
            event["type"].as_u64().unwrap(),
            event["query"].as_str().unwrap(),
            name["IsPartition"].as_bool().unwrap(),
            Extension {
                job: Some(json!({"start_ts":event["start_ts"]})),
                after: vec![schema],
                ..Default::default()
            },
        )
        .unwrap();
        let record = Record::decode(&record.encode().unwrap()).unwrap();
        let native = record.value.get("ddl");
        let body = native.get("ddl");
        for key in ["start-ts", "commit-ts", "query"] {
            assert_eq!(body.get(key), go_body.get(key), "{} {key}", case["name"]);
        }
        let columns = body.get("columns").array().unwrap();
        assert_eq!(columns.len(), go_columns.len());
        for (column, expected) in columns.iter().zip(go_columns) {
            for key in ["name", "type", "version", "origin_default"] {
                assert_eq!(column.get(key), expected.get(key), "{} {key}", case["name"]);
            }
        }
        assert_eq!(
            columns[1].get("origin_default").string_bytes().unwrap(),
            bytes
        );
        for key in ["db-name", "tbl-name", "tbl-id", "is-partition"] {
            assert_eq!(
                native.get("table-name").get(key),
                go_record.value.get("ddl").get("table-name").get(key)
            );
        }
    }
    assert_eq!(invalid_utf8, 3);
    // The byte-string variant does not let binary values masquerade as strings.
    assert!(M::Binary(vec![0xff]).string_bytes().is_err());
}
