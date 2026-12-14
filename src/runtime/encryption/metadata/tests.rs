use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::Value;

fn hex(value: &str) -> Vec<u8> {
    (0..value.len())
        .step_by(2)
        .map(|n| u8::from_str_radix(&value[n..n + 2], 16).unwrap())
        .collect()
}
fn number(value: &Value, field: &str) -> u64 {
    value[field].as_u64().unwrap_or(0)
}
fn bytes(value: &Value) -> Vec<u8> {
    STANDARD.decode(value.as_str().unwrap_or("")).unwrap()
}
fn expected_epoch(value: &Value) -> EncryptionEpoch {
    EncryptionEpoch {
        file_id: number(value, "file_id"),
        data_key_id: number(value, "data_key_id") as u32,
        created_at: number(value, "created_at"),
    }
}

#[test]
fn original_go_protobuf_metadata_preserves_values_presence_and_validation_order() {
    let fixture: Value = serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/original-encryption-meta-cases.json"
    )))
    .unwrap();
    assert_eq!(
        fixture["commit"],
        "07713a9579ca948514e5e208cb8aa81a2afc6790"
    );
    assert_eq!(fixture["original_test_inputs_unmodified"], true);
    let cases = fixture["observations"]["decode"].as_array().unwrap();
    assert_eq!(cases.len(), 25);
    for case in cases {
        let result = decode_encryption_meta(&hex(case["payload_hex"].as_str().unwrap()));
        if case["meta"].is_null() {
            let error = result.unwrap_err();
            assert_eq!(
                error.native_code().unwrap_or(""),
                case["code"].as_str().unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                error.to_string(),
                case["error"].as_str().unwrap(),
                "{}",
                case["name"]
            );
        } else {
            let value = &case["meta"];
            let master = &case["master_hex"];
            let actual = result.unwrap();
            let expected = EncryptionMeta {
                keyspace_id: number(value, "keyspace_id") as u32,
                current: expected_epoch(&value["current"]),
                master_key: MasterKey {
                    vendor: String::from_utf8(hex(master["vendor"].as_str().unwrap())).unwrap(),
                    cmek_id: String::from_utf8(hex(master["cmek_id"].as_str().unwrap())).unwrap(),
                    region: String::from_utf8(hex(master["region"].as_str().unwrap())).unwrap(),
                    endpoint: String::from_utf8(hex(master["endpoint"].as_str().unwrap())).unwrap(),
                    ciphertext: hex(master["ciphertext"].as_str().unwrap()),
                },
                data_keys: value["data_keys"]
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(id, key)| {
                        (
                            id.parse().unwrap(),
                            DataKey {
                                ciphertext: bytes(&key["ciphertext"]),
                            },
                        )
                    })
                    .collect(),
                history: value["history"]
                    .as_array()
                    .map_or_else(Vec::new, |rows| rows.iter().map(expected_epoch).collect()),
            };
            assert_eq!(actual, expected, "{}", case["name"]);
        }
    }
}
