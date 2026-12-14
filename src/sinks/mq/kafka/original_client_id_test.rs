use crate::kafka::client_id::Identity;
use serde_json::Value;

#[test]
fn original_client_id_table_matches_pinned_go_root() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-kafka-client-id-table.json"
    ))
    .unwrap();
    let rows = fixture["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 5);
    for (index, row) in rows.iter().enumerate() {
        let identity = Identity {
            keyspace: "default".into(),
            name: row["name"].as_str().unwrap().into(),
        };
        let actual = identity.resolve(
            row["capture"].as_str().unwrap(),
            row["configured_id"].as_str().unwrap(),
        );
        println!(
            "ORIGINAL_KAFKA_CLIENT_ID {}",
            serde_json::json!({
                "index": index,
                "input": row,
                "actual_error": actual.is_err(),
                "actual_id": actual.as_ref().ok(),
            })
        );
        if row["error"].as_bool().unwrap() {
            assert!(actual.is_err(), "{row}");
        } else {
            assert!(actual.is_ok(), "{row}: {actual:?}");
            assert_eq!(actual.unwrap(), row["expected"].as_str().unwrap(), "{row}");
        }
    }
}
