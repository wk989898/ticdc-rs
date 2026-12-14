use super::*;

// pkg/sink/codec/common/helper_test.go::TestSanitizeName: all four assertions.
#[test]
fn original_sanitize_name() {
    assert_eq!(
        sanitize("normalColumnName123", false),
        "normalColumnName123"
    );
    assert_eq!(
        sanitize("1ColumnNameStartWithNumber", false),
        "_1ColumnNameStartWithNumber"
    );
    assert_eq!(sanitize("A.B", false), "A_B");
    assert_eq!(sanitize("columnNameWith中文", false), "columnNameWith__");
}

// pkg/sink/codec/debezium/helper_test.go::TestGetSchemaTopicName.
#[test]
fn original_get_schema_topic_name() {
    let table = Table::absent("1A.B", "columnNameWith中文");
    assert_eq!(
        topic_name(&table, &Config::default()),
        "default._1A_B.columnNameWith__"
    );
}

// Supplemental boundary corpus, emitted by the pinned Go production helpers.
#[test]
fn actual_go_name_and_topic_corpus() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-topic-names-native.json"
    ))
    .unwrap();
    let rows = fixture.as_array().unwrap();
    assert_eq!(rows.len(), 442);
    for (i, row) in rows.iter().enumerate() {
        let cfg = Config {
            cluster_id: row["namespace"].as_str().unwrap().into(),
            ..Default::default()
        };
        let table = Table::absent(
            row["schema"].as_str().unwrap(),
            row["table"].as_str().unwrap(),
        );
        assert_eq!(
            topic_name(&table, &cfg),
            row["qualified"].as_str().unwrap(),
            "qualified row {i}"
        );
        if i < 441 {
            let input = row[["namespace", "schema", "table"][i % 3]]
                .as_str()
                .unwrap();
            assert_eq!(
                sanitize(input, false),
                row["name"].as_str().unwrap(),
                "name row {i}"
            );
            assert_eq!(
                sanitize(input, true),
                row["topic"].as_str().unwrap(),
                "topic row {i}"
            );
        }
    }
}

#[test]
fn sanitized_names_reach_key_value_and_envelope_schemas() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/debezium-native.json")).unwrap();
    let case = &fixture["cases"][0];
    let table = Table::from_value(&case["table_info"], "schema-name", "topic-name").unwrap();
    let text = case["raw"].as_str().unwrap();
    let raw = (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect::<Vec<_>>();
    let mut key = table.prefix.clone();
    key.extend((1u64 ^ (1 << 63)).to_be_bytes());
    let values = table.wire_values(&key, &raw).unwrap();
    let cfg = Config {
        cluster_id: "cluster-id".into(),
        ..Default::default()
    };
    let packet = row_values(
        &table,
        470232271403876354,
        Some(&values),
        None,
        &cfg,
        None,
        0,
    )
    .unwrap();
    let key: Value = serde_json::from_slice(&packet.key).unwrap();
    let value: Value = serde_json::from_slice(&packet.value).unwrap();
    assert_eq!(
        key["schema"]["name"],
        "cluster_id.schema_name.topic_name.Key"
    );
    assert_eq!(
        value["schema"]["name"],
        "cluster_id.schema_name.topic_name.Envelope"
    );
    let row_fields = value["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|field| matches!(field["field"].as_str(), Some("before" | "after")))
        .collect::<Vec<_>>();
    assert_eq!(row_fields.len(), 2);
    for field in row_fields {
        assert_eq!(field["name"], "cluster_id.schema_name.topic_name.Value");
    }
    assert_eq!(value["payload"]["source"]["name"], "cluster-id");
    assert_eq!(value["payload"]["source"]["db"], "schema-name");
    assert_eq!(value["payload"]["source"]["table"], "topic-name");
}
