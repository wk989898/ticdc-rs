    use super::*;

    #[test]
    fn pinned_go_topic_codec_table_preflight() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/pinned-topic-dispatch.json"))
                .unwrap();
        let cases = fixture["codec_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 26);
        for case in cases {
            let expression = case["expression"].as_str().unwrap();
            let avro = case["avro"].as_bool().unwrap();
            let config: Config = serde_json::from_value(serde_json::json!({
                "sink": {"dispatchers": [{"matcher": ["unselected.*"], "topic": expression}]}
            }))
            .unwrap();
            for scheme in ["kafka", "kafka+ssl"] {
                let result = verify(
                    &config,
                    scheme,
                    "events",
                    if avro { "avro" } else { "open-protocol" },
                    &[],
                );
                if case["error"] == true {
                    let error = result.unwrap_err();
                    assert_eq!(error.stage, "router", "{case}");
                    assert_eq!(error.code, "ErrKafkaInvalidConfig", "{case}");
                    let expected = case["message"].as_str().unwrap();
                    assert_eq!(error.to_string(), expected, "{scheme}: {case}");
                } else {
                    result.unwrap();
                }
            }
        }
    }
