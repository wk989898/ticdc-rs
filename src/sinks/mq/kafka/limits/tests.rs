    use super::*;
    #[test]
    fn pinned_go_topic_broker_fallback_and_overhead_boundaries() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/kafka-limits-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 160);
        for case in cases.as_array().unwrap() {
            let raw = if case["exists"] == true && case["topic"] != "" {
                case["topic"].as_str().unwrap()
            } else {
                case["broker"].as_str().unwrap()
            };
            let result = adjusted(case["requested"].as_u64().unwrap() as usize, raw);
            assert_eq!(result.is_err(), case["error"] == true, "{case}");
            if let Ok(effective) = result {
                assert_eq!(
                    effective as u64,
                    case["effective"].as_u64().unwrap(),
                    "{case}"
                );
            }
        }
        for value in ["0", "128", "-1", "9223372036854775808"] {
            assert!(adjusted(1024, value).is_err());
        }
    }
