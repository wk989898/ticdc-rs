    use super::*;
    #[test]
    fn native_tls_option_merge_and_validation() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../../tests/fixtures/kafka-tls-native.json"))
                .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 1644);
        for case in cases {
            let result = Spec::parse(case["uri"].as_str().unwrap(), Some(&case["config"]));
            assert_eq!(result.is_ok(), case["ok"].as_bool().unwrap(), "{case}");
            if let Ok(value) = result {
                assert_eq!(
                    serde_json::to_value(value.unwrap_or_default()).unwrap(),
                    case["value"],
                    "{case}"
                );
            }
        }
    }
