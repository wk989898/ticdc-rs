    use super::*;
    use serde_json::Value;

    fn cases() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/full-uri-masking-native.json"
        ))
        .unwrap()
    }

    #[test]
    fn pinned_go_uri_strings_and_masks_cover_complete_1849_case_corpus() {
        let input = cases();
        assert_eq!(
            input["lower_ascii_mappings"],
            serde_json::json!([{"from":"İ","to":"i"},{"from":"K","to":"k"}])
        );
        let corpus = input["corpus"].as_array().unwrap();
        assert_eq!(corpus.len(), 1849);
        let mut counts = [0; 2];
        for case in corpus {
            let raw = case["uri"].as_str().unwrap();
            let valid = case["valid"].as_bool().unwrap();
            let parsed = Uri::parse(raw);
            assert_eq!(parsed.is_ok(), valid, "{}", case["name"]);
            counts[usize::from(valid)] += 1;
            if let Ok(uri) = parsed {
                assert_eq!(uri.string(), case["string"], "{}", case["name"]);
                assert_eq!(uri.redacted(), case["redacted"], "{}", case["name"]);
            }
            let sink = mask_sink(raw);
            assert_eq!(sink.is_ok(), valid, "{}", case["name"]);
            if let Ok(masked) = sink {
                assert_eq!(masked, case["sink"], "{}", case["name"]);
            }
            assert_eq!(mask_sensitive(raw), case["sensitive"], "{}", case["name"]);
            assert_eq!(
                mask_sensitive_for_error(raw),
                case["for_error"],
                "{}",
                case["name"]
            );
        }
        assert!(counts.into_iter().all(|count| count > 0));
    }

    #[test]
    fn pinned_go_mask_sensitive_data_in_uri_exact_original_cases() {
        let input = cases();
        let cases = input["original_sensitive"].as_array().unwrap();
        assert_eq!(cases.len(), 17);
        for case in cases {
            assert_eq!(
                mask_sensitive(case["uri"].as_str().unwrap()),
                case["masked"]
            );
        }
    }

    #[test]
    fn pinned_go_mask_sensitive_data_for_error_exact_original_cases() {
        let input = cases();
        let cases = input["original_for_error"].as_array().unwrap();
        assert_eq!(cases.len(), 4);
        for case in cases {
            assert_eq!(
                mask_sensitive_for_error(case["uri"].as_str().unwrap()),
                case["masked"]
            );
        }
    }
