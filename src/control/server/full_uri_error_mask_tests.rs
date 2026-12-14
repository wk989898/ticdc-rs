    use super::*;
    #[test]
    fn native_error_descriptions_mask_query_credentials_and_invalid_uris_with_go_results() {
        let input: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/full-uri-masking-native.json"
        ))
        .unwrap();
        assert_eq!(input["original_sensitive"].as_array().unwrap().len(), 17);
        assert_eq!(input["original_for_error"].as_array().unwrap().len(), 4);
        for key in ["original_sensitive", "original_for_error"] {
            for case in input[key].as_array().unwrap() {
                let raw = case["uri"].as_str().unwrap();
                let expected = case["masked"].as_str().unwrap();
                let description = format!("[CDC:ErrSinkURIInvalid] source failure at {raw}");
                assert_eq!(
                    mask_description_uri(&description, raw),
                    format!("[CDC:ErrSinkURIInvalid] source failure at {expected}")
                );
            }
        }
    }
