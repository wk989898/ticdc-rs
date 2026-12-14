    use super::*;

    #[test]
    fn original_sink_parameter_mutation_preserves_all_four_config_uri_conflicts() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-sink-update-bootstrap-cases.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        let mut checked = 0;
        for row in fixture["observations"].as_array().unwrap() {
            if row["root"] != "TestApplyParameterBySinkURI" {
                continue;
            }
            assert_eq!(row["kind"], "apply");
            let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
            let mut value = row["input"].clone();
            let result = apply(&mut value, Some(&uri));
            assert_eq!(value, row["output"], "case {}", row["sequence"]);
            if row["error"] == "" {
                assert!(result.is_ok(), "{row}: {result:?}");
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.code, row["code"].as_str());
                assert!(error
                    .to_string()
                    .contains("incompatible configuration in sink uri"));
            }
            checked += 1;
        }
        assert_eq!(checked, 4);
    }
