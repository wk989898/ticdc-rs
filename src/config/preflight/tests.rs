    use super::*;
    #[test]
    fn actual_v858_catalog_and_native_filter_responses_match() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/preflight-catalog.json")).unwrap();
        let db = fixture["schema"].as_str().unwrap();
        let raw = fixture["tables"].as_array().unwrap();
        assert_eq!(raw.len(), 18);
        for case in fixture["cases"].as_array().unwrap() {
            let request: Request = serde_json::from_value(case["request"].clone()).unwrap();
            let filter = request.filter().unwrap();
            let mut result = Tables::default();
            if filter.matches_schema(db) {
                append_batch(&mut result, db, raw, &filter).unwrap();
            }
            result.all_tables.sort();
            result.eligible_tables.sort();
            result.ineligible_tables.sort();
            assert_eq!(
                serde_json::to_value(result).unwrap(),
                case["response"],
                "{}",
                case["request"]
            );
        }
    }
    #[test]
    fn empty_effective_catalog_filters_do_not_relax_worker_validation() {
        let request: Request = serde_json::from_value(
            serde_json::json!({"replica_config":{"filter":{"rules":["# empty"]}}}),
        )
        .unwrap();
        assert!(!request.filter().unwrap().matches_schema("anything"));
        assert!(filter::Spec {
            rules: vec!["# empty".into()],
            case_sensitive: true
        }
        .compile()
        .is_err());
    }
