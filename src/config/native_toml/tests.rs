    use super::*;
    #[test]
    fn paused_cli_overlay_retains_omitted_nested_values_and_replaces_explicit_ones() {
        let old = replica("memory-quota=8388608\n[filter]\nrules=['app.*']\n[scheduler]\nenable-table-across-nodes=true\nregion-threshold=20\nregion-count-per-span=10\n").unwrap();
        let next = update("enable-sync-point=true\nsync-point-interval='30.5s'\n[scheduler]\nregion-threshold=2\n", &old).unwrap();
        assert_eq!(next["filter"], old["filter"]);
        assert_eq!(next["memory_quota"], 8388608);
        assert_eq!(next["scheduler"]["enable_table_across_nodes"], true);
        assert_eq!(next["scheduler"]["region_threshold"], 2);
        assert_eq!(next["scheduler"]["region_count_per_span"], 10);
        assert_eq!(next["sync_point_interval"], 30_500_000_000u64);
        assert_eq!(
            update("enable-sync-point=false", &next).unwrap()["enable_sync_point"],
            false
        );
    }
    #[test]
    fn upstream_toml_decoding_and_api_projection() {
        let cases: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/replica-toml-native.json"))
                .unwrap();
        for case in cases.as_array().unwrap() {
            let result = replica(case["toml"].as_str().unwrap());
            if let Some(value) = case.get("value") {
                assert_eq!(result.unwrap(), *value, "{}", case["toml"]);
            } else {
                assert!(result.is_err(), "{}", case["toml"]);
            }
        }
    }

    #[test]
    fn creation_pause_is_typed_and_never_persisted_in_replica_config() {
        let (config, paused) = create_options("pause = true\n[filter]\nrules = ['app.*']").unwrap();
        assert!(paused);
        assert!(config.get("pause").is_none());
        assert!(!create_options("").unwrap().1);
        assert!(!create_options("pause = false").unwrap().1);
        assert!(create_options("pause = 'true'").is_err());
        assert!(update("pause = true", &config).is_err());
    }
