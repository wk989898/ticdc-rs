    use super::*;
    #[test]
    fn legacy_loader_matches_native_completion_identity_and_checkpoint_getters() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/legacy-adoption-native.json"
        ))
        .unwrap();
        let rows = fixture["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 43);
        let scheduler: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/legacy-scheduler-native.json"
        ))
        .unwrap();
        let saved = scheduler["cases"].as_array().unwrap();
        assert_eq!(saved.len(), 2);
        let mut completed = 0;
        for row in rows.iter().chain(saved) {
            let result = load(
                &row["info"],
                &row["status"],
                row["key"].as_str().unwrap(),
                crate::native_create::Gid { low: 23, high: 19 },
            );
            if row.get("info_error").is_some()
                || row.get("status_error").is_some()
                || row.get("native_panic").is_some()
            {
                assert!(result.is_err(), "{}", row["name"]);
                continue;
            }
            let got = result.unwrap_or_else(|error| panic!("{}: {error:#}", row["name"]));
            assert_eq!(got.replica, row["api_replica"], "{}", row["name"]);
            assert_eq!(got.start_ts, row["start_ts"].as_u64().unwrap());
            assert_eq!(got.checkpoint_ts, row["checkpoint_ts"].as_u64().unwrap());
            assert_eq!(got.lookup_identity_used, row["lookup_identity_used"]);
            let id = &row["completed_info"]["id"];
            assert_eq!(got.name, id["display"]["name"]);
            assert_eq!(got.keyspace, id["display"]["keyspace"]);
            assert_eq!(got.gid.low, id["id"]["low"].as_u64().unwrap());
            assert_eq!(got.gid.high, id["id"]["high"].as_u64().unwrap());
            completed += 1;
        }
        assert_eq!(completed, 39);
    }
