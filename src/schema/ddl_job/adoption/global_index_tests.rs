    use super::*;
    #[test]
    fn native_global_adoption_requires_exact_index_scope() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/global-partition-index-cases.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let table =
                Table::from_value(&case["after_info"], "test", case["name"].as_str().unwrap())
                    .unwrap();
            let missing = HashSet::from(["global_v".to_owned()]);
            let query = case["alter"].as_str().unwrap();
            assert_eq!(matching(&table, query, &missing).unwrap(), ["global_v"]);
            let local = query.strip_suffix(" global").unwrap();
            assert!(matching(&table, local, &missing).is_err());
            assert_eq!(
                matching(
                    &table,
                    &format!("{local} /*T![global_index] GLOBAL */"),
                    &missing
                )
                .unwrap(),
                ["global_v"]
            );
        }
        let parsed = added("ALTER TABLE t ADD INDEX gb(b) GLOBAL, ADD INDEX local_b(b)").unwrap();
        assert!(parsed[0].global);
        assert!(!parsed[1].global);
        for query in [
            "ALTER TABLE t ADD INDEX `GLOBAL`(b)",
            "ALTER TABLE t ADD INDEX gb(b) WHERE b>'GLOBAL'",
        ] {
            assert!(!added(query).unwrap()[0].global);
        }
    }
