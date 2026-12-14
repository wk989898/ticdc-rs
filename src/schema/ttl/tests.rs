    use super::*;
    use serde_json::json;
    #[test]
    fn ttl_metadata_is_disabled_preserved_and_validated_without_reading_literals_as_comments() {
        let schema = json!({"ttl_info":{"column":{"O":"t`ime"},"interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":""}});
        let sql = options(&schema, 0).unwrap();
        assert!(sql.contains("`t``ime` + INTERVAL 1 DAY"));
        assert!(sql.contains("TTL_ENABLE='OFF'") && !sql.contains("TTL_JOB_INTERVAL"));
        assert_eq!(clauses(&sql).unwrap().len(), 2);
        let native: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/ddl-attributes-native.json"))
                .unwrap();
        for i in 1..=20 {
            assert_eq!(
                unit(i).unwrap(),
                native["units"][i as usize].as_str().unwrap()
            );
        }
        assert!(unit(0).is_err() && unit(21).is_err());
        assert!(options(&json!({"ttl_info":{"column":{"O":"t"},"interval_expr":"1; DROP TABLE t","interval_time_unit":5}}),0).is_err());
        assert!(options(&json!({}), 0).unwrap().is_empty());
        assert!(
            clauses("CREATE TABLE t(c VARCHAR(50) DEFAULT '/*T![ttl] TTL_ENABLE=ON */')")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn omitted_ttl_job_interval_matches_go_and_only_accepts_the_modern_default() {
        let mut schema = json!({"ttl_info":{"column":{"O":"t"},"interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":""}});
        let omitted = options(&schema, 0).unwrap();
        assert!(!omitted.contains("TTL_JOB_INTERVAL"));
        let native: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/ddl-attributes-native.json"))
                .unwrap();
        let go = native["queries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| {
                case["sql"]
                    .as_str()
                    .unwrap()
                    .starts_with("CREATE TABLE ttl_t1(")
            })
            .unwrap()["restored"]
            .as_str()
            .unwrap();
        assert_eq!(clauses(&omitted).unwrap(), clauses(go).unwrap());
        validate(&schema, "TiDB-v6.5.12", &omitted).unwrap();
        let modern = format!("{omitted} /*T![ttl] TTL_JOB_INTERVAL='1h' */");
        validate(&schema, "TiDB-v8.5.8", &modern).unwrap();
        assert!(validate(&schema, "TiDB-v8.5.8", &modern.replace("'1h'", "'2h'")).is_err());
        assert!(validate(
            &schema,
            "TiDB-v8.5.8",
            &format!("{modern} /*T![ttl] TTL_JOB_INTERVAL='1h' */")
        )
        .is_err());
        assert!(validate(&schema, "TiDB-v6.5.12", &omitted.replace("'OFF'", "'ON'")).is_err());
        schema["ttl_info"]["job_interval"] = json!("1h");
        assert!(options(&schema, 0)
            .unwrap()
            .contains("TTL_JOB_INTERVAL='1h'"));
        assert!(validate(&schema, "TiDB-v6.5.12", &omitted).is_err());
        validate(&schema, "TiDB-v8.5.8", &modern).unwrap();
        schema["ttl_info"]["job_interval"] = json!("7h");
        validate(&schema, "TiDB-v8.5.8", &options(&schema, 0).unwrap()).unwrap();
        assert!(validate(&schema, "TiDB-v8.5.8", &modern).is_err());
        assert!(validate(&json!({}), "TiDB-v8.5.8", &modern).is_err());
        schema["ttl_info"]["job_interval"] = json!("bad*/");
        assert!(options(&schema, 0).is_err());
    }
