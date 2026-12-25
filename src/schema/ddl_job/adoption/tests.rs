    use super::*;
    use serde_json::json;
    #[test]
    fn a_tracked_anonymous_job_cannot_be_imported_as_an_older_same_column_index() {
        let query = "ALTER TABLE test.items ADD INDEX(v)";
        let owned = normalized(&format!("/*ticdc-rs:feed*/ {query}")).unwrap();
        assert!(tracked(&[(Some(7), owned.clone())], 7, query).unwrap());
        assert!(!tracked(&[(Some(7), owned.clone())], 8, query).unwrap());
        assert!(tracked(&[(None, owned.clone())], 7, query).unwrap());
        assert!(!tracked(&[(None, owned)], 7, "ALTER TABLE test.items ADD INDEX(id)").unwrap());
        assert!(!tracked(&[], 7, query).unwrap());
    }
    #[test]
    fn running_queue_uses_admin_before_tidb_8_5() {
        for version in [
            "5.7.25-TiDB-v6.5.12",
            "5.7.25-TiDB-v8.4.9",
            "5.7.25-TiDB-v8.5.0-alpha",
            "5.7.25-TiDB-None",
        ] {
            assert!(legacy(version), "{version}");
        }
        for version in [
            "5.7.25-TiDB-v8.5.0",
            "5.7.25-TiDB-v8.5.8",
            "8.0.11-TiDB-v9.0.0-alpha",
        ] {
            assert!(!legacy(version), "{version}");
        }
    }
    fn table() -> Table {
        let job: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["index_info"] = json!([{"id":9,"idx_name":{"O":"idx_v","L":"idx_v"},"idx_cols":[{"name":{"O":"v","L":"v"},"offset":1,"length":-1}],"state":5,"is_unique":false,"is_primary":false,"tp":1}]);
        Table::from_value(&schema, "test", "items").unwrap()
    }
    #[test]
    fn unrelated_invisible_indexes_do_not_hide_an_external_job() {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        let mut seed = schema["index_info"][0].clone();
        seed["id"] = 8.into();
        seed["idx_name"] = json!({"O":"seed","L":"seed"});
        seed["is_invisible"] = true.into();
        schema["index_info"].as_array_mut().unwrap().push(seed);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        assert_eq!(
            matching(
                &table,
                "ALTER TABLE test.items ADD INDEX idx_v(v)",
                &HashSet::from(["idx_v".to_owned()])
            )
            .unwrap(),
            ["idx_v"]
        );
    }
    #[test]
    fn index_visibility_is_semantic_and_is_scoped_to_each_operation() {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        schema["index_info"][0]["is_invisible"] = true.into();
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let wanted = HashSet::from(["idx_v".to_owned()]);
        for query in [
            "ALTER TABLE test.items ADD INDEX idx_v(v) INVISIBLE",
            "CREATE INDEX idx_v ON test.items(v) INVISIBLE",
            "ALTER TABLE test.items ADD INDEX idx_v(v) /*!80000 INVISIBLE */",
            "ALTER TABLE test.items ADD INDEX idx_v(v) /*T! INVISIBLE */",
            "ALTER TABLE test.items ADD INDEX idx_v(v) INVISIBLE, ALGORITHM=INPLACE, LOCK=NONE",
        ] {
            assert_eq!(
                matching(&table, query, &wanted).unwrap(),
                ["idx_v"],
                "{query}"
            );
        }
        for query in [
            "ALTER TABLE test.items ADD INDEX idx_v(v)",
            "ALTER TABLE test.items ADD INDEX idx_v(v) VISIBLE",
            "ALTER TABLE test.items ADD INDEX idx_v(v) COMMENT 'INVISIBLE'",
            "ALTER TABLE test.items ADD INDEX idx_v(v), ADD COLUMN c INT INVISIBLE",
        ] {
            assert!(matching(&table, query, &wanted).is_err(), "{query}");
        }
        let indexes = added("ALTER TABLE t ADD KEY a(v) INVISIBLE, ADD KEY b(v) VISIBLE").unwrap();
        assert!(indexes[0].invisible);
        assert!(!indexes[1].invisible);
        assert!(
            !added("ALTER TABLE t ADD KEY `INVISIBLE`(v) COMMENT 'INVISIBLE'").unwrap()[0]
                .invisible
        );
    }
    #[test]
    fn prefix_unique_and_hidden_expression_definitions_use_source_metadata() {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        schema["index_info"][0]["idx_cols"][0]["length"] = 3.into();
        schema["index_info"][0]["is_unique"] = true.into();
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let wanted = HashSet::from(["idx_v".to_owned()]);
        assert_eq!(
            matching(
                &table,
                "ALTER TABLE items ADD UNIQUE KEY idx_v(v(3))",
                &wanted
            )
            .unwrap(),
            ["idx_v"]
        );
        assert!(matching(&table, "ALTER TABLE items ADD KEY idx_v(v(3))", &wanted).is_err());
        assert!(matching(
            &table,
            "ALTER TABLE items ADD UNIQUE KEY idx_v(v(4))",
            &wanted
        )
        .is_err());
        schema["index_info"][0]["is_unique"] = false.into();
        schema["index_info"][0]["idx_cols"][0] =
            json!({"name":{"O":"_V$_idx_v_0","L":"_v$_idx_v_0"},"offset":2,"length":-1});
        let mut hidden = schema["cols"][1].clone();
        hidden["id"] = 99.into();
        hidden["offset"] = 2.into();
        hidden["name"] = json!({"O":"_V$_idx_v_0","L":"_v$_idx_v_0"});
        hidden["hidden"] = true.into();
        hidden["generated_expr_string"] = "lower(`v`)".into();
        schema["cols"].as_array_mut().unwrap().push(hidden);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        assert_eq!(
            matching(&table, "CREATE INDEX idx_v ON items ((LOWER(v)))", &wanted).unwrap(),
            ["idx_v"]
        );
        assert!(matching(&table, "CREATE INDEX idx_v ON items ((UPPER(v)))", &wanted).is_err());
        assert!(!added("ALTER TABLE t ADD KEY a(v) /* !80000 INVISIBLE */").unwrap()[0].invisible);
    }
    #[test]
    fn partial_predicates_survive_snapshot_alter_and_external_job_matching() {
        for field in ["condition_expr_string", "partial_condition_expr_string"] {
            check_partial_predicates(field);
        }
    }

    fn check_partial_predicates(field: &str) {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        schema["index_info"][0][field] = "`id` > 100".into();
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let wanted = HashSet::from(["idx_v".to_owned()]);
        for query in [
            "ALTER TABLE items ADD INDEX idx_v(v) WHERE id>100",
            "CREATE INDEX idx_v ON items(v) WHERE (id>100)",
            "ALTER TABLE items ADD INDEX idx_v(v) WHERE id>100, ALGORITHM=INPLACE",
        ] {
            assert_eq!(
                matching(&table, query, &wanted).unwrap(),
                ["idx_v"],
                "{query}"
            );
        }
        for query in [
            "ALTER TABLE items ADD INDEX idx_v(v)",
            "ALTER TABLE items ADD INDEX idx_v(v) WHERE id>=100",
        ] {
            assert!(matching(&table, query, &wanted).is_err(), "{query}");
        }
        let create = table.create_sql(0).unwrap();
        assert_eq!(
            crate::expression::index_predicates(&create).unwrap()["idx_v"],
            crate::expression::parse("id>100").unwrap()
        );
        let mut before = schema.clone();
        before["index_info"] = json!([]);
        let before = Table::from_value(&before, "test", "items").unwrap();
        assert_eq!(
            matching(&table, &before.alter_sql(&table, 0, &[]).unwrap(), &wanted).unwrap(),
            ["idx_v"]
        );
        let indexes = added("ALTER TABLE items ADD INDEX a(v) WHERE id>100, ADD INDEX b(v) INVISIBLE WHERE v<>'INVISIBLE'").unwrap();
        assert!(!indexes[0].invisible);
        assert!(indexes[1].invisible);
        assert_eq!(
            indexes[0].predicate,
            Some(crate::expression::parse("id>100").unwrap())
        );
        assert_eq!(
            indexes[1].predicate,
            Some(crate::expression::parse("v<>'INVISIBLE'").unwrap())
        );
    }
    #[test]
    fn truncated_partial_index_sql_cannot_be_admitted_as_an_unconditional_index() {
        assert!(added("ALTER TABLE items ADD INDEX idx_v(v) WHERE").is_err());
        assert!(added("ALTER TABLE items ADD INDEX idx_v(v) WHERE;").is_err());
        assert!(added("ALTER TABLE items ADD INDEX idx_v(v) WHERE id>").is_err());
    }
    #[test]
    fn external_job_must_identify_the_missing_source_index_definition() {
        let table = table();
        let missing = HashSet::from(["idx_v".to_owned()]);
        assert_eq!(
            matching(
                &table,
                "/* old producer */ ALTER TABLE test.items ADD KEY `IDX_V` (`V`)",
                &missing
            )
            .unwrap(),
            ["idx_v"]
        );
        assert_eq!(
            matching(&table, "ALTER TABLE test.items ADD INDEX(v)", &missing).unwrap(),
            ["idx_v"]
        );
        for query in [
            "ALTER TABLE test.items ADD UNIQUE INDEX idx_v(v)",
            "ALTER TABLE test.items ADD INDEX other(v)",
            "ALTER TABLE test.items ADD INDEX idx_v(id)",
            "ALTER TABLE test.items ADD INDEX idx_v(v(3))",
            "ALTER TABLE test.items ADD INDEX idx_v(v), ADD COLUMN other INT",
        ] {
            assert!(matching(&table, query, &missing).is_err(), "{query}");
        }
        assert!(matching(
            &table,
            "ALTER TABLE test.items ADD INDEX idx_v(v)",
            &HashSet::new()
        )
        .is_err());
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let mut duplicate = schema["index_info"][0].clone();
        duplicate["id"] = 10.into();
        duplicate["idx_name"] = json!({"O":"second","L":"second"});
        schema["index_info"].as_array_mut().unwrap().push(duplicate);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        assert!(matching(
            &table,
            "ALTER TABLE test.items ADD INDEX(v)",
            &HashSet::from(["idx_v".to_owned(), "second".to_owned()])
        )
        .is_err());
    }
    #[test]
    fn index_expression_identity_preserves_literals_and_normalizes_identifiers() {
        let a = added("ALTER TABLE t ADD KEY idx ((LOWER(`V`)))").unwrap();
        let b = added("ALTER TABLE t ADD INDEX idx ((lower(v)))").unwrap();
        assert_eq!(a, b);
        assert_ne!(
            added("CREATE INDEX idx ON t ((concat(v,'A')))").unwrap(),
            added("CREATE INDEX idx ON t ((concat(v,'a')))").unwrap()
        );
    }
