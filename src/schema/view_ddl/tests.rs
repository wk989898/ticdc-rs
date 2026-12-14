    use super::*;
    fn canonical(sql: &str) -> Result<Query> {
        super::canonical(sql, "utf8mb4", Columns::new())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_deep_union_views_parse_on_a_runtime_worker_stack() {
        tokio::spawn(async {
            let jobs: Vec<Value> = serde_json::from_str(include_str!(
                "../../../tests/fixtures/view-deep-union-jobs.json"
            ))
            .unwrap();
            assert_eq!(jobs.len(), 2);
            let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst"}]}})).unwrap();
            for job in &jobs {
                let ddl = prepare(job, 100).unwrap();
                assert!(ddl.query.contains("UNION ALL"));
                let packet = crate::debezium::ddl(
                    &ddl.table.db,
                    &ddl.table.name,
                    100,
                    21,
                    crate::schema_ddl::mq_query(&ddl),
                    Some(&job["binlog"]["TableInfo"]),
                    None,
                    &crate::debezium::Config::default(),
                    0,
                )
                .unwrap();
                assert!(packet.is_some());
                let projected = crate::schema_ddl::prepare_routed(job, 100, &rules).unwrap();
                assert!(projected.query.contains("`test_dst`."));
                assert!(!projected.query.contains("`test`."));
            }
            assert_eq!(ordered(&jobs).unwrap().len(), 2);
        })
        .await
        .unwrap();
    }

    #[test]
    fn real_stored_union_view_keeps_parenthesized_table_operands_and_routes() {
        let job: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/view-parenthesized-job.json"
        ))
        .unwrap();
        let stored = job["binlog"]["TableInfo"]["view"]["view_select"]
            .as_str()
            .unwrap();
        let unwrapped = stored
            .replace("(`test`.`MBR_POL_PERMS`)", "`test`.`MBR_POL_PERMS`")
            .replace("(`test`.`MBR_ENTRIES`)", "`test`.`MBR_ENTRIES`");
        assert_ne!(stored, unwrapped);
        assert_eq!(canonical(stored).unwrap(), canonical(&unwrapped).unwrap());
        let ddl = prepare(&job, 100).unwrap();
        assert!(ddl.query.contains("((`test`.`MBR_POL_PERMS`) JOIN"));
        assert!(ddl.query.contains("`test`.`MBR_POL_PERMS`.`ENTRY_ID_P1`"));
        assert!(ddl.query.contains("UNION ALL"));
        assert_eq!(ordered(std::slice::from_ref(&job)).unwrap().len(), 1);
        let native: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/debezium-primary-native.json"
        ))
        .unwrap();
        let native = native["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["label"] == "actual-parenthesized-union-view")
            .unwrap();
        let native_select = native["query"]
            .as_str()
            .unwrap()
            .split_once(" AS ")
            .unwrap()
            .1;
        assert_eq!(
            canonical(&qualify_select(stored).unwrap()).unwrap(),
            canonical(native_select).unwrap()
        );
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_r"}]}})).unwrap();
        let projected = crate::schema_ddl::prepare_routed(&job, 100, &rules).unwrap();
        assert!(projected.query.contains("`test_dst`.`MBR_POL_PERMS_r`"));
        assert!(projected.query.contains("`test_dst`.`MBR_ENTRIES_r`"));
        assert!(!projected.query.contains("`test`."));
        assert_eq!(projected.job, job);
    }
    #[test]
    fn real_cross_schema_jobs_use_stored_select_without_rebinding_to_the_view_database() {
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        for job in jobs {
            let ddl = prepare(&job, 100).unwrap();
            assert!(ddl.query.contains("`common_1`."));
            assert!(!ddl.query.contains("DEFINER="));
            assert!(canonical(
                job["binlog"]["TableInfo"]["view"]["view_select"]
                    .as_str()
                    .unwrap()
            )
            .is_ok());
        }
    }
    #[test]
    fn qualifiers_are_scoped_and_do_not_hide_predicate_or_join_drift() {
        assert_eq!(
            canonical("SELECT id AS id FROM source.users WHERE id>2").unwrap(),
            canonical("SELECT source.users.id AS id FROM source.users WHERE source.users.id>2")
                .unwrap()
        );
        let q = "SELECT a.id AS id FROM s.users a JOIN s.users b ON a.id=b.id WHERE a.id>2";
        assert_ne!(
            canonical(q).unwrap(),
            canonical(&q.replace("a.id>2", "b.id>2")).unwrap()
        );
        let q =
            "SELECT a.id AS id FROM s.users a WHERE EXISTS(SELECT 1 FROM s.users a WHERE a.id>2)";
        assert_ne!(
            canonical(q).unwrap(),
            canonical(&q.replace("a.id>2", "a.id>3")).unwrap()
        );
    }

    #[test]
    fn mysql_complete_join_wrappers_preserve_operands_aliases_and_predicates() {
        let source = "SELECT a.id AS id,b.v AS v FROM dst.a AS a JOIN extra.b AS b ON a.id=b.id";
        let mysql = "select a.id AS id,b.v AS v from (dst.a a join extra.b b on((a.id=b.id)))";
        assert_eq!(canonical(source).unwrap(), canonical(mysql).unwrap());
        assert_eq!(
            canonical("SELECT q.id AS id FROM (SELECT id AS id FROM s.a) AS q").unwrap(),
            canonical("SELECT q.id AS id FROM (SELECT id AS id FROM s.a) q").unwrap()
        );
        assert_ne!(
            canonical(source).unwrap(),
            canonical(&mysql.replace("a.id=b.id", "a.id=b.v")).unwrap()
        );
        let right =
            "SELECT a.id AS id FROM s.a a LEFT JOIN (s.b b JOIN s.c c ON b.id=c.id) ON a.id=b.id";
        let left =
            "SELECT a.id AS id FROM (s.a a LEFT JOIN s.b b ON a.id=b.id) JOIN s.c c ON b.id=c.id";
        assert_ne!(canonical(right).unwrap(), canonical(left).unwrap());
        assert_ne!(
            canonical("SELECT a.id AS id FROM (s.a a JOIN s.b b ON a.id=b.id) AS q").unwrap(),
            canonical("SELECT a.id AS id FROM s.a a JOIN s.b b ON a.id=b.id").unwrap()
        );
    }

    #[test]
    fn explicit_options_and_current_user_survive_metadata_projection() {
        let mut jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        let job = &mut jobs[1];
        job["query"] = serde_json::json!("CREATE OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER VIEW unused AS SELECT 1 WITH LOCAL CHECK OPTION");
        let view = &mut job["binlog"]["TableInfo"]["view"];
        view["view_algorithm"] = serde_json::json!(1);
        view["view_security"] = serde_json::json!(1);
        view["view_checkoption"] = serde_json::json!(0);
        let query = query(job).unwrap();
        assert!(query.starts_with("CREATE OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER VIEW `common`.`v`"));
        assert!(query.contains("FROM `common_1`.`users`"));
        assert!(query.ends_with("WITH LOCAL CHECK OPTION"));
        let snapshot = baseline("common", job["binlog"]["TableInfo"].clone()).unwrap();
        assert!(super::query(&snapshot)
            .unwrap()
            .ends_with("WITH LOCAL CHECK OPTION"));
    }

    #[test]
    fn literal_charset_canonicalization_preserves_charset_sensitive_differences() {
        assert_eq!(
            canonical(r"SELECT _utf8mb4'quote''s\\tail' AS v").unwrap(),
            canonical(r"SELECT 'quote\'s\\tail' AS v").unwrap()
        );
        assert_ne!(
            canonical("SELECT CHARSET(_latin1'a') AS v").unwrap(),
            canonical("SELECT CHARSET('a') AS v").unwrap()
        );
        assert_ne!(
            canonical("SELECT _binary'a' AS v").unwrap(),
            canonical("SELECT 'a' AS v").unwrap()
        );
    }
