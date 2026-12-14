    use super::*;
    use serde_json::json;
    #[test]
    fn all_native_action_bytes_and_config_errors() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/event-filter-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["checks"].as_array().unwrap().len(), 10500);
        for check in fixture["checks"].as_array().unwrap() {
            let spec = Spec {
                event_filters: vec![Rule {
                    matcher: vec!["d.t".into()],
                    ignore_event: vec![check["event"].as_str().unwrap().into()],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let result = spec.compile();
            if check.get("config_error").is_some() {
                assert!(result.is_err(), "{check}");
                continue;
            }
            let engine = result.unwrap();
            let ignored = engine.ddl(
                "d",
                "t",
                &json!({"type":check["kind"],"start_ts":101,"query":"ALTER TABLE t COMMENT='x'"}),
            );
            if check.get("error").is_some() {
                assert!(ignored.is_err(), "{check}");
            } else {
                assert_eq!(
                    ignored.unwrap(),
                    check["ignored"].as_bool().unwrap(),
                    "{check}"
                );
            }
        }
    }
    #[test]
    fn rule_scope_query_txn_and_expression_case() {
        let spec = Spec {
            ignore_txn_start_ts: vec![7],
            event_filters: vec![Rule {
                matcher: vec!["D.T*".into(), "!D.T2".into()],
                ignore_event: vec!["update".into()],
                ignore_sql: vec!["^alter.*comment".into()],
                ignore_insert_value_expr: "id=2".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let engine = spec.compile().unwrap();
        let mut table = Table::absent("d", "t1");
        assert!(engine.type_ignored(&table, "update"));
        assert!(!engine.type_ignored(&table, "insert"));
        assert!(engine.expressions(&table, "insert", false).is_empty());
        table.db = "D".into();
        table.name = "T1".into();
        assert_eq!(engine.expressions(&table, "insert", false), vec!["id=2"]);
        assert!(engine
            .ddl(
                "d",
                "t1",
                &json!({"type":17,"query":"ALTER TABLE t COMMENT='z'"})
            )
            .unwrap());
        assert!(!engine
            .ddl(
                "d",
                "t2",
                &json!({"type":17,"query":"ALTER TABLE t COMMENT='z'"})
            )
            .unwrap());
        assert!(engine
            .ddl("other", "table", &json!({"type":3,"start_ts":7}))
            .unwrap());
        assert!(!engine
            .ddl(
                "d",
                "t1",
                &json!({"type":255,"query":"ALTER TABLE t COMMENT='z'"})
            )
            .unwrap());
    }
