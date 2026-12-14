    use super::*;
    use serde_json::{json, Value as J};

    fn ddl(schema: &J, query: &str) -> Ddl {
        Ddl {
            ts: 100,
            job: json!({"type":5,"binlog":{"TableInfo":schema}}),
            target_job: None,
            table: crate::codec::Table::from_value_mode(schema, "test", "t", true).unwrap(),
            query: query.into(),
            sql_mode: 0,
            renamed_from: None,
        }
    }

    #[test]
    fn origin_defaults_match_pinned_native_go_including_dst() {
        let samples: J =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-timestamp-native.json"))
                .unwrap();
        for sample in samples.as_array().unwrap() {
            let query = sample["query"].as_str().unwrap();
            let event = ddl(&sample["schema"], query);
            assert_eq!(
                origin(
                    &event,
                    zone(sample["zone"].as_str().unwrap().trim_matches('"')).unwrap()
                ),
                sample["timestamp"].as_str().map(str::to_owned),
                "{sample}"
            );
        }
    }

    #[test]
    fn named_zone_projects_only_timestamp_literals_and_keeps_raw_sql() {
        let samples: J =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-timestamp-native.json"))
                .unwrap();
        let mut schema = samples[1]["schema"].clone();
        schema["cols"][0]["default"] = json!("2001-09-09 01:46:40.123456");
        let mut other = schema["cols"][0].clone();
        other["id"] = json!(2);
        other["name"] = json!({"O":"d","L":"d"});
        other["type"]["Tp"] = json!(12);
        schema["cols"].as_array_mut().unwrap().push(other);
        let query="ALTER TABLE `库`.`t`\n ADD COLUMN `c` TIMESTAMP(6) DEFAULT '2001-09-09 01:46:40.123456' COMMENT 'leave \\\\ untouched',\n ADD COLUMN `d` DATETIME(6) DEFAULT '2001-09-09 01:46:40.123456'";
        let event = ddl(&schema, query);
        let local = project_in_zone(&event, zone("Asia/Shanghai").unwrap()).unwrap();
        assert_eq!(
            local.query,
            query.replacen(
                "'2001-09-09 01:46:40.123456'",
                "'2001-09-09 09:46:40.123456'",
                1
            )
        );
        assert_eq!(event.query, query);
        assert_eq!(local.table.fingerprint, event.table.fingerprint);
        let query="CREATE TABLE t(c TIMESTAMP(6) DEFAULT '2001-09-09 01:46:40.123456',id INT) PARTITION BY HASH(id) PARTITIONS 2";
        let event = ddl(&schema, query);
        assert_eq!(
            project_in_zone(&event, zone("Asia/Shanghai").unwrap())
                .unwrap()
                .query,
            query.replacen("01:46:40", "09:46:40", 1)
        );
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn pinned_go_match_failpoint_value_preserves_all_eight_inputs() {
        let query = "ALTER TABLE t ADD COLUMN c2 int";
        let name = format!("original-match-value-{}", uuid::Uuid::new_v4());
        let full_name = format!("ticdc-rs/sql/{name}");
        assert!(!injected(&name, query).await);
        let cases = [
            // Go nil is represented by the native return() no-payload sentinel.
            ("nil", "return()", json!({}), true),
            ("bool-true", "return(true)", json!(true), true),
            ("bool-false", "return(false)", json!(false), false),
            ("empty-string", r#"return("")"#, json!(""), true),
            ("match-string", r#"return("c2")"#, json!("c2"), true),
            ("match-string-case", r#"return("C2")"#, json!("C2"), true),
            ("no-match", r#"return("d2")"#, json!("d2"), false),
            ("unknown-type", "return(123)", json!(123), true),
        ];
        for (case, expression, expected_value, expected) in cases {
            crate::failpoints::enable(&full_name, expression)
                .await
                .unwrap();
            let value = crate::failpoints::value(&full_name).await;
            let actual = injected(&name, query).await;
            crate::failpoints::disable(&full_name).await.unwrap();
            assert_eq!(value, Some(expected_value.clone()), "{case}: payload");
            assert_eq!(actual, expected, "{case}: match");
            assert!(!injected(&name, query).await, "{case}: disabled");
            println!(
                "ORIGINAL_FAILPOINT_CASE {}",
                json!({
                    "case": case, "expression": expression, "query": query,
                    "native_value": expected_value, "expected": expected, "actual": actual
                })
            );
        }
    }
