    use super::*;

    #[test]
    fn pulsar_topic_rejects_a_native_byte_truncation_that_splits_utf8() {
        let router = Spec {
            case_sensitive: true,
            rules: vec![Rule {
                matcher: vec!["*.*".into()],
                topic: "é".repeat(125),
                partition: "default".into(),
                index: String::new(),
                columns: Vec::new(),
            }],
        }
        .compile(true)
        .unwrap();
        assert!(router
            .topic("db", "t", "events")
            .unwrap_err()
            .to_string()
            .contains("splits UTF-8"));
    }

    #[test]
    fn native_go_partition_and_topic_corpus() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/mq-dispatch-native.json"))
                .unwrap();
        assert_eq!(fixture["case_count"], 1344);
        for (number, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let input = &fixture["tables"][case["table"].as_str().unwrap()];
            let table = Table::from_value(
                &input["schema"],
                input["schema_name"].as_str().unwrap(),
                input["table_name"].as_str().unwrap(),
            )
            .unwrap();
            let pulsar = case["pulsar"].as_bool().unwrap();
            let router = Spec {
                case_sensitive: case["case_sensitive"].as_bool().unwrap(),
                rules: vec![serde_json::from_value(case["rule"].clone()).unwrap()],
            }
            .compile(pulsar)
            .unwrap();
            assert_eq!(
                router.topic(&table.db, &table.name, "events").unwrap(),
                case["topic"],
                "case {number}"
            );
            let actual = router.partition(
                &table,
                input["values"].as_array().unwrap(),
                case["ts"].as_u64().unwrap(),
            );
            if case["error"] == true {
                assert!(
                    actual.unwrap_err().is::<DispatchError>(),
                    "case {number}: {case}"
                );
            } else {
                let actual = actual.unwrap();
                assert_eq!(actual.key, case["key"], "case {number}: {case}");
                let count = case["count"].as_u64().unwrap() as usize;
                if !pulsar {
                    assert_eq!(
                        actual.index(count, false) as u64,
                        case["partition"],
                        "case {number}"
                    );
                } else {
                    assert_eq!(
                        actual.index(count, true) as u64,
                        case["pulsar_partition"],
                        "case {number}"
                    );
                }
            }
        }
        for case in fixture["topics"].as_array().unwrap() {
            let router = Spec {
                case_sensitive: true,
                rules: vec![Rule {
                    matcher: vec!["*.*".into()],
                    topic: case["expression"].as_str().unwrap().into(),
                    partition: "default".into(),
                    index: String::new(),
                    columns: Vec::new(),
                }],
            }
            .compile(case["pulsar"].as_bool().unwrap());
            if case["error"] == true {
                assert!(router.is_err(), "topic {case}");
            } else {
                let router = router.unwrap();
                assert_eq!(
                    router
                        .ddl_topic(case["schema"].as_str().unwrap(), "", "events")
                        .unwrap(),
                    case["schema_ddl_topic"],
                    "schema DDL {case}"
                );
                assert_eq!(
                    router
                        .topic(
                            case["schema"].as_str().unwrap(),
                            case["table"].as_str().unwrap(),
                            "events"
                        )
                        .unwrap(),
                    case["topic"],
                    "topic {case}"
                );
            }
        }
    }
