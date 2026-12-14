    use super::*;

    #[test]
    fn native_ddl_topic_and_partition_dispatch_match_go_for_every_kafka_codec() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../../tests/fixtures/mq-identity-native.json"))
                .unwrap();
        let replica = serde_json::json!({"sink":{"dispatchers":[
            {"matcher":["OldDB.*"],"topic":"old_{schema}_{table}"},
            {"matcher":["NewDB.*"],"topic":"new_{schema}_{table}"},
            {"matcher":["PartDB.*"],"topic":"part_{schema}_{table}"}
        ]}});
        let router = crate::mq_route::Spec::from_replica(&replica)
            .unwrap()
            .unwrap()
            .compile(false)
            .unwrap();
        let cases = fixture["routes"].as_array().unwrap();
        assert_eq!(cases.len(), 40);
        for case in cases {
            let source = (
                case["db"].as_str().unwrap().into(),
                case["table"].as_str().unwrap().into(),
            );
            let previous = (
                case["extra_db"].as_str().unwrap().into(),
                case["extra_table"].as_str().unwrap().into(),
            );
            let metadata = crate::mq::DdlMetadata {
                info: &Value::Null,
                previous_info: None,
                header: None,
                previous: Some(&previous),
                target_header: None,
                target_previous: None,
            };
            assert_eq!(
                native_topic(
                    &router,
                    "fallback",
                    &source,
                    case["kind"].as_u64().unwrap(),
                    "",
                    Some(metadata)
                )
                .unwrap(),
                case["topic"].as_str().unwrap(),
                "{case}"
            );
            let protocol = case["protocol"].as_str().unwrap();
            let registry = if protocol == "avro" {
                "&schema-registry=http%3A%2F%2Fregistry.invalid"
            } else {
                ""
            };
            let mut spec = Spec::parse(
                &format!("kafka://host/fallback?protocol={protocol}{registry}"),
                vec![],
            )
            .unwrap();
            spec.native_router = crate::mq_route::Spec::from_replica(&replica).unwrap();
            assert_eq!(
                partition_count(&spec, 3),
                if case["all_partitions"] == true { 3 } else { 1 }
            );
        }
        let source = ("NewDB".into(), "new".into());
        assert_eq!(
            native_topic(
                &router,
                "fallback",
                &source,
                14,
                "RENAME TABLE OldDB.old TO NewDB.new",
                None
            )
            .unwrap(),
            "old_OldDB_old"
        );
    }
