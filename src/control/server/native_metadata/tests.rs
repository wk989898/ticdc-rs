    use super::*;

    #[test]
    fn persisted_native_info_matches_reference_config_and_project_version() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/native-metadata-go.json"))
                .unwrap();
        for sample in samples.as_array().unwrap() {
            let entry:Entry=serde_json::from_value(json!({
                "id":"contract","native":{"sink_uri":"mysql://root@127.0.0.1:3306/","downstream":null,"replica":sample["api"],"created_at":"2026-11-03T00:00:00Z","gid":{"low":9,"high":10}},
                "table":"","snapshot":false,"start_ts":1234,"target_ts":5678,"batch_size":256,"state":"stopped","error":null
            })).unwrap();
            let mut expected = sample["info"].clone();
            expected["creator-version"] = json!(crate::native_create::VERSION);
            assert_eq!(info(&entry, 42).unwrap().unwrap(), expected);
        }
    }

    fn record(value: &Value) -> Record {
        Record {
            key: key("cluster", "contract"),
            revision: 7,
            value: Some(serde_json::to_vec(value).unwrap()),
        }
    }

    #[test]
    fn native_config_import_matches_pinned_go_to_api_converter() {
        let samples: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/native-config-import-go.json"
        ))
        .unwrap();
        for sample in samples.as_array().unwrap() {
            assert_eq!(
                contract().schema.read(&sample["native"]).unwrap(),
                sample["api"],
                "{}",
                sample["name"]
            );
        }
    }

    #[test]
    fn native_config_import_preserves_zero_values_and_accepts_nested_edits() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/native-metadata-go.json"))
                .unwrap();
        let expected = &samples[0]["info"];
        assert!(edits(&record(expected), expected).unwrap().is_none());
        let mut value = expected.clone();
        value["config"]["memory-quota"] = json!(2147483648u64);
        value["config"]["case-sensitive"] = json!(true);
        value["config"]["sink"]["mysql-config"] = json!({
            "worker-count": 0, "enable-batch-dml": false
        });
        let bound = edits(&record(&value), expected).unwrap().unwrap();
        assert_eq!(bound["replica_config"]["memory_quota"], 2147483648u64);
        assert_eq!(bound["replica_config"]["case_sensitive"], true);
        assert_eq!(
            bound["replica_config"]["sink"]["mysql_config"]["worker_count"],
            0
        );
        assert_eq!(
            bound["replica_config"]["sink"]["mysql_config"]["enable_batch_dml"],
            false
        );
        let normalized = crate::replica_validation::normalize(&bound).unwrap();
        assert_eq!(
            contract()
                .schema
                .project(&normalized, &contract().native_defaults)
                .unwrap(),
            value["config"]
        );
        value["sink-uri"] = json!("mysql://other/");
        value.as_object_mut().unwrap().remove("id");
        value["state"] = json!("normal");
        assert_eq!(
            edits(&record(&value), expected).unwrap().unwrap()["sink_uri"],
            "mysql://other/"
        );
    }

    #[test]
    fn native_config_import_rejects_lossy_fields_types_and_identity_edits() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/native-metadata-go.json"))
                .unwrap();
        let expected = &samples[0]["info"];
        for (path, replacement) in [
            ("/config/unknown-field", json!(1)),
            ("/config/sql-mode", json!("STRICT_ALL_TABLES")),
            (
                "/config/sink/integrity",
                json!({"integrity-check-level":"correctness"}),
            ),
            ("/config/memory-quota", json!(-1)),
            ("/config/case-sensitive", json!("true")),
            ("/config/filter", json!([])),
            ("/config", Value::Null),
            ("/upstream-id", json!(99)),
            ("/target-ts", json!(99)),
            ("/id", json!("wrong")),
        ] {
            let mut value = expected.clone();
            if path == "/config/unknown-field" {
                value["config"]["unknown-field"] = replacement;
            } else {
                *value.pointer_mut(path).unwrap() = replacement;
            }
            assert!(edits(&record(&value), expected).is_err(), "{path}");
        }
        // Removing a default cannot silently reintroduce it through API defaults.
        let mut value = expected.clone();
        value["config"]
            .as_object_mut()
            .unwrap()
            .remove("memory-quota");
        assert!(edits(&record(&value), expected).is_err());
        value = expected.clone();
        value["config"]["sink"]["csv"] = Value::Null;
        assert!(edits(&record(&value), expected).is_err());
    }

    #[test]
    fn external_sink_edits_preserve_identity_and_do_not_discard_other_changes() {
        let expected = json!({"id":{"display":{"name":"feed"}},"upstream-id":42,"sink-uri":"mysql://target/","config":{"memory-quota":8},"state":"stopped"});
        let mut value = expected.clone();
        value["sink-uri"] = json!("mysql://source/");
        let record = |value: &Value| Record {
            key: key("cluster", "feed"),
            revision: 7,
            value: Some(serde_json::to_vec(value).unwrap()),
        };
        assert_eq!(sink(&record(&value), &expected).unwrap(), "mysql://source/");
        value.as_object_mut().unwrap().remove("id");
        assert_eq!(sink(&record(&value), &expected).unwrap(), "mysql://source/");
        value["upstream-id"] = json!(99);
        assert!(sink(&record(&value), &expected).is_err());
        value = expected.clone();
        value["config"]["memory-quota"] = json!(16);
        assert!(sink(&record(&value), &expected).is_err());
        value = expected.clone();
        value["id"] = json!("wrong");
        assert!(sink(&record(&value), &expected).is_err());
        for malformed in [
            Value::Null,
            json!([]),
            json!(["unexpected"]),
            json!(true),
            json!(42),
            json!("invalid"),
        ] {
            assert!(sink(&record(&malformed), &expected).is_err(), "{malformed}");
        }
    }
