    use super::*;
    #[test]
    fn native_service_names_ttl_and_delete_request_match_go() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/gc-service-native.json"))
                .unwrap();
        assert_eq!(TTL, fixture["default_ttl"].as_i64().unwrap());
        for row in fixture["services"].as_array().unwrap() {
            assert_eq!(
                service(
                    row["cluster"].as_str().unwrap(),
                    row["etcd_cluster"].as_u64().unwrap()
                ),
                row["service"].as_str().unwrap()
            );
        }
        for row in fixture["rpc"].as_array().unwrap() {
            let point = row["point"].as_u64().unwrap();
            let checkpoint =
                (row["ttl"].as_i64().unwrap() != 0).then(|| point.checked_add(1).unwrap());
            let value = request(row["service"].as_str().unwrap(), checkpoint, TTL).unwrap();
            assert_eq!(value.ttl, row["ttl"].as_i64().unwrap());
            assert_eq!(value.safe_point, point);
            assert_eq!(
                value.service_id,
                row["service"].as_str().unwrap().as_bytes()
            );
        }
        assert!(request("ticdc-default-1", Some(0), TTL).is_err());
    }

    #[test]
    fn scoped_gc_compat_markers_keep_legacy_encoding_and_bind_scope() {
        let legacy = serde_json::json!({"version":1,"source":42,"group":9,"cluster":"c","service":"ticdc-c-9"});
        let binding: Binding = serde_json::from_value(legacy.clone()).unwrap();
        assert!(binding.keyspace.is_none());
        assert_eq!(serde_json::to_value(&binding).unwrap(), legacy);
        let mut scoped = binding.clone();
        scoped.keyspace = Some(super::super::keyspace::Identity {
            name: "zero".into(),
            id: 0,
        });
        assert_ne!(binding, scoped);
        assert_eq!(
            serde_json::from_value::<Binding>(serde_json::to_value(&scoped).unwrap()).unwrap(),
            scoped
        );
    }
