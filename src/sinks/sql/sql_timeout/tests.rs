    use super::*;
    #[test]
    fn native_config_driver_and_signed_execution_budgets() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-timeout-native.json"))
                .unwrap();
        for case in fixture["config"].as_array().unwrap() {
            let replica = serde_json::json!({"sink":{"mysql_config":case["mysql_config"]}});
            let result = crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica)
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                case.get("error").is_some(),
                "{case}: {result:?}"
            );
            if let Ok(value) = result {
                assert_eq!(
                    (value.read, value.write, value.dial),
                    (
                        case["read_ns"].as_i64().unwrap(),
                        case["write_ns"].as_i64().unwrap(),
                        case["dial_ns"].as_i64().unwrap()
                    ),
                    "{case}"
                );
                assert_eq!(
                    value.dml().as_nanos(),
                    case["dml_context_ns"].as_i64().unwrap().max(0) as u128,
                    "{case}"
                );
            }
        }
        for case in fixture["executions"].as_array().unwrap() {
            let uri = format!(
                "mysql://root@localhost?write-timeout={}",
                case["write_timeout"].as_str().unwrap()
            );
            assert_eq!(
                Spec::parse(&uri).unwrap().dml().as_nanos(),
                case["context_ns"].as_i64().unwrap().max(0) as u128
            );
        }
    }
    #[test]
    fn native_toml_fields_and_uri_empty_first_value() {
        let config = crate::native_toml::replica(
            "[sink.mysql-config]\nread-timeout='0'\nwrite-timeout='-4.9s'\ntimeout='9ms'\n",
        )
        .unwrap();
        let uri = crate::sql_batch::project(
            "mysql://root@localhost?read-timeout=&read-timeout=2s&write-timeout=3ms",
            &config,
        )
        .unwrap();
        assert_eq!(
            Spec::parse(&uri).unwrap(),
            Spec {
                read: 0,
                write: 3_000_000,
                dial: 9_000_000
            }
        );
        assert!(!crate::sql_sink::driver_uri(&uri)
            .unwrap()
            .contains("timeout"));
    }
