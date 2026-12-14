    use super::*;
    use serde_json::json;
    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!("../../../../tests/fixtures/sql-transport-native.json")).unwrap()
    }
    fn table() -> Table {
        let value: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-batch-native.json")).unwrap();
        Table::from_value(&value["tables"]["pk"], "test", "items").unwrap()
    }
    #[test]
    fn native_scalar_argument_logs_and_redaction_keep_transport_bytes() {
        let samples: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/log-row-native.json")).unwrap();
        fn unhex(text: &str) -> Vec<u8> {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect()
        }
        for sample in samples.as_array().unwrap() {
            let table = Table::from_value(&sample["table_info"], "test", "items").unwrap();
            // JSON transport uses typed SQL patches and separate bound values,
            // unlike native's single JSON string argument. Test scalar argument
            // equivalence here; typed JSON execution has its existing fixtures.
            if table.columns.iter().any(|column| column.tp == 245) {
                continue;
            }
            let values = table
                .stored_values(
                    &unhex(sample["key_hex"].as_str().unwrap()),
                    &unhex(sample["row_hex"].as_str().unwrap()),
                )
                .unwrap();
            let command =
                Command::single(&table, &values, &["1".into()], Kind::Insert, false, true).unwrap();
            assert_eq!(
                command.log_args(crate::redaction::Mode::Off),
                sample["args"].as_str().unwrap(),
                "{} v{}",
                sample["name"],
                sample["version"]
            );
            assert!(command
                .log_args(crate::redaction::Mode::On)
                .chars()
                .all(|c| "(NULL, ?)".contains(c)));
        }
    }

    #[test]
    fn native_transport_uri_and_replica_precedence() {
        for case in fixture()["config"].as_array().unwrap() {
            let replica = if case["nested_false"] == true {
                json!({"sink":{"mysql_config":{"enable_multi_statement":false,"enable_cache_prepared_statement":false}}})
            } else {
                json!({})
            };
            let result = crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica)
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                case.get("error").is_some(),
                "{case}: {result:?}"
            );
            if let Ok(spec) = result {
                assert_eq!(
                    (spec.multi, spec.cache),
                    (
                        case["multi"].as_bool().unwrap(),
                        case["cache"].as_bool().unwrap()
                    ),
                    "{case}"
                );
            }
        }
    }
    #[test]
    fn native_worker_selection_and_prepare_connection_budget() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-pool-native.json")).unwrap();
        assert_eq!(fixture["native_cache_capacity"], 16384);
        for case in fixture["config"].as_array().unwrap() {
            let replica = if case["replica_workers"] == -999 {
                json!({})
            } else {
                json!({"sink":{"mysql_config":{"worker_count":case["replica_workers"]}}})
            };
            let result = crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica)
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                case.get("error").is_some(),
                "{case}: {result:?}"
            );
            if let Ok(spec) = result {
                let connections = spec.dml_connections(case["is_tidb"].as_bool().unwrap());
                assert_eq!(
                    connections,
                    case["dml_max_open"].as_u64().unwrap(),
                    "{case}"
                );
                assert_eq!(connections - 1, case["workers"].as_u64().unwrap(), "{case}");
            }
        }
    }
    #[tokio::test]
    async fn native_worker_count_is_projected_from_json_and_toml() {
        let uri = "mysql://root@localhost/?worker-count=&worker-count=1";
        let input = json!({"sink_uri":uri,"replica_config":{"sink":{"mysql_config":{"worker_count":2048}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let projected = crate::sql_batch::project(uri, &prepared.replica).unwrap();
        let spec = Spec::parse(&projected).unwrap();
        assert_eq!(spec.dml_connections(false), 2049);
        assert_eq!(spec.dml_connections(true), 2049);
        assert!(!crate::sql_sink::driver_uri(&projected)
            .unwrap()
            .contains("worker-count"));
        let toml = crate::native_toml::replica("[sink.mysql-config]\nworker-count=2048\n").unwrap();
        assert_eq!(
            Spec::parse(&crate::sql_batch::project(uri, &toml).unwrap()).unwrap(),
            spec
        );
        let override_uri = "mysql://root@localhost/?worker-count=2048";
        assert_eq!(
            Spec::parse(&crate::sql_batch::project(override_uri, &toml).unwrap())
                .unwrap()
                .dml_connections(false),
            1025
        );
    }
    #[test]
    fn native_packet_boundary_selects_initial_transport() {
        for case in fixture()["executions"].as_array().unwrap() {
            let mut state = State {
                spec: Spec {
                    multi: case["multi"].as_bool().unwrap(),
                    cache: case["cache"].as_bool().unwrap(),
                    workers: Some(1),
                    ..Spec::default()
                },
                settings: Some(Settings {
                    max_packet: case["max_packet"].as_u64().unwrap(),
                    cache: true,
                }),
                ..Default::default()
            };
            assert_eq!(state.needs_range_size(), state.spec.multi);
            if state.needs_range_size() {
                state.begin_range(case["approximate_size"].as_u64().unwrap(), 1 << 20);
            }
            assert_eq!(
                state.active && state.needs_range_size(),
                case["mode"] != "sequence",
                "{case}"
            );
            state.start_attempt();
            assert_eq!(state.needs_range_size(), case["mode"] != "sequence", "{case}");
            state.start_batch();
            assert_eq!(state.needs_range_size(), state.spec.multi);
        }
    }
    #[test]
    fn case_parameters_follow_sql_order_and_reuse_the_template() {
        let table = table();
        let mut rows = vec![
            Row {
                keys: vec!["1".into()],
                values: vec!["1".into(), "11".into(), "12".into()],
                audit: None,
            },
            Row {
                keys: vec!["2".into()],
                values: vec!["2".into(), "22".into(), "23".into()],
                audit: None,
            },
        ];
        let first = Command::grouped(&table, &rows, Kind::Update, false, true, true).unwrap();
        assert_eq!(
            first.args,
            [1, 1, 2, 2, 1, 11, 2, 22, 1, 12, 2, 23, 1, 2].map(Arg::Signed)
        );
        assert_eq!(first.template.bytes().filter(|b| *b == b'?').count(), 14);
        rows[0].values[1] = "111".into();
        rows[1].values[2] = "233".into();
        let second = Command::grouped(&table, &rows, Kind::Update, false, true, true).unwrap();
        assert_eq!(first.template, second.template);
        assert_ne!(first.args, second.args);
        assert_ne!(first.literal, second.literal);
    }
    #[test]
    fn decimal_json_and_vector_arguments_retain_their_types() {
        let value: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-batch-native.json")).unwrap();
        let mut schema = value["tables"]["pk"].clone();
        schema["cols"][1]["type"]["Tp"] = 246.into();
        schema["cols"][1]["type"]["Flen"] = 65.into();
        schema["cols"][1]["type"]["Decimal"] = 0.into();
        schema["cols"][2]["type"]["Tp"] = 225.into();
        schema["cols"][2]["type"]["Flen"] = 3.into();
        let table = Table::from_value(&schema, "test", "typed").unwrap();
        let number = "12345678901234567890123456789012345678901234567890123456789012345";
        let command = Command::grouped(
            &table,
            &[Row {
                keys: vec!["1".into()],
                values: vec!["1".into(), number.into(), "NULL".into()],
                audit: None,
            }],
            Kind::Update,
            false,
            true,
            true,
        )
        .unwrap();
        assert!(command.template.contains("CAST(? AS DECIMAL(65,0))"));
        assert!(command.template.contains("CAST(? AS VECTOR)"));
        assert_eq!(
            command.args,
            vec![
                Arg::Signed(1),
                Arg::Signed(1),
                Arg::Signed(1),
                Arg::Text(number.into()),
                Arg::Signed(1),
                Arg::Null,
                Arg::Signed(1)
            ]
        );
        let mut parameters = Parameters::default();
        let rendered = parameters.json("JSON_SET(CAST(CONVERT(X'7b2261223a317d' USING utf8mb4) AS JSON),CONVERT(X'242e61' USING utf8mb4),CAST(18446744073709551615 AS UNSIGNED))").unwrap();
        assert_eq!(
            parameters.args,
            vec![
                Arg::Bytes(b"{\"a\":1}".to_vec()),
                Arg::Bytes(b"$.a".to_vec()),
                Arg::Unsigned(u64::MAX)
            ]
        );
        assert!(rendered.contains("CAST(? AS UNSIGNED)"));
    }
