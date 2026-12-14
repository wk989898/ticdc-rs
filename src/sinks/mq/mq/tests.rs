    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn native_case_selection_update_preserves_only_inactive_dispatcher_flags() {
        for uri in [
            "kafka://localhost/events?protocol=open-protocol",
            "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true",
            "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true",
        ] {
            for sensitive in [false, true] {
                let prepared = |case, across| {
                    json!({"sink_uri":uri,"replica_config":{
                    "case_sensitive":case,"scheduler":{"enable_table_across_nodes":across}}})
                };
                let before =
                    crate::replica_validation::prepare(&prepared(sensitive, false), |_| async {
                        Ok(())
                    })
                    .await
                    .unwrap();
                let after =
                    crate::replica_validation::prepare(&prepared(!sensitive, true), |_| async {
                        Ok(())
                    })
                    .await
                    .unwrap();
                let previous = Spec::native(uri, &before.replica).unwrap();
                let mut changed = Spec::native(uri, &after.replica).unwrap();
                assert_ne!(previous, changed);
                changed.preserve_inactive_router_case(&previous);
                assert_eq!(changed, previous);
                assert_eq!(
                    topic_group::shared_topic_format(&changed).unwrap(),
                    topic_group::shared_topic_format(&previous).unwrap()
                );
                assert_eq!(after.replica["case_sensitive"], !sensitive);
                assert_eq!(
                    after.replica["scheduler"]["enable_table_across_nodes"],
                    true
                );
                assert_ne!(
                    crate::native_create::filter(&before.replica).unwrap(),
                    crate::native_create::filter(&after.replica).unwrap()
                );
                let reopened: Spec =
                    serde_json::from_value(serde_json::to_value(&changed).unwrap()).unwrap();
                assert_eq!(reopened, previous);

                let mut active_replica = after.replica.clone();
                active_replica["sink"]["dispatchers"] = json!([{
                    "matcher":["Mixed.*"],"topic":"alternate","partition":"ts"}]);
                let mut active = Spec::native(uri, &active_replica).unwrap();
                let expected = active.clone();
                active.preserve_inactive_router_case(&previous);
                assert_eq!(active, expected);
                assert_ne!(active, previous);
                assert!(topic_group::shared_topic_format(&active).unwrap().is_none());

                let mut reverse = previous.clone();
                reverse.preserve_inactive_router_case(&active);
                assert_eq!(reverse, previous);
                let mut different = changed.clone();
                match &mut different {
                    Spec::Kafka(spec) => spec.topic = "other".into(),
                    Spec::Pulsar(spec) => spec.topic = "other".into(),
                    _ => unreachable!(),
                }
                different.preserve_inactive_router_case(&previous);
                assert_ne!(different, previous);
            }
        }
    }

    #[test]
    fn native_pulsar_binding_omits_inline_credentials() -> Result<()> {
        let uri = "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let plain = Spec::native(uri, &serde_json::json!({}))?;
        let configured = Spec::native(
            uri,
            &serde_json::json!({"sink":{"pulsar_config":{
                "authentication-token":"fixture-token", "send-timeout":7, "compression-type":"lz4"
            }}}),
        )?;
        assert!(serde_json::to_string(&configured)?.contains("fixture-token"));
        // Preserve the exact pre-runtime-options binding. Both default and customized
        // transports use this logical identity; credentials and timers belong to the feed config.
        let legacy = r#"{"broker":"pulsar://localhost:6650","topic":"persistent://public/default/events","partitions":null,"auto_create":true,"max_message_bytes":5242880,"delivery_timeout_ms":10000,"canal":{"enable_tidb_extension":true,"only_output_updated_columns":false,"content_compatible":false},"routes":[],"token_env":null,"native_router":{"case_sensitive":false,"rules":[]}}"#;
        assert_eq!(serde_json::to_string(&binding_spec(&plain))?, legacy);
        assert_eq!(serde_json::to_string(&binding_spec(&configured))?, legacy);
        assert_eq!(
            topic_group::shared_topic_format(&configured)?,
            topic_group::shared_topic_format(&plain)?,
        );
        Ok(())
    }
    #[test]
    fn native_kafka_protocol_precedence_matches_validated_go_config() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/mq-identity-native.json"))
                .unwrap();
        let cases = fixture["protocols"].as_array().unwrap();
        assert_eq!(cases.len(), 96);
        for case in cases {
            let replica = serde_json::json!({"sink":{"protocol":case["configured"],"schema_registry":"http://registry.invalid"}});
            let actual = Spec::native(case["uri"].as_str().unwrap(), &replica);
            if case["error"].is_string() {
                assert!(actual.is_err(), "{case}");
                continue;
            }
            let Spec::Kafka(spec) = actual.unwrap_or_else(|error| panic!("{case}: {error:#}"))
            else {
                panic!("Kafka")
            };
            let protocol = if spec.debezium.is_some() {
                "debezium"
            } else if spec.simple.is_some() {
                "simple"
            } else if spec.avro.is_some() {
                "avro"
            } else if spec.canal.is_some() {
                "canal-json"
            } else {
                "open-protocol"
            };
            assert_eq!(protocol, case["protocol"].as_str().unwrap(), "{case}");
        }
    }

    #[test]
    fn cyclic_mq_renames_keep_each_old_table_barrier_and_destination_header() {
        let steps = rename_messages(
            47,
            "RENAME TABLE db.a TO db.tmp_a,db.b TO db.tmp_b,db.tmp_a TO db.b,db.tmp_b TO db.a",
        )
        .unwrap();
        assert_eq!(
            steps.iter().map(|s| s.name.1.as_str()).collect::<Vec<_>>(),
            ["tmp_a", "tmp_b", "b", "a"]
        );
        assert_eq!(
            steps.iter().map(|s| s.query.as_str()).collect::<Vec<_>>(),
            [
                "RENAME TABLE db.a TO db.tmp_a",
                "RENAME TABLE db.b TO db.tmp_b",
                "RENAME TABLE db.tmp_a TO db.b",
                "RENAME TABLE db.tmp_b TO db.a"
            ]
        );
        assert!(rename_messages(47, "RENAME TABLE db.a TO db.b;DROP TABLE db.b").is_err());
    }

    #[test]
    fn single_table_source_rename_splits_its_temporary_sql_steps_for_native_decoders() {
        let steps = rename_messages(
            14,
            "RENAME TABLE `test`.`test_ddl1` TO `test`._ticdc_rs_rename_123_11,`test`._ticdc_rs_rename_123_11 TO `test`.`test_ddl`",
        )
        .unwrap();
        assert_eq!(steps.len(), 2);
        assert_eq!(
            steps[0].name,
            ("test".into(), "_ticdc_rs_rename_123_11".into())
        );
        assert_eq!(steps[1].name, ("test".into(), "test_ddl".into()));
        for step in &steps {
            let statements = sqlparser::parser::Parser::parse_sql(
                &sqlparser::dialect::MySqlDialect {},
                &step.query,
            )
            .unwrap();
            let sqlparser::ast::Statement::RenameTable(pairs) = &statements[0] else {
                panic!("rename message lost its native SQL action");
            };
            assert_eq!(pairs.len(), 1);
        }
        assert!(
            rename_messages(3, "CREATE TABLE test.t(id INT PRIMARY KEY)")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn native_default_dispatchers_allow_shared_broker_topics() {
        for uri in [
            "kafka://host/events?protocol=open-protocol",
            "kafka://host/events?protocol=canal-json&enable-tidb-extension=true",
            "pulsar://host/events?protocol=canal-json&enable-tidb-extension=true",
        ] {
            let config = serde_json::json!({"sink": {"dispatchers": []}});
            let spec = Spec::native(uri, &config).unwrap();
            let router = match &spec {
                Spec::Kafka(kafka) => &kafka.native_router,
                Spec::Pulsar(pulsar) => &pulsar.native_router,
                _ => unreachable!(),
            };
            assert!(router.as_ref().unwrap().rules.is_empty());
            assert!(topic_group::shared_topic_format(&spec).unwrap().is_some());

            let config = serde_json::json!({
                "sink": {"dispatchers": [{"matcher": ["*.*"], "topic": "alternate"}]}
            });
            let spec = Spec::native(uri, &config).unwrap();
            assert!(topic_group::shared_topic_format(&spec).unwrap().is_none());
        }
    }

    #[test]
    fn kafka_bindings_serialize_exactly_as_before_and_roundtrip_external_sinks() {
        let kafka = crate::kafka::Spec::parse(
            "kafka://host/events?protocol=canal-json&enable-tidb-extension=true",
            vec![],
        )
        .unwrap();
        let old = serde_json::to_value(Some(&kafka)).unwrap();
        let common = Spec::Kafka(kafka);
        assert_eq!(serde_json::to_value(Some(&common)).unwrap(), old);
        assert_eq!(
            serde_json::from_value::<Option<Spec>>(old).unwrap(),
            Some(common)
        );
        for uri in [
            "pulsar://host/events",
            "s3://bucket/data",
            "blackhole://",
            "blackhole://?aa=bb",
            "blackhole://create=test",
        ] {
            let spec = Spec::parse(uri, vec![]).unwrap();
            assert_eq!(
                serde_json::from_str::<Spec>(&serde_json::to_string(&spec).unwrap()).unwrap(),
                spec
            );
        }
        assert!(Spec::parse("pulsar+ssl://host/events", vec![]).is_ok());
    }

    #[tokio::test]
    async fn native_pulsar_tls_configuration_roundtrips_only_paths() {
        let uri = "pulsar+ssl://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let config = crate::native_toml::replica(
            "[sink.pulsar-config]\n\
             tls-trust-certs-file-path='/fixtures/pulsar-ca.pem'\n\
             auth-tls-certificate-path='/fixtures/pulsar-client.pem'\n\
             auth-tls-private-key-path='/fixtures/pulsar-client-key.pem'\n",
        )
        .unwrap();
        let mut replica = crate::replica_validation::prepare(
            &serde_json::json!({"sink_uri":uri,"replica_config":config}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap()
        .replica;
        crate::native_create::runtime_guard(&replica, uri)
            .await
            .unwrap();
        let spec = Spec::native(uri, &replica).unwrap();
        let serialized = serde_json::to_value(&spec).unwrap();
        assert_eq!(serialized["broker"], "pulsar+ssl://localhost:6651");
        assert_eq!(serialized["tls"]["ca"], "/fixtures/pulsar-ca.pem");
        assert_eq!(
            serialized["tls"]["certificate"],
            "/fixtures/pulsar-client.pem"
        );
        assert_eq!(serialized["tls"]["key"], "/fixtures/pulsar-client-key.pem");
        assert_eq!(serialized["tls"]["authenticate"], true);
        assert_eq!(serde_json::from_value::<Spec>(serialized).unwrap(), spec);
        assert!(Spec::native("pulsar://localhost/events", &replica).is_err());
        let pulsar = replica["sink"]["pulsar_config"].as_object_mut().unwrap();
        pulsar.remove("auth-tls-private-key-path");
        pulsar.remove("auth_tls_private_key_path");
        assert!(Spec::native(uri, &replica).is_err());
        let old = Spec::parse("pulsar://localhost/events", vec![]).unwrap();
        assert!(serde_json::to_value(old).unwrap().get("tls").is_none());
    }
