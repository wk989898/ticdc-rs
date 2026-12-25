    use super::*;

    // Exercise native option normalization even for layouts that cannot run
    // SQL redo or split one table across captures.
    pub(crate) async fn assert_layout_admission(replica: &Value, uri: &str) {
        let result = runtime_guard(replica, uri).await;
        if cfg!(feature = "sorter-txn") && crate::sql_sink::is_sql(uri) {
            if replica["consistent"]["level"] == "eventual" {
                assert!(result.unwrap_err().to_string().contains("without redo"));
                return;
            }
            if replica["scheduler"]["enable_table_across_nodes"] == true {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("enable-table-across-nodes"));
                return;
            }
        }
        result.unwrap();
    }

    #[test]
    fn ordered_feed_requires_an_explicit_marker_in_manifests_and_assignments() {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyFeed {
            sink_uri: String,
            downstream: Option<String>,
            replica: Value,
            created_at: String,
            gid: Gid,
        }
        let mut feed: Feed = serde_json::from_value(json!({
            "sink_uri":"mysql://sink", "downstream":null, "replica":{},
            "created_at":"test", "gid":{"high":1,"low":1}
        }))
        .unwrap();
        feed.validate_ordering(false).unwrap();
        let legacy: LegacyFeed =
            serde_json::from_value(serde_json::to_value(&feed).unwrap()).unwrap();
        assert_eq!(legacy.sink_uri, feed.sink_uri);
        assert_eq!(legacy.downstream, feed.downstream);
        assert_eq!(legacy.replica, feed.replica);
        assert_eq!(legacy.created_at, feed.created_at);
        assert_eq!(legacy.gid.low, feed.gid.low);

        feed.replica["sink"] = json!({"transaction_atomicity":"ordered"});
        assert!(feed.validate_ordering(false).is_err());
        feed.ordered_transactions = true;
        feed.validate_ordering(false).unwrap();
        let saved = serde_json::to_value(&feed).unwrap();
        assert!(serde_json::from_value::<LegacyFeed>(saved.clone()).is_err());
        let mut restored: Feed = serde_json::from_value(saved).unwrap();
        restored.validate_ordering(false).unwrap();
        assert!(restored.validate_ordering(true).is_err());
        restored.replica["scheduler"] = json!({"enable_table_across_nodes":true});
        assert!(restored.validate_ordering(false).is_err());
        restored.replica = json!({});
        assert!(restored.validate_ordering(false).is_err());
    }

    #[test]
    fn classic_metadata_reads_keep_status_without_returning_sink_configuration_or_messages() {
        let full = json!({
            "id":"data-feed","keyspace":"default","checkpoint_ts":456,"state":"warning",
            "sink_uri":"kafka://broker/topic?token=private",
            "config":{
                "case_sensitive":true,"force_replicate":"private","memory_quota":1024,
                "scheduler":{"enable_table_across_nodes":true,"region_threshold":10,"unknown":55},
                "sink":{"kafka_config":{"sasl_password":"private"}},
                "consistent":{"storage":"s3://bucket/?secret-access-key=private"},
                "filter":{"event_filters":[{"ignore_sql":["private"]}]}
            },
            "warning":{"code":"CDC:ErrOwnerUnknown","message":"private"},
            "error":{"code":"invalid","message":"private"},
            "maintainer_addr":"private"
        });
        assert_eq!(
            metadata_query(full),
            json!({
                "id":"data-feed","keyspace":"default","checkpoint_ts":456,"state":"warning",
                "config":{
                    "case_sensitive":true,"memory_quota":1024,
                    "scheduler":{"enable_table_across_nodes":true,"region_threshold":10}
                },
                "warning":{"code":"CDC:ErrOwnerUnknown"},"error":null
            })
        );
    }

    #[test]
    fn native_list_carries_warning_in_running_error_and_preserves_terminal_error_priority() {
        let feed = Feed {
            ordered_transactions: false,
            sink_uri: "blackhole://".into(),
            downstream: None,
            replica: json!({}),
            created_at: "2026-11-05T00:00:00Z".into(),
            gid: Gid::new(),
            epoch: None,
            creator_version: None,
        };
        let warning = json!({"code":"CDC:ErrOwnerUnknown","message":"initialization unavailable"});
        let mut info = json!({"state":"warning","last_warning":warning});
        assert_eq!(
            list_model(&feed, "example", 42, 10, &info)["error"],
            warning
        );
        assert_eq!(model(&feed, "example", 42, 10, &info)["warning"], warning);
        let terminal =
            json!({"code":"CDC:ErrSnapshotLostByGC","message":"snapshot no longer retained"});
        info["last_error"] = terminal.clone();
        assert_eq!(
            list_model(&feed, "example", 42, 10, &info)["error"],
            terminal
        );
        info["last_error"] = Value::Null;
        info["last_warning"] = Value::Null;
        assert!(list_model(&feed, "example", 42, 10, &info)["error"].is_null());
    }

    #[tokio::test]
    async fn kafka_protocol_from_config_survives_preflight_and_execution_guard() {
        for protocol in ["open-protocol", "canal-json", "simple", "debezium", "avro"] {
            let uri = "kafka://broker/events";
            let bound = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":protocol,"schema_registry":if protocol=="avro" {json!("http://registry.invalid")}else {Value::Null}}}});
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert_eq!(prepared.protocol, protocol);
            runtime_guard(&prepared.replica, uri)
                .await
                .unwrap_or_else(|error| panic!("{protocol}: {error:#}"));
            assert!(
                crate::mq::Spec::native(uri, &prepared.replica).is_ok(),
                "{protocol}"
            );
        }
    }
    #[tokio::test]
    async fn native_storage_and_pulsar_preserve_validated_across_node_scheduler_settings() {
        for uri in [
            "file:///tmp/native-scheduler?protocol=canal-json",
            "pulsar://localhost/events?protocol=canal-json",
        ] {
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":{
                "scheduler":{"enable_table_across_nodes":true,"region_threshold":2}}}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            assert_eq!(
                prepared.replica["scheduler"]["enable_table_across_nodes"],
                true
            );
            assert_eq!(prepared.replica["scheduler"]["region_count_per_span"], 2);
            runtime_guard(&prepared.replica, uri).await.unwrap();
        }
    }

    #[tokio::test]
    async fn native_mq_and_sql_split_checks_keep_normalized_execution_policy() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
        let mut table =
            crate::codec::Table::from_value(&fixture["tables"]["pk"], "src", "t").unwrap();
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"] = json!([{"is_unique":true,"is_primary":false}]);
        table.fingerprint = serde_json::to_string(&schema).unwrap();
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/events?protocol=canal-json",
            "pulsar://localhost/events?protocol=canal-json",
            "file:///tmp/native-explicit-split-check?protocol=canal-json",
        ] {
            for requested in [false, true] {
                for force in [false, true] {
                    let prepared = crate::replica_validation::prepare(
                        &json!({"sink_uri":uri,"replica_config":{"scheduler":{
                            "enable_table_across_nodes":true,"region_threshold":2,
                            "enable_splittable_check":requested,"force_split":force}}}),
                        |_| async { Ok(()) },
                    )
                    .await
                    .unwrap();
                    assert_layout_admission(&prepared.replica, uri).await;
                    let expected = !force && (crate::sql_sink::is_sql(uri) || requested);
                    assert_eq!(
                        prepared.replica["scheduler"]["enable_splittable_check"], expected,
                        "{uri}, requested={requested}, force={force}"
                    );
                    let split = crate::source::regions::Split::from_replica(&prepared.replica);
                    assert_eq!(split.check_splittable, expected);
                    assert_eq!(
                        crate::source::regions::splittable(&table, Some(&split)).unwrap(),
                        !expected,
                        "secondary unique key eligibility: {uri}, requested={requested}, force={force}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn native_bdr_is_accepted_without_disabling_other_execution_guards() {
        let uri = "mysql://localhost/";
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"bdr_mode":true}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        runtime_guard(&prepared.replica, uri).await.unwrap();
        assert_eq!(prepared.replica["bdr_mode"], true);
        let mut unsupported = prepared.replica;
        unsupported["scheduler"]["balance_score_threshold"] = json!(21);
        runtime_guard(&unsupported, uri).await.unwrap();
        unsupported["sink"]["terminator"] = json!("custom");
        assert!(runtime_guard(&unsupported, uri).await.is_err());
    }

    #[tokio::test]
    async fn native_ignore_ineligible_admission_preserves_force_replication_policy() {
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/topic?protocol=canal-json",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/native-eligibility?protocol=canal-json",
        ] {
            for force in [false, true] {
                let prepared = crate::replica_validation::prepare(
                    &json!({"sink_uri":uri,"replica_config":{
                        "ignore_ineligible_table":true,"force_replicate":force}}),
                    |_| async { Ok(()) },
                )
                .await
                .unwrap();
                runtime_guard(&prepared.replica, uri).await.unwrap();
                assert_eq!(prepared.replica["ignore_ineligible_table"], true);
                assert_eq!(prepared.replica["force_replicate"], force);
            }
        }
    }

    #[tokio::test]
    async fn native_glue_registry_configuration_reaches_execution_guard() {
        for protocol in ["avro", "open-protocol", "canal-json", "simple", "debezium"] {
            for credentials in [false, true] {
                let uri = format!("kafka://localhost/topic?protocol={protocol}");
                let mut glue = json!({"registry_name":"fixture","region":"us-west-1"});
                if credentials {
                    glue["access_key"] = json!("fixture-access");
                    glue["secret_access_key"] = json!("fixture-secret");
                    glue["token"] = json!("fixture-token");
                }
                let input = json!({"sink_uri":uri,"replica_config":{"sink":{
                    "kafka_config":{"glue_schema_registry_config":glue}}}});
                let bound =
                    crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
                let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                    .await
                    .unwrap();
                runtime_guard(&prepared.replica, &uri).await.unwrap();
                let spec = crate::mq::Spec::native(&uri, &prepared.replica).unwrap();
                let crate::mq::Spec::Kafka(spec) = spec else {
                    panic!("wrong sink")
                };
                assert_eq!(spec.avro.is_some(), protocol == "avro");
                if let Some(avro) = spec.avro {
                    assert_eq!(avro.glue.unwrap().registry_name, "fixture");
                }
                let mut unsupported = prepared.replica.clone();
                unsupported["sink"]["kafka_config"]["worker_count"] = json!(64);
                assert!(runtime_guard(&unsupported, &uri).await.is_err());
                let mut invalid = prepared.replica;
                invalid["sink"]["kafka_config"]["glue_schema_registry_config"]["token"] = json!(42);
                assert!(runtime_guard(&invalid, &uri).await.is_err());
            }
        }
        let uri = "kafka://localhost/topic?protocol=avro";
        let replica = crate::native_toml::replica(
            "[sink.kafka-config.glue-schema-registry-config]\nregistry-name='fixture'\nregion='us-west-1'\n",
        ).unwrap();
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        runtime_guard(&prepared.replica, uri).await.unwrap();
        let mut conflict = prepared.replica;
        conflict["sink"]["schema_registry"] = json!("http://registry:8081");
        assert!(runtime_guard(&conflict, uri).await.is_err());
    }

    #[tokio::test]
    async fn native_redo_collector_count_binds_independently_and_retains_disabled_values() {
        let uri = "mysql://localhost/";
        for count in [0, 1, 3, 8192] {
            for replica in [json!({"event_collector_batch_count":7,"event_collector_batch_bytes":11,
                "consistent":{"level":"eventual","storage":"file:///tmp/native-redo-count",
                "event_collector_batch_count":count}}),
                crate::native_toml::replica(&format!(
                    "event-collector-batch-count=7\nevent-collector-batch-bytes=11\n[consistent]\nlevel='eventual'\nstorage='file:///tmp/native-redo-count'\nevent-collector-batch-count={count}\n")).unwrap()] {
                let bound = crate::config_binding::bind(&serde_json::to_vec(
                    &json!({"sink_uri":uri,"replica_config":replica})).unwrap()).unwrap();
                let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) }).await.unwrap();
                let before = prepared.replica.clone();
                assert_layout_admission(&prepared.replica, uri).await;
                assert_eq!(prepared.replica, before);
                assert_eq!(crate::source::collector_batch::Spec::from_consistent(&prepared.replica).unwrap(), Some(count));
            }
        }
        for count in [-1, 8193] {
            let prepared = crate::replica_validation::prepare(&json!({"sink_uri":uri,
                "replica_config":{"consistent":{"level":"none","event_collector_batch_count":count}}}),
                |_| async { Ok(()) }).await.unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(
                prepared.replica["consistent"]["event_collector_batch_count"],
                count
            );
            assert_eq!(
                crate::source::collector_batch::Spec::from_consistent(&prepared.replica).unwrap(),
                None
            );
            assert!(crate::replica_validation::prepare(&json!({"sink_uri":uri,
                "replica_config":{"consistent":{"level":"eventual","storage":"file:///tmp/native-redo-count",
                "event_collector_batch_count":count}}}), |_| async { Ok(()) }).await.is_err());
        }
    }
    #[tokio::test]
    async fn native_collector_limits_bind_all_sinks_without_relaxing_redo_guards() {
        for uri in [
            "mysql://localhost/",
            "tidb://localhost/",
            "blackhole://",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/native-batches?protocol=csv",
            "s3://bucket/native-batches?protocol=canal-json",
        ] {
            for (count, bytes) in [(0, 0), (3, 0), (1, 2048), (8192, 1)] {
                for replica in [json!({"event_collector_batch_count":count,"event_collector_batch_bytes":bytes}),
                    crate::native_toml::replica(&format!(
                        "event-collector-batch-count={count}\nevent-collector-batch-bytes={bytes}\n")).unwrap()] {
                    let bound = crate::config_binding::bind(&serde_json::to_vec(
                        &json!({"sink_uri":uri,"replica_config":replica})).unwrap()).unwrap();
                    let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) }).await.unwrap();
                    let before = prepared.replica.clone();
                    runtime_guard(&prepared.replica, uri).await.unwrap();
                    assert_eq!(prepared.replica, before);
                    let spec = crate::source::collector_batch::Spec::from_replica(&prepared.replica).unwrap().unwrap();
                    assert_eq!(spec.count, Some(count as u32));
                    assert_eq!(spec.bytes, Some(bytes));
                }
            }
        }
        let uri = "mysql://localhost/";
        let mut prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,
            "replica_config":{"event_collector_batch_count":3,"event_collector_batch_bytes":0,
            "consistent":{"level":"eventual","storage":"file:///tmp/collector-redo"}}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        assert_layout_admission(&prepared.replica, uri).await;
        prepared.replica["consistent"]["max_log_size"] = json!(128);
        assert!(runtime_guard(&prepared.replica, uri).await.is_err());
    }
    #[tokio::test]
    async fn inactive_monitor_and_legacy_gc_settings_preserve_native_values_for_all_sinks() {
        for uri in [
            "mysql://localhost/",
            "tidb://localhost/",
            "blackhole://",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/retained-flags?protocol=csv",
            "s3://bucket/retained-flags?protocol=canal-json",
        ] {
            for monitor in [false, true] {
                for gc in [false, true] {
                    for replica in [
                        json!({"enable_table_monitor":monitor,"check_gc_safe_point":gc}),
                        crate::native_toml::replica(&format!(
                            "enable-table-monitor={monitor}\ncheck-gc-safe-point={gc}\n"
                        ))
                        .unwrap(),
                    ] {
                        let bound = crate::config_binding::bind(
                            &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica}))
                                .unwrap(),
                        )
                        .unwrap();
                        let prepared =
                            crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                                .await
                                .unwrap();
                        let before = prepared.replica.clone();
                        runtime_guard(&prepared.replica, uri).await.unwrap();
                        assert_eq!(prepared.replica, before);
                        assert_eq!(prepared.replica["enable_table_monitor"], monitor);
                        assert_eq!(prepared.replica["check_gc_safe_point"], gc);
                    }
                }
            }
        }
        for key in ["enable_table_monitor", "check_gc_safe_point"] {
            let invalid = json!({"sink_uri":"mysql://localhost/","replica_config":{key:"true"}});
            assert!(crate::config_binding::bind(&serde_json::to_vec(&invalid).unwrap()).is_err());
        }
    }

    #[tokio::test]
    async fn inactive_sql_scheduler_preserves_native_limits_and_keeps_other_execution_guards() {
        for uri in ["mysql://localhost/", "tidb://localhost/"] {
            let prepared = crate::replica_validation::prepare(&json!({"sink_uri":uri,"replica_config":{"scheduler":{"enable_table_across_nodes":false,"region_threshold":20,"region_count_per_span":100,"write_key_threshold":10*1024*1024}}}), |_|async{Ok(())}).await.unwrap();
            let before = prepared.replica.clone();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(prepared.replica, before);
            assert_eq!(
                prepared.replica["scheduler"]["enable_table_across_nodes"],
                false
            );
            assert_eq!(prepared.replica["scheduler"]["region_threshold"], 20);
            assert_eq!(prepared.replica["scheduler"]["region_count_per_span"], 100);
            assert_eq!(
                prepared.replica["scheduler"]["write_key_threshold"],
                10 * 1024 * 1024
            );
            let mut unsupported = prepared.replica;
            unsupported["scheduler"]["balance_score_threshold"] = json!(21);
            runtime_guard(&unsupported, uri).await.unwrap();
            unsupported["sink"]["terminator"] = json!("custom");
            assert!(runtime_guard(&unsupported, uri).await.is_err());
        }
    }

    #[tokio::test]
    async fn blackhole_preserves_inactive_sink_mounter_and_gc_fields_without_relaxing_sql() {
        let input = json!({"sink_uri":"blackhole://", "replica_config":{
            "mounter":{"worker_num":17},"check_gc_safe_point":false,"ignore_ineligible_table":true,
            "scheduler":{"enable_table_across_nodes":false,"region_threshold":13},
            "sink":{"protocol":"simple","dispatchers":[{"matcher":["*.*"],"partition":"columns","columns":["id"]}],"column_selectors":[{"matcher":["a.b"],"columns":["c"]}],"terminator":"a"}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        runtime_guard(&prepared.replica, "blackhole://")
            .await
            .unwrap();
        assert_eq!(prepared.replica["mounter"]["worker_num"], 17);
        assert_eq!(prepared.replica["check_gc_safe_point"], false);
        assert!(runtime_guard(&prepared.replica, "mysql://localhost")
            .await
            .is_err());
        let mut active = prepared.replica;
        active["scheduler"]["enable_table_across_nodes"] = json!(true);
        // The manually toggled scheduler still has an unnormalized span size.
        assert!(runtime_guard(&active, "blackhole://").await.is_err());
        let mut active = crate::replica_validation::prepare(
            &json!({"sink_uri":"blackhole://","replica_config":active}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap()
        .replica;
        runtime_guard(&active, "blackhole://").await.unwrap();
        active["enable_sync_point"] = json!(true);
        assert!(runtime_guard(&active, "blackhole://").await.is_err());
    }

    #[tokio::test]
    async fn native_sql_target_routing_accepts_prepared_rules_and_redo() {
        let replica = crate::native_toml::replica(
            "case-sensitive=true\n[sink]\n[[sink.dispatchers]]\nmatcher=['Source.*']\ntarget-schema='Target'\ntarget-table='{table}_routed'\n",
        ).unwrap();
        for uri in [
            "mysql://localhost/",
            "mysql+ssl://localhost/",
            "tidb://localhost/",
            "tidb+ssl://localhost/",
        ] {
            for consistent in [false, true] {
                let mut replica = replica.clone();
                if consistent {
                    replica["consistent"]["level"] = json!("eventual");
                    replica["consistent"]["storage"] = json!("file:///tmp/rust-native-routing");
                }
                let bound = crate::config_binding::bind(
                    &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica})).unwrap(),
                )
                .unwrap();
                let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                    .await
                    .unwrap();
                assert_layout_admission(&prepared.replica, uri).await;
                assert_eq!(redo(&prepared.replica, uri).unwrap().is_some(), consistent);
                let spec = crate::table_route::Spec::from_replica(&prepared.replica).unwrap();
                assert_eq!(
                    spec.compile().unwrap().route("Source", "orders").unwrap(),
                    crate::table_route::Name::new("Target", "orders_routed")
                );
                assert_eq!(
                    spec.compile().unwrap().route("source", "orders").unwrap(),
                    crate::table_route::Name::new("source", "orders")
                );
                assert_eq!(
                    prepared.replica["sink"]["dispatchers"][0]["matcher"],
                    json!(["Source.*"])
                );
            }
        }
    }

    #[tokio::test]
    async fn native_target_routing_retains_other_dispatcher_and_sink_guards() {
        let rules =
            json!([{"matcher":["src.*"],"target-schema":"dst","target-table":"{table}_routed"}]);
        let uri = "mysql://localhost/";
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"sink":{"dispatchers":rules}}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        for (key, value) in [
            ("topic", json!("events")),
            ("partition", json!("index-value")),
            ("index", json!("PRIMARY")),
            ("columns", json!(["id"])),
        ] {
            let mut replica = prepared.replica.clone();
            replica["sink"]["dispatchers"][0][key] = value.clone();
            assert!(runtime_guard(&replica, uri).await.is_err(), "{key}");
            replica["sink"]["dispatchers"][0]
                .as_object_mut()
                .unwrap()
                .remove(key);
            replica["sink"]["dispatchers"]
                .as_array_mut()
                .unwrap()
                .push(json!({"matcher":["other.*"],key:value}));
            assert!(runtime_guard(&replica, uri).await.is_err(), "mixed {key}");
        }
        for uri in [
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "s3://bucket/logs?protocol=csv",
        ] {
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":{"sink":{"dispatchers":rules}}}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            let mut invalid = prepared.replica.clone();
            invalid["sink"]["dispatchers"][0]["matcher"] = json!(["invalid"]);
            let error = runtime_guard(&invalid, uri).await.unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<crate::table_route::Error>()
                    .unwrap()
                    .native_code(),
                "CDC:ErrInvalidTableRoutingRule",
                "{uri}"
            );
        }
        let mut invalid = prepared.replica.clone();
        invalid["sink"]["dispatchers"][0]["matcher"] = json!(["invalid"]);
        let error = runtime_guard(&invalid, uri).await.unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<crate::table_route::Error>()
                .unwrap()
                .native_code(),
            "CDC:ErrInvalidTableRoutingRule"
        );
    }

    #[tokio::test]
    async fn sql_redo_retains_a_validated_syncpoint_spec_for_online_delivery() {
        let uri = "mysql://root@127.0.0.1:4000";
        let input = crate::config_binding::bind(
            &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":{
            "enable_sync_point":true,"sync_point_interval":30_500_000_000u64,
            "consistent":{"level":"eventual","storage":"file:///tmp/rust-redo-syncpoint"}}}))
            .unwrap(),
        )
        .unwrap();
        let prepared = crate::replica_validation::prepare(&input, |_| async { Ok(()) })
            .await
            .unwrap();
        assert_layout_admission(&prepared.replica, uri).await;
        assert!(redo(&prepared.replica, uri).unwrap().is_some());
        assert_eq!(
            crate::syncpoint::Spec::from_replica(&prepared.replica)
                .unwrap()
                .unwrap()
                .interval_ns,
            30_500_000_000
        );
    }
    #[tokio::test]
    async fn span_activation_uses_native_scheduler_normalization() {
        for uri in [
            "mysql://root@127.0.0.1:4000",
            "kafka://127.0.0.1:9092/t?protocol=open-protocol",
            "kafka+ssl://127.0.0.1:9093/t?protocol=open-protocol",
        ] {
            let bound = crate::config_binding::bind(
                &serde_json::to_vec(&json!({
                    "sink_uri":uri,"replica_config":{"scheduler":{"enable_table_across_nodes":true}}
                }))
                .unwrap(),
            )
            .unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert_eq!(
                prepared.replica["scheduler"]["enable_splittable_check"],
                crate::sql_sink::is_sql(uri)
            );
            assert_layout_admission(&prepared.replica, uri).await;
            let mut unsupported = prepared.replica.clone();
            unsupported["scheduler"]["scheduling_task_count_per_node"] = json!(99);
            assert_layout_admission(&unsupported, uri).await;
            assert_eq!(
                crate::source::regions::Split::from_replica(&unsupported)
                    .tuning
                    .scheduling_task_count_per_node,
                99
            );
        }
    }
    #[tokio::test]
    async fn native_raw_change_projection_accepts_only_the_selected_flag() {
        for (uri, key) in [
            (
                "kafka://127.0.0.1:9092/t?protocol=open-protocol",
                "kafka_config",
            ),
            ("s3://bucket/p?protocol=csv", "cloud_storage_config"),
        ] {
            let input = json!({"sink_uri":uri,"replica_config":{"sink":{key:{"output_raw_change_event":true}}}});
            let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert!(raw_change_event(&prepared.replica, uri));
            let toml = crate::native_toml::replica(&format!(
                "[sink.{}]\noutput-raw-change-event=true\n",
                key.replace('_', "-")
            ))
            .unwrap();
            assert!(raw_change_event(&toml, uri));
            runtime_guard(&prepared.replica, uri).await.unwrap();
            let mut unsupported = prepared.replica.clone();
            unsupported["sink"][key]["worker_count"] = json!(64);
            assert!(runtime_guard(&unsupported, uri).await.is_err());
            assert!(!raw_change_event(
                &prepared.replica,
                "mysql://root@127.0.0.1:4000"
            ));
            assert!(!raw_change_event(
                &prepared.replica,
                "pulsar://127.0.0.1:6650/t"
            ));
        }
    }
    #[tokio::test]
    async fn sql_delivery_accepts_inactive_broker_settings() {
        let uri = "mysql://localhost/";
        let replica = crate::native_toml::replica(
            "[sink.kafka-config]\nsasl-password='example'\n[sink.pulsar-config]\nbasic-password='example'",
        )
        .unwrap();
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        runtime_guard(&prepared.replica, uri).await.unwrap();
        assert!(!raw_change_event(&prepared.replica, uri));
    }

    #[tokio::test]
    async fn csv_settings_are_retained_for_nonstorage_sinks_without_enabling_storage_options() {
        let replica = crate::native_toml::replica(
            "[sink.csv]\ninclude-commit-ts=true\nquote='two characters'\n",
        )
        .unwrap();
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
        ] {
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":replica}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(prepared.replica["sink"]["csv"]["include_commit_ts"], true);
            assert_eq!(prepared.replica["sink"]["csv"]["quote"], "two characters");
        }
        // Storage really consumes these fields and must still reject them.
        assert!(crate::replica_validation::prepare(
            &json!({"sink_uri":"file:///tmp/csv-guard?protocol=csv","replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn native_flush_concurrency_preserves_nil_zero_negative_and_explicit_values() {
        let uri = "mysql://localhost/";
        for requested in [Value::Null, json!(0), json!(-1), json!(2), json!(i64::MAX)] {
            let mut replica = crate::native_toml::replica(
                "[consistent]\nlevel='eventual'\nstorage='s3://bucket/logs'\n",
            )
            .unwrap();
            // The omitted TOML field and JSON null both retain the native nil.
            assert!(replica["consistent"]["flush_concurrency"].is_null());
            replica["consistent"]["flush_concurrency"] = requested.clone();
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":replica}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            assert_layout_admission(&prepared.replica, uri).await;
            assert_eq!(
                redo(&prepared.replica, uri)
                    .unwrap()
                    .unwrap()
                    .flush_concurrency,
                requested.as_i64().unwrap_or_default()
            );
            let mut unsupported = prepared.replica;
            unsupported["consistent"]["flush_interval"] = json!(750);
            assert_layout_admission(&unsupported, uri).await;
            unsupported["consistent"]["flush_worker_num"] = json!(2);
            assert!(runtime_guard(&unsupported, uri).await.is_err());
        }
    }
    #[tokio::test]
    async fn per_feed_mounter_is_inactive_for_native_sql_as_for_blackhole() {
        for uri in ["mysql://root@127.0.0.1:3306/", "blackhole://"] {
            let value = crate::config_binding::bind(
                &serde_json::to_vec(
                    &json!({"sink_uri":uri,"replica_config":{"mounter":{"worker_num":32}}}),
                )
                .unwrap(),
            )
            .unwrap();
            let prepared = crate::replica_validation::prepare(&value, |_| async { Ok(()) })
                .await
                .unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(prepared.replica["mounter"]["worker_num"], 32);
        }
    }

    #[test]
    fn redacted_query_update_preserves_omitted_credentials_and_accepts_rotation() {
        let original = json!({"sink":{"kafka_config":{"sasl_user":"public","sasl_password":"private"}}});
        let mut request = original.clone();
        redact_config(&mut request, false);
        assert_eq!(request["sink"]["kafka_config"], json!({"sasl_user":"public"}));
        preserve_private(&mut request, &original);
        assert_eq!(request, original);
        request["sink"]["kafka_config"]["sasl_password"] = json!("new");
        preserve_private(&mut request, &original);
        assert_eq!(request["sink"]["kafka_config"]["sasl_password"], "new");
        let uri = mask("blackhole://user:private@host?password=private&kafka-client=franz");
        assert!(uri.contains("kafka-client=franz"));
        assert!(!uri.contains("private"));
    }
