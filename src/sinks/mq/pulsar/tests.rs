    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn native_pulsar_column_selection_survives_binding_and_preserves_legacy_config() {
        let uri = "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true";
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"case_sensitive":true,"sink":{
                "column_selectors":[{"matcher":["test.*"],"columns":["id"]}]
            }}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let crate::mq::Spec::Pulsar(spec) =
            crate::mq::Spec::native(uri, &prepared.replica).unwrap()
        else {
            panic!("wrong sink")
        };
        let selected = spec.column_selectors.as_ref().unwrap();
        assert!(!selected.case_sensitive);
        assert_eq!(selected.rules[0].columns, ["id"]);
        let persisted = serde_json::to_value(&spec).unwrap();
        assert_eq!(serde_json::from_value::<Spec>(persisted).unwrap(), spec);
        let mut unselected = spec.clone();
        unselected.column_selectors = None;
        let legacy = serde_json::to_value(&unselected).unwrap();
        assert!(legacy.get("column_selectors").is_none());
        assert_eq!(serde_json::from_value::<Spec>(legacy).unwrap(), unselected);
        assert_ne!(
            Pulsar::shared_topic_format(&spec).unwrap(),
            Pulsar::shared_topic_format(&unselected).unwrap()
        );
    }

    #[test]
    fn native_pulsar_column_selection_matches_pinned_go_canal_messages() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/column-selector-native.json"
        ))
        .unwrap();
        let mut count = 0;
        for case in fixture["cases"].as_array().unwrap() {
            if case["protocol"] != "canal-json" {
                continue;
            }
            count += 1;
            let table = Table::from_value_mode(
                &fixture["tables"][case["mode"].as_str().unwrap()],
                "MiX",
                "Items",
                true,
            )
            .unwrap();
            let replica = json!({"sink":{"case_sensitive":case["sensitive"],
                "column_selectors":case["selectors"],"dispatchers":case["dispatchers"]}});
            let mut spec = Spec::parse(
                "pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true",
                vec![],
            )
            .unwrap();
            spec.native_router = crate::mq_route::Spec::from_replica(&replica).unwrap();
            spec.apply_replica(&replica).unwrap();
            let selectors = spec
                .column_selectors
                .as_ref()
                .map(|value| value.compile(spec.native_router.as_ref()).unwrap());
            let verified = selectors
                .as_ref()
                .map(|value| value.verify_broker(&table, "pulsar", &spec.topic, "canal-json"))
                .unwrap_or(Ok(()));
            assert_eq!(verified.is_err(), case["verify_error"] == true, "{case}");
            let selected = selectors.as_ref().and_then(|value| value.get(&table));
            let actual = canal::row_selected(
                &table,
                470232271403876354,
                case["after"].as_array().map(Vec::as_slice),
                case["before"].as_array().map(Vec::as_slice),
                &spec.canal,
                100000,
                selected,
            );
            assert_eq!(actual.is_err(), case["encode_error"] == true, "{case}");
            if let Ok(message) = actual {
                let mut value: Value = serde_json::from_slice(&message.value).unwrap();
                value["ts"] = json!(0);
                assert_eq!(value, case["expected"], "{case}");
            }
        }
        assert_eq!(count, 288);
    }

    #[test]
    fn uri_canonicalizes_topics_and_keeps_credentials_out_of_the_binding() {
        let s=Spec::parse("pulsar://localhost/events?protocol=canal-json&enable-tidb-extension=true&auth-token-env=MY_PULSAR_TOKEN",vec![]).unwrap();
        assert_eq!(s.broker, "pulsar://localhost:6650");
        assert_eq!(s.topic, "persistent://public/default/events");
        assert!(s.canal.enable_tidb_extension);
        assert_eq!(s.token_env.as_deref(), Some("MY_PULSAR_TOKEN"));
        let full = Spec::parse(
            "pulsar://127.0.0.1:6650/persistent://tenant/space/events",
            vec![],
        )
        .unwrap();
        assert_eq!(full.topic, "persistent://tenant/space/events");
        let ephemeral = Spec::parse("pulsar://host/non-persistent://tenant/ns/a", vec![]).unwrap();
        assert_eq!(ephemeral.topic, "non-persistent://tenant/ns/a");
        for uri in [
            "pulsar://host/",
            "pulsar://user:secret@host/a",
            "pulsar://host/a?protocol=open-protocol",
            "pulsar://host/a?partition-num=0",
            "pulsar://host/a?partition-num=3&partition-num=4",
            "pulsar://host/a?auth-token=secret",
            "pulsar://host/a?auth-token-env=A%3DB",
            "pulsar://host/tenant/ns/topic-partition-0",
        ] {
            assert!(Spec::parse(uri, vec![]).is_err(), "{uri}");
        }
    }
    #[test]
    fn go_partition_hash_and_topic_templates_are_stable() {
        assert_eq!(table_hash("test.items"), 0x273de364);
        assert!(topic_name("tenant/ns/{schema}").is_err());
        assert!(Spec::parse(
            "pulsar://host/events",
            vec![Route {
                matcher: vec!["db.*".into()],
                topic: "persistent://tenant/ns/{schema}_{table}".into()
            }]
        )
        .is_ok());
        assert!(Spec::parse(
            "pulsar://host/events",
            vec![Route {
                matcher: vec!["db.*".into()],
                topic: "{unknown}".into()
            }]
        )
        .is_err());
    }
    #[test]
    fn only_structured_transient_errors_retry_startup() {
        use ::pulsar::{
            error::{ConnectionError as C, ServiceDiscoveryError as D},
            message::proto::ServerError as E,
            Error,
        };
        assert!(unavailable(&classify(Error::Connection(C::Disconnected))));
        assert!(unavailable(&classify(Error::ServiceDiscovery(D::Query(
            Some(E::ServiceNotReady),
            None
        )))));
        for kind in [
            E::AuthorizationError,
            E::AuthenticationError,
            E::TopicTerminatedError,
            E::IncompatibleSchema,
        ] {
            let error = classify(Error::ServiceDiscovery(D::Query(Some(kind), None)));
            assert!(!unavailable(&error));
            assert!(error.downcast_ref::<Fatal>().is_some());
        }
    }
    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn native_dml_injection_is_once_only_and_never_polls_delivery() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let point =
            "ticdc-rs/pulsar/PulsarSinkAsyncSendError";
        // Go's injection ignores the return value, including false.
        crate::failpoints::enable(point, "1*return(false)")
            .await
            .unwrap();
        let delivered = AtomicBool::new(false);
        let error = dml_send("test", async {
            delivered.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap_err();
        assert!(!delivered.load(Ordering::SeqCst));
        assert_eq!(error.to_string(), "pulsar sink injected error");
        let stats = crate::sorter::Stats::default();
        stats.retry_warning(&error);
        assert_eq!(stats.snapshot()["warning"]["code"], "CDC:ErrOwnerUnknown");
        assert_eq!(stats.snapshot()["warning"]["message"], error.to_string());

        let (ack, receipt) = tokio::sync::oneshot::channel();
        let send = dml_send("test", async {
            delivered.store(true, Ordering::SeqCst);
            receipt.await?;
            Ok(())
        });
        tokio::pin!(send);
        tokio::select! {
            result = &mut send => panic!("send completed before its receipt: {result:?}"),
            _ = tokio::task::yield_now() => {}
        }
        assert!(delivered.load(Ordering::SeqCst));
        ack.send(()).unwrap();
        send.await.unwrap();
        crate::failpoints::disable(point).await.unwrap();

        let error = dml_send("test", async {
            Err(classify(::pulsar::Error::Connection(
                ::pulsar::error::ConnectionError::Disconnected,
            )))
        })
        .await
        .unwrap_err();
        assert!(unavailable(&error));
        stats.retry_warning(&error);
        assert_eq!(
            stats.snapshot()["warning"]["code"],
            "CDC:ErrPulsarAsyncSendMessage"
        );
        assert!(stats.snapshot()["warning"]["message"]
            .as_str()
            .unwrap()
            .contains("Pulsar transport unavailable"));
    }
    #[test]
    fn warnings_preserve_error_types_and_do_not_retry_permanent_failures() {
        let transient = classify(::pulsar::Error::Connection(
            ::pulsar::error::ConnectionError::Disconnected,
        ));
        assert_eq!(warning_code(&transient), Some("CDC:ErrOwnerUnknown"));
        assert_eq!(
            warning_code(&transient.context(AsyncSend)),
            Some("CDC:ErrPulsarAsyncSendMessage")
        );
        for error in [
            classify(::pulsar::Error::ServiceDiscovery(
                ::pulsar::error::ServiceDiscoveryError::Query(
                    Some(::pulsar::message::proto::ServerError::AuthenticationError),
                    None,
                ),
            )),
            anyhow::anyhow!("pulsar sink injected error"),
        ] {
            assert!(!unavailable(&error));
            assert_eq!(warning_code(&error), None);
            let stats = crate::sorter::Stats::default();
            stats.retry_warning(&error);
            if error.is::<Fatal>() {
                assert!(stats.snapshot()["warning"].is_null());
            } else {
                assert_eq!(stats.snapshot()["warning"]["code"], "CDC:ErrOwnerUnknown");
            }
        }
    }
    #[test]
    fn retry_warning_clears_only_after_durable_checkpoint_advances() {
        let (_stop, control) = crate::worker::Control::new(String::new());
        control.publish_checkpoint(42);
        control.stats.retry_warning(&InjectedSend.into());
        for checkpoint in [41, 42] {
            control.publish_checkpoint(checkpoint);
            assert_eq!(
                control.stats.snapshot()["warning"]["code"],
                "CDC:ErrOwnerUnknown"
            );
        }
        control.publish_checkpoint(43);
        assert!(control.stats.snapshot()["warning"].is_null());
    }
    fn fixture_sink(spec: Spec) -> Pulsar {
        let column_selectors = spec
            .column_selectors
            .as_ref()
            .map(|value| value.compile(spec.native_router.as_ref()).unwrap());
        let native_router = spec
            .native_router
            .as_ref()
            .map(|value| value.compile(true).unwrap());
        Pulsar {
            spec,
            feed: "feed".into(),
            broker_key: "broker".into(),
            scope: None,
            group_format: None,
            topic_group: OnceLock::new(),
            registry: sqlx::mysql::MySqlPoolOptions::new()
                .connect_lazy("mysql://root@127.0.0.1:4001")
                .unwrap(),
            routes: Vec::new(),
            native_router,
            column_selectors,
            state: Arc::new(Mutex::new(None)),
        }
    }

    #[tokio::test]
    async fn native_pulsar_column_selection_rejects_invalid_tables_before_broker_access() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/column-selector-native.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&fixture["tables"]["pk"], "MiX", "Items", true).unwrap();
        let mut spec = Spec::parse("pulsar://127.0.0.1:1/events", vec![]).unwrap();
        spec.apply_replica(&json!({"sink":{"column_selectors":[{
            "matcher":["*.*"],"columns":["does_not_exist"]
        }]}}))
        .unwrap();
        let sink = fixture_sink(spec);
        for error in [
            sink.register(&table).await.unwrap_err(),
            sink.rows(&table, &[]).await.unwrap_err(),
            sink.rows_window(vec![(&table, &[]), (&table, &[])]).await.unwrap_err(),
            sink.snapshot_rows(&table, 1, &[]).await.unwrap_err(),
        ] {
            assert!(error.is::<Fatal>());
            assert!(
                error.to_string().contains("ErrColumnSelectorFailed"),
                "{error:#}"
            );
        }
        assert!(sink.state.lock().await.is_none());
    }

    #[tokio::test]
    async fn delivery_futures_fit_the_default_worker_stack() {
        let spec = Spec::parse("pulsar://localhost/events", vec![]).unwrap();
        let sink = fixture_sink(spec);
        let table = Table::absent("db", "t");
        let rows = sink.rows(&table, &[]);
        let snapshot = sink.snapshot_rows(&table, 1, &[]);
        let names = vec![("db".into(), "t".into())];
        let ddl = sink.ddl(
            &names,
            None,
            0,
            1,
            5,
            "ALTER TABLE db.t ADD n INT",
            &[],
            None,
        );
        for (name, size) in [
            ("rows", std::mem::size_of_val(&rows)),
            ("snapshot", std::mem::size_of_val(&snapshot)),
            ("ddl", std::mem::size_of_val(&ddl)),
        ] {
            assert!(
                size < 64 * 1024,
                "Pulsar {name} future uses {size} bytes before polling"
            );
        }
    }

    #[test]
    fn connect_future_fits_the_default_worker_stack() {
        let spec = Spec::parse("pulsar://localhost/events", vec![]).unwrap();
        let future = async {
            let registry =
                crate::sql_session::registry_pool("mysql://root@127.0.0.1:4001", "feed", None)
                    .await?;
            Pulsar::connect(spec, "feed", registry).await
        };
        let size = std::mem::size_of_val(&future);
        assert!(
            size < 64 * 1024,
            "Pulsar connect future uses {size} bytes before polling"
        );
    }
