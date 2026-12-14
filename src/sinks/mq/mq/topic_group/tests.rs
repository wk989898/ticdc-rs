    use super::*;

    #[tokio::test]
    async fn native_kafka_reservation_finds_real_topic_peers_before_codec_registry_checks() {
        let uri = "kafka://127.0.0.1:9092/http_api?protocol=avro";
        let prepared = crate::replica_validation::prepare(
            &serde_json::json!({"sink_uri":uri,"replica_config":{"sink":{"kafka_config":{
                "glue_schema_registry_config":{"region":"us-west-1","registry_name":"ticdc-test"}
            }}}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        // Glue is a supported writer backend; the reservation still identifies
        // topic peers before opening either schema registry or broker clients.
        assert!(super::super::Spec::native(uri, &prepared.replica).is_ok());
        assert!(!native_kafka_topic_peer(uri, &prepared.replica, []).unwrap());
        let kafka = |uri| super::super::Spec::parse(uri, vec![]).unwrap();
        let other_topic = kafka("kafka://127.0.0.1:9092/other");
        let other_broker = kafka("kafka://other:9092/http_api");
        let pulsar = super::super::Spec::parse("pulsar://127.0.0.1:6650/http_api", vec![]).unwrap();
        assert!(!native_kafka_topic_peer(uri, &prepared.replica, [other_topic, pulsar]).unwrap());
        // Kafka aliases still require the existing admission to compare real
        // broker cluster IDs; a raw endpoint difference must not bypass it.
        assert!(native_kafka_topic_peer(uri, &prepared.replica, [other_broker]).unwrap());
    }

    #[test]
    fn shared_kafka_client_identity_update_preserves_only_the_same_topic_format() {
        let before = super::super::Spec::native(
            "kafka://localhost/events?protocol=canal-json&enable-tidb-extension=true",
            &serde_json::json!({"sink":{}}),
        )
        .unwrap();
        let super::super::Spec::Kafka(mut after) = before.clone() else {
            panic!("wrong broker")
        };
        after.client_id = "updated-client".into();
        assert!(
            preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(after.clone()))
                .unwrap()
        );
        for change in 0..5 {
            let mut different = after.clone();
            match change {
                0 => different.brokers = "other:9092".into(),
                1 => different.topic = "other".into(),
                2 => different.partitions = Some(2),
                3 => different.canal.as_mut().unwrap().enable_tidb_extension = false,
                _ => {
                    different.column_selectors = Some(crate::column_selector::Spec {
                        case_sensitive: false,
                        rules: vec![crate::column_selector::Rule {
                            matcher: vec!["*.*".into()],
                            columns: vec!["id".into()],
                        }],
                    })
                }
            }
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(different))
                    .unwrap(),
                "change {change}"
            );
        }
        let pulsar = super::super::Spec::parse("pulsar://localhost/events", vec![]).unwrap();
        assert!(!preserves_shared_kafka_binding(&pulsar, &pulsar).unwrap());
    }

    #[test]
    fn shared_kafka_socket_timeouts_preserve_publication_and_persist_independently() {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let config = serde_json::json!({"sink": {}});
        let before = super::super::Spec::native(uri, &config).unwrap();
        let original = serde_json::to_value(&before).unwrap();
        let format = shared_topic_format(&before).unwrap();
        assert!(format.is_some());
        for parameter in ["dial-timeout", "read-timeout", "write-timeout"] {
            let after =
                super::super::Spec::native(&format!("{uri}&{parameter}=5s"), &config).unwrap();
            assert_eq!(shared_topic_format(&after).unwrap(), format, "{parameter}");
            assert!(preserves_shared_kafka_binding(&before, &after).unwrap());
            let persisted = serde_json::to_value(&after).unwrap();
            assert_ne!(
                persisted, original,
                "transport settings must remain persisted"
            );
            let restored: super::super::Spec = serde_json::from_value(persisted.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), persisted);
            let super::super::Spec::Kafka(mut different) = restored else {
                panic!("wrong sink kind");
            };
            let timeouts = different.timeouts.unwrap();
            assert_eq!(
                match parameter {
                    "dial-timeout" => timeouts.dial_timeout,
                    "read-timeout" => timeouts.read_timeout,
                    _ => timeouts.write_timeout,
                },
                5_000_000_000
            );
            different.max_batch_size += 1;
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(different),)
                    .unwrap(),
                "encoder changes still require a publication transition"
            );
        }
    }

    #[test]
    fn shared_kafka_retry_budget_preserves_publication_and_survives_persistence() {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let config = serde_json::json!({"sink": {}});
        let before = super::super::Spec::native(uri, &config).unwrap();
        let original = serde_json::to_value(&before).unwrap();
        let format = shared_topic_format(&before).unwrap();
        assert!(format.is_some());
        for (raw, expected) in [("0", 0), ("1", 1), ("7", 7), ("-1", 5), ("", 0)] {
            let after =
                super::super::Spec::native(&format!("{uri}&max-retry={raw}"), &config).unwrap();
            assert!(preserves_shared_kafka_binding(&before, &after).unwrap());
            assert_eq!(shared_topic_format(&after).unwrap(), format);
            let persisted = serde_json::to_value(&after).unwrap();
            assert_ne!(persisted, original);
            let restored: super::super::Spec = serde_json::from_value(persisted.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), persisted);
            let super::super::Spec::Kafka(mut kafka) = restored else {
                panic!("wrong sink kind")
            };
            assert_eq!(kafka.max_retry, Some(expected));
            kafka.max_batch_size += 1;
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(kafka))
                    .unwrap()
            );
        }
        let restored: super::super::Spec = serde_json::from_value(original).unwrap();
        let super::super::Spec::Kafka(mut kafka) = restored else {
            panic!("wrong sink kind")
        };
        assert_eq!(
            kafka.max_retry, None,
            "older persisted records keep their default budget"
        );
        kafka.max_retry = Some(i64::MAX as u64 + 1);
        assert!(
            kafka.validate().is_err(),
            "persisted budgets must fit the native signed integer"
        );
    }

    #[test]
    fn shared_kafka_required_acks_preserves_publication_and_survives_persistence() {
        let uri = "kafka://localhost/events?protocol=open-protocol";
        let config = serde_json::json!({"sink":{}});
        let before = super::super::Spec::native(uri, &config).unwrap();
        let format = shared_topic_format(&before).unwrap();
        assert!(format.is_some());
        for ack in [-1, 0, 1] {
            let after =
                super::super::Spec::native(&format!("{uri}&required-acks={ack}"), &config).unwrap();
            assert!(preserves_shared_kafka_binding(&before, &after).unwrap());
            assert_eq!(shared_topic_format(&after).unwrap(), format);
            let saved = serde_json::to_value(&after).unwrap();
            let restored: super::super::Spec = serde_json::from_value(saved.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(&restored).unwrap(), saved);
            let super::super::Spec::Kafka(mut kafka) = restored else {
                panic!("wrong sink kind")
            };
            assert_eq!(kafka.required_acks, Some(ack));
            kafka.max_batch_size += 1;
            assert!(
                !preserves_shared_kafka_binding(&before, &super::super::Spec::Kafka(kafka))
                    .unwrap()
            );
        }
    }

    const FAST: &str = "1:managed:controller:fast";
    const SLOW: &str = "1:managed:controller:slow";

    fn scope(schema: &str, start: u64) -> Scope {
        Scope::new(
            &crate::filter::Spec {
                rules: vec![format!("{schema}.*")],
                case_sensitive: false,
            },
            start,
        )
        .unwrap()
    }

    async fn member(
        topic: &Topic<'_>,
        registry: &MySqlPool,
        feed: &str,
        scope: Option<&Scope>,
    ) -> Result<Member> {
        let mut tx = registry.begin().await?;
        let member = topic
            .claim(&mut tx, feed, 3, scope, Some("wire"))
            .await?
            .context("topic did not record shared membership")?;
        tx.commit().await?;
        Ok(member)
    }

    async fn concurrent_offer_observes_committed_admission(
        topic: &Topic<'_>,
        registry: &MySqlPool,
        url: &str,
    ) -> Result<()> {
        use std::time::Duration;
        let fast = member(topic, registry, FAST, Some(&scope("alpha", 10))).await?;
        let offers = crate::sql_session::registry_pool(url, "topic-concurrency", None).await?;
        let connection: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&offers)
            .await?;
        let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
            .fetch_one(&offers)
            .await?;
        assert_eq!(mode, "optimistic");
        assert_eq!(fast.offer(&offers, 40).await?, 40);

        let mut down = registry.acquire().await?;
        let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
        let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
        record.reserve(
            SLOW,
            &scope("beta", 41),
            "pending-slow",
            3,
            &BTreeMap::new(),
        )?;
        record.save(&mut tx).await?;
        let pending = tokio::spawn(async move {
            let result = fast.offer(&offers, 100).await;
            (offers, result)
        });
        // Observe the actual owned SQL session waiting on the group row. A
        // plain optimistic transaction would read the old state and race at COMMIT.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            assert!(
                !pending.is_finished(),
                "offer bypassed the locked admission"
            );
            let sql: Option<Option<String>> =
                sqlx::query_scalar("SELECT INFO FROM INFORMATION_SCHEMA.PROCESSLIST WHERE ID=?")
                    .bind(connection)
                    .fetch_optional(registry)
                    .await?;
            if sql
                .flatten()
                .is_some_and(|sql| sql.contains("mq_topic_groups") && sql.contains("FOR UPDATE"))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "offer did not wait on its owned SELECT FOR UPDATE"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tx.commit().await?;
        let (offers, offered) = tokio::time::timeout(Duration::from_secs(5), pending).await??;
        assert_eq!(
            offered?, 41,
            "pending admission must pin the shared watermark"
        );
        let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
            .fetch_one(&offers)
            .await?;
        assert_eq!(mode, "optimistic");
        let mut down = registry.acquire().await?;
        let record = Record::locked(&mut down, &topic.id()).await?.unwrap();
        let state = serde_json::to_value(record.state)?;
        assert_eq!(state["pending"][SLOW]["nonce"], "pending-slow");
        assert_eq!(state["members"][FAST]["delivered"], 100);
        assert_eq!(state["offered"], 41);
        println!(
            "BROKER_METADATA_CONCURRENCY {}",
            serde_json::json!({
                "broker":topic.kind.label(), "connection_id":connection,
                "session_mode_before":mode, "session_mode_after":mode,
                "offered":41, "pending_admission_preserved":true,
                "owned_select_for_update_observed":true
            })
        );
        offers.close().await;
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a private TiDB endpoint in MQ_TOPIC_TEST_SQL"]
    async fn durable_topic_frontier_survives_reconnection_and_removal() -> Result<()> {
        let url = std::env::var("MQ_TOPIC_TEST_SQL")?;
        let options = sqlx::mysql::MySqlPoolOptions::new().max_connections(2);
        let registry = options.clone().connect(&url).await?;
        crate::worker::metadata(&mut *registry.acquire().await?).await?;
        let namespace = uuid::Uuid::new_v4().simple().to_string();
        let next_connection = options.connect(&url).await?;
        for kind in [Broker::Kafka, Broker::Pulsar] {
            concurrent_offer_observes_committed_admission(
                &Topic {
                    kind,
                    namespace: &namespace,
                    name: "concurrent",
                },
                &registry,
                &url,
            )
            .await?;
            let topic = Topic {
                kind,
                namespace: &namespace,
                name: "shared",
            };
            let fast = member(&topic, &registry, FAST, Some(&scope("alpha", 10))).await?;
            let beta = scope(
                match kind {
                    Broker::Kafka => "*",
                    Broker::Pulsar => "alpha",
                },
                12,
            );
            let mut tx = registry.begin().await?;
            let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
            record.reserve(SLOW, &beta, "create-slow", 3, &BTreeMap::new())?;
            record.save(&mut tx).await?;
            tx.commit().await?;
            assert_eq!(fast.offer(&registry, 40).await?, 12);
            let mut tx = next_connection.begin().await?;
            let mut record = Record::locked(&mut tx, &topic.id()).await?.unwrap();
            record.reconcile(
                FAST,
                4,
                &BTreeMap::from([(SLOW.into(), ("create-slow".into(), beta.clone()))]),
            )?;
            record.save(&mut tx).await?;
            tx.commit().await?;
            assert_eq!(fast.offer(&registry, 42).await?, 12);
            let slow = member(&topic, &registry, SLOW, Some(&beta)).await?;
            assert!(member(
                &topic,
                &registry,
                "1:managed:controller:late",
                Some(&scope("gamma", 11))
            )
            .await
            .err()
            .unwrap()
            .is::<crate::storage::StartBeforeWatermark>());

            let reopened = member(&topic, &next_connection, SLOW, None).await?;
            assert_eq!(reopened.token, slow.token);
            assert_eq!(reopened.offer(&next_connection, 25).await?, 25);
            assert_eq!(fast.offer(&registry, 42).await?, 25);

            let mut tx = registry.begin().await?;
            topic.retire(&mut tx, SLOW).await?;
            tx.commit().await?;
            assert!(slow.offer(&registry, 70).await.is_err());
            assert_eq!(fast.offer(&registry, 42).await?, 42);
        }
        registry.close().await;
        next_connection.close().await;
        Ok(())
    }
