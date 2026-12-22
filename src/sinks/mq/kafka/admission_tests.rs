    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    #[ignore = "requires KAFKA_ADMISSION_TEST_BROKERS with broker auto-creation disabled"]
    async fn created_topic_waits_for_delayed_metadata_and_rejects_cluster_changes() -> Result<()> {
        let brokers = std::env::var("KAFKA_ADMISSION_TEST_BROKERS")?;
        let topic = format!("delayed_{}", uuid::Uuid::new_v4().simple());
        let spec = Spec::parse(
            &format!(
                "kafka://{brokers}/{topic}?protocol=debezium&partition-num=1&kafka-version=2.4.1"
            ),
            vec![],
        )?;
        let clients = Clients::open(&spec)?;
        let cluster = clients.cluster().await?;
        assert_eq!(clients.topic_count(&topic, &cluster).await?, None);

        // Keep metadata absent beyond the old two-second polling window.
        let publish = async {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            probe_native_options(&spec).await
        };
        let (metadata, ()) =
            tokio::try_join!(clients.wait_for_created_topic(&topic, &cluster), publish)?;
        assert_eq!(metadata.partitions, 1);
        let error = clients
            .wait_for_created_topic(&topic, "other-cluster")
            .await
            .err()
            .unwrap();
        assert!(error.is::<Fatal>());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires KAFKA_ADMISSION_TEST_BROKERS pointing to an owned Kafka with broker auto-creation disabled"]
    async fn native_default_topic_is_visible_before_admission_returns() {
        let brokers = std::env::var("KAFKA_ADMISSION_TEST_BROKERS").unwrap();
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        for (serial, version) in [None, Some("2.4.0")].into_iter().enumerate() {
            let mut spec = Spec::parse(
                &format!(
                    "kafka://{brokers}/admission_{seed}_{serial}?protocol=debezium&partition-num=3"
                ),
                vec![],
            )
            .unwrap();
            spec.version = version.map(str::to_owned);
            spec.auto_create = false;
            let clients = Clients::open(&spec).unwrap();
            let cluster = clients.cluster().await.unwrap();
            assert_eq!(
                clients.topic_count(&spec.topic, &cluster).await.unwrap(),
                None
            );
            let error = probe_native_options(&spec).await.unwrap_err();
            assert!(error.to_string().contains("auto-create-topic=false"));
            assert_eq!(
                clients.topic_count(&spec.topic, &cluster).await.unwrap(),
                None
            );
            spec.auto_create = true;
            let before = spec.clone();
            probe_native_options(&spec).await.unwrap();
            assert_eq!(spec, before);
            assert_eq!(
                clients.topic_count(&spec.topic, &cluster).await.unwrap(),
                Some(3)
            );
            probe_native_options(&spec).await.unwrap();
            spec.partitions = Some(2);
            probe_native_options(&spec).await.unwrap();
            assert_eq!(
                clients.topic_count(&spec.topic, &cluster).await.unwrap(),
                Some(3)
            );
            spec.partitions = Some(4);
            let error = probe_native_options(&spec).await.unwrap_err();
            assert!(error.is::<retry::Error>());
            assert_eq!(error.to_string(), "[CDC:ErrKafkaInvalidConfig]the number of partition (4) specified in sink-uri is more than that of actual topic (3)");
            assert!(crate::retry::terminal(&error));
            assert_eq!(
                clients.topic_count(&spec.topic, &cluster).await.unwrap(),
                Some(3)
            );
        }
    }

    #[tokio::test]
    async fn native_metadata_admission_sends_kafka_wire_before_reporting_unavailable() {
        for legacy in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let peer = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let length = stream.read_u32().await.unwrap() as usize;
                assert!((8..1 << 20).contains(&length));
                let mut frame = vec![0; length];
                stream.read_exact(&mut frame).await.unwrap();
                assert!(matches!(i16::from_be_bytes([frame[0], frame[1]]), 3 | 18));
            });
            let error = probe_native_metadata(
                &format!("kafka://{address}/events?protocol=avro"),
                None,
                legacy,
            )
            .await
            .unwrap_err();
            let code = if legacy {
                "CDC:ErrKafkaNewProducer"
            } else {
                "CDC:ErrNewKafkaSink"
            };
            assert!(format!("{error:#}").contains(code));
            tokio::time::timeout(Duration::from_secs(2), peer)
                .await
                .unwrap()
                .unwrap();
        }
    }
