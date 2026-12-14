use super::*;

#[tokio::test]
#[ignore = "requires owned KAFKA_ADMISSION_TEST_BROKERS and KAFKA_SUBSET_TEST_SQL services"]
async fn native_subset_retains_physical_partition_and_feed_fences() -> Result<()> {
    let brokers = std::env::var("KAFKA_ADMISSION_TEST_BROKERS")?;
    let registry = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&std::env::var("KAFKA_SUBSET_TEST_SQL")?)
        .await?;
    for ddl in [
        "CREATE DATABASE IF NOT EXISTS tidb_cdc",
        "CREATE TABLE IF NOT EXISTS tidb_cdc.kafka_feeds (feed VARBINARY(512) PRIMARY KEY, cluster_id VARCHAR(128) NOT NULL) ENGINE=InnoDB",
        "CREATE TABLE IF NOT EXISTS tidb_cdc.kafka_topics (cluster_id VARBINARY(128), topic VARBINARY(249), feed VARBINARY(512) NOT NULL, partitions INT NOT NULL, PRIMARY KEY(cluster_id,topic)) ENGINE=InnoDB",
    ] {
        sqlx::query(ddl).execute(&registry).await?;
    }
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()?;
    let mut cases = Vec::new();
    for version in [None, Some("2.4.0")] {
        let topic = format!("subset_{}", uuid::Uuid::new_v4().simple());
        let feed = format!("feed_{topic}");
        let mut spec = Spec::parse(
            &format!("kafka://{brokers}/{topic}?protocol=debezium&partition-num=3"),
            vec![],
        )?;
        spec.version = version.map(str::to_owned);
        let clients = Clients::open(&spec)?;
        let cluster = clients.cluster().await?;
        assert_eq!(clients.ensure_topic(&spec, &topic, &cluster).await?, 3);
        spec.partitions = Some(2);
        probe_native_options(&spec).await?;
        let kafka = Kafka::connect(spec.clone(), &feed, registry.clone()).await?;
        assert_eq!(kafka.ensure_topic(&topic).await?, 2);
        let physical: i32 = sqlx::query_scalar(
            "SELECT partitions FROM tidb_cdc.kafka_topics WHERE cluster_id=? AND topic=?",
        )
        .bind(&cluster)
        .bind(&topic)
        .fetch_one(&registry)
        .await?;
        assert_eq!(physical, 3);
        let error =
            match Kafka::connect(spec.clone(), &format!("other_{feed}"), registry.clone()).await {
                Ok(_) => panic!("another feed reused the owned topic"),
                Err(error) => error,
            };
        assert!(error.is::<Fatal>() && error.to_string().contains("belongs to another feed"));
        for result in admin
            .create_partitions(
                &[rdkafka::admin::NewPartitions::new(&topic, 5)],
                &AdminOptions::new().operation_timeout(Some(Duration::from_secs(5))),
            )
            .await?
        {
            result.map_err(|(_, code)| KafkaError::AdminOp(code))?;
        }
        for _ in 0..50 {
            if clients.topic_count(&topic, &cluster).await? == Some(5) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(clients.topic_count(&topic, &cluster).await?, Some(5));
        let error = kafka.ensure_topic(&topic).await.unwrap_err();
        assert!(error.is::<Fatal>() && error.to_string().contains("changed partition count: 3->5"));
        spec.partitions = Some(6);
        let error = probe_native_options(&spec).await.unwrap_err();
        assert!(error.is::<retry::Error>());
        assert_eq!(error.to_string(), "[CDC:ErrKafkaInvalidConfig]the number of partition (6) specified in sink-uri is more than that of actual topic (5)");
        spec.partitions = None;
        assert_eq!(clients.ensure_topic(&spec, &topic, &cluster).await?, 5);
        let saved: i32 = sqlx::query_scalar(
            "SELECT partitions FROM tidb_cdc.kafka_topics WHERE cluster_id=? AND topic=?",
        )
        .bind(&cluster)
        .bind(&topic)
        .fetch_one(&registry)
        .await?;
        assert_eq!(saved, 3);
        cases.push(serde_json::json!({"version":version,"physical":physical,"selected":2,
            "expanded":5,"saved_after_rejection":saved,"other_feed_rejected":true,"too_many_rejected":true}));
    }
    println!(
        "KAFKA_SUBSET_RECEIPT {}",
        serde_json::json!({"cases":cases})
    );
    registry.close().await;
    Ok(())
}
