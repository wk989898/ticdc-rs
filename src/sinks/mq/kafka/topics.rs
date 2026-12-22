//! Shared default-topic admission and delivery readiness checks.
use super::*;

pub(super) struct TopicMetadata {
    pub(super) partitions: i32,
    pub(super) wire: Option<crate::kafka_wire::Metadata>,
}

impl Clients {
    #[cfg(test)]
    pub(super) async fn topic_count(
        self: &Arc<Self>,
        topic: &str,
        cluster: &str,
    ) -> Result<Option<i32>> {
        Ok(self
            .topic_metadata(topic, cluster)
            .await?
            .map(|topic| topic.partitions))
    }

    async fn topic_metadata(
        self: &Arc<Self>,
        topic: &str,
        cluster: &str,
    ) -> Result<Option<TopicMetadata>> {
        let clients = self.clone();
        let producer = match clients.as_ref() {
            Clients::Wire(client) => {
                let metadata = client.metadata(Some(topic)).await?;
                crate::kafka_wire::check_cluster(&metadata, cluster)?;
                return Ok(metadata.count(topic)?.map(|partitions| TopicMetadata {
                    partitions,
                    wire: Some(metadata),
                }));
            }
            Clients::Auto { producer, .. } => producer.clone(),
        };
        let topic = topic.to_string();
        let cluster = cluster.to_owned();
        tokio::task::spawn_blocking(move || -> Result<Option<TopicMetadata>> {
            let metadata = producer
                .client()
                .fetch_metadata(Some(&topic), Duration::from_secs(5))?;
            let actual = producer
                .client()
                .fetch_cluster_id(Duration::from_secs(5))
                .ok_or(KafkaError::MetadataFetch(
                    RDKafkaErrorCode::OperationTimedOut,
                ))
                .context("Kafka cluster ID is unavailable after metadata refresh")?;
            if actual != cluster {
                return Err(Fatal(
                    "Kafka cluster identity changed; refusing to reuse progress".into(),
                )
                .into());
            }
            let Some(topic) = metadata.topics().iter().find(|t| t.name() == topic) else {
                return Ok(None);
            };
            if let Some(error) = topic.error() {
                if RDKafkaErrorCode::from(error) == RDKafkaErrorCode::UnknownTopicOrPartition {
                    return Ok(None);
                }
                return Err(KafkaError::MetadataFetch(RDKafkaErrorCode::from(error)).into());
            }
            ensure!(
                !topic.partitions().is_empty(),
                "Kafka topic has no partitions"
            );
            Ok(Some(TopicMetadata {
                partitions: topic.partitions().len() as i32,
                wire: None,
            }))
        })
        .await?
    }
    pub(super) async fn ensure_topic(
        self: &Arc<Self>,
        spec: &Spec,
        topic: &str,
        cluster: &str,
    ) -> Result<i32> {
        Ok(self
            .ensure_topic_metadata(spec, topic, cluster)
            .await?
            .partitions)
    }

    pub(super) async fn ensure_topic_metadata(
        self: &Arc<Self>,
        spec: &Spec,
        topic: &str,
        cluster: &str,
    ) -> Result<TopicMetadata> {
        topic_name(topic)?;
        let actual = match self.topic_metadata(topic, cluster).await? {
            Some(metadata) => metadata,
            None => {
                ensure!(
                    spec.auto_create,
                    "Kafka topic {topic} is missing and auto-create-topic=false"
                );
                self.validate_replication_factor(spec, cluster).await?;
                let count = spec.partitions.unwrap_or(3);
                let clients = self.clone();
                let results = match clients.as_ref() {
                    Clients::Wire(client) => client
                        .create(topic, spec, cluster)
                        .await
                        .map(|()| Vec::new()),
                    Clients::Auto { admin, .. } => admin
                        .create_topics(
                            &[NewTopic::new(
                                topic,
                                count,
                                TopicReplication::Fixed(spec.replication_factor),
                            )],
                            &AdminOptions::new().operation_timeout(Some(Duration::from_secs(5))),
                        )
                        .await
                        .map_err(anyhow::Error::from),
                };
                for result in results? {
                    if let Err((_, error)) = result {
                        if error != RDKafkaErrorCode::TopicAlreadyExists {
                            let error = KafkaError::AdminOp(error).into();
                            return Err(error);
                        }
                    }
                }
                self.wait_for_created_topic(topic, cluster).await?
            }
        };
        topic_dimensions::selected(spec.partitions, actual.partitions)?;
        Ok(actual)
    }

    pub(super) async fn wait_for_created_topic(
        self: &Arc<Self>,
        topic: &str,
        cluster: &str,
    ) -> Result<TopicMetadata> {
        // The controller can acknowledge CreateTopics before brokers publish
        // the partition metadata. Allow the same five seconds as creation.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(metadata) = self.topic_metadata(topic, cluster).await? {
                return Ok(metadata);
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "created Kafka topic {topic} did not become visible"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}
