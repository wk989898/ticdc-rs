//! Native default-topic encoder limit; keep the requested binding unchanged.
use super::*;
use rdkafka::admin::ResourceSpecifier;

pub(super) fn adjusted(requested: usize, raw: &str) -> Result<usize> {
    let limit: i64 = raw
        .parse()
        .context("[CDC:ErrKafkaAdminAPI]parse max message bytes")?;
    ensure!(
        limit > 128,
        "[CDC:ErrKafkaInvalidConfig]Kafka max message bytes must exceed 128"
    );
    Ok(requested.min(usize::try_from(limit - 128)?))
}
impl Clients {
    pub(super) async fn configuration(
        self: &Arc<Self>,
        topic: Option<&str>,
        name: &str,
        cluster: &str,
    ) -> Result<Option<String>> {
        let admin = match self.as_ref() {
            Clients::Wire(client) => return client.configuration(topic, name, cluster).await,
            Clients::Auto { admin, .. } => admin,
        };
        let resource = if let Some(topic) = topic {
            ResourceSpecifier::Topic(topic)
        } else {
            let clients = self.clone();
            let controller = tokio::task::spawn_blocking(move || {
                let Clients::Auto { admin, .. } = clients.as_ref() else {
                    unreachable!()
                };
                // SAFETY: the Arc retains the live librdkafka client during this thread-safe query.
                unsafe {
                    rdkafka::bindings::rd_kafka_controllerid(admin.inner().native_ptr(), 5000)
                }
            })
            .await?;
            ensure!(
                controller >= 0,
                "[CDC:ErrKafkaAdminAPI]Kafka controller is unavailable"
            );
            ResourceSpecifier::Broker(controller)
        };
        let mut resources = admin
            .describe_configs(
                &[resource],
                &AdminOptions::new().request_timeout(Some(Duration::from_secs(5))),
            )
            .await?;
        ensure!(
            resources.len() == 1,
            "[CDC:ErrKafkaAdminAPI]unexpected config resource count"
        );
        let resource = resources.pop().unwrap().map_err(KafkaError::AdminOp)?;
        Ok(resource.get(name).and_then(|entry| entry.value.clone()))
    }
    pub(super) async fn message_limit(
        self: &Arc<Self>,
        spec: &Spec,
        cluster: &str,
    ) -> Result<usize> {
        // Native falls back on a missing topic entry or any topic-config query error.
        let topic = self
            .configuration(Some(&spec.topic), "max.message.bytes", cluster)
            .await;
        let raw = match topic {
            Ok(Some(value)) => value,
            _ => self
                .configuration(None, "message.max.bytes", cluster)
                .await?
                .context("[CDC:ErrKafkaAdminAPI]Kafka broker message.max.bytes not found")?,
        };
        adjusted(spec.max_message_bytes, &raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pinned_go_topic_broker_fallback_and_overhead_boundaries() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-limits-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 160);
        for case in cases.as_array().unwrap() {
            let raw = if case["exists"] == true && case["topic"] != "" {
                case["topic"].as_str().unwrap()
            } else {
                case["broker"].as_str().unwrap()
            };
            let result = adjusted(case["requested"].as_u64().unwrap() as usize, raw);
            assert_eq!(result.is_err(), case["error"] == true, "{case}");
            if let Ok(effective) = result {
                assert_eq!(
                    effective as u64,
                    case["effective"].as_u64().unwrap(),
                    "{case}"
                );
            }
        }
        for value in ["0", "128", "-1", "9223372036854775808"] {
            assert!(adjusted(1024, value).is_err());
        }
    }
}
