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
impl Spec {
    pub(super) fn large_message_policy(&self) -> Option<&crate::large_message::Spec> {
        self.canal
            .as_ref()
            .and_then(|c| c.large_message.as_ref())
            .or(self.open_large_message.as_ref())
            .or(self.simple.as_ref().and_then(|s| s.large_message.as_ref()))
    }

    fn record_limit(&self, raw: &str) -> Result<usize> {
        // max-message-bytes limits batching. An individual row may exceed
        // that budget if it fits on the topic. Keep explicit offload and
        // handle-key-only thresholds, even on a topic with a higher limit.
        let threshold = if self
            .large_message_policy()
            .is_some_and(|p| p.handle_key_only || p.claim_check.is_some())
        {
            self.max_message_bytes
        } else {
            usize::MAX
        };
        adjusted(threshold, raw)
    }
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
        spec.record_limit(&raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_limit_tracks_topic_changes_and_preserves_explicit_overflow_policies() {
        let mut spec =
            Spec::parse("kafka://broker/events?max-message-bytes=262144", vec![]).unwrap();
        assert_eq!(spec.record_limit("524288").unwrap(), 524288 - 128);
        assert_eq!(spec.record_limit("2097152").unwrap(), 2097152 - 128);
        spec.open_large_message = Some(crate::large_message::Spec {
            compression: crate::large_message::Compression::None,
            handle_key_only: true,
            claim_check: None,
        });
        assert_eq!(spec.record_limit("2097152").unwrap(), 262144);
        assert_eq!(spec.record_limit("131072").unwrap(), 131072 - 128);
    }

    #[test]
    fn oversized_acknowledgement_is_distinct_from_local_encoding_failure() {
        for error in [
            KafkaError::MetadataFetch(RDKafkaErrorCode::MessageSizeTooLarge),
            KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge),
        ] {
            let wrapped = delivery_error(anyhow::Error::new(error));
            assert_eq!(
                crate::server::running_error_code(&wrapped),
                "CDC:ErrKafkaSendMessage"
            );
            assert!(wrapped.to_string().contains("ErrKafkaSendMessage"));
        }
        let local = crate::large_message::TooLarge(1024, 512).into();
        assert_eq!(
            crate::server::running_error_code(&local),
            "CDC:ErrMessageTooLarge"
        );
        let timeout = KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut);
        assert!(!oversized_delivery(&timeout.into()));
    }
    #[test]
    fn topic_broker_fallback_and_overhead_boundaries() {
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
