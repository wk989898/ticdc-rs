//! Kafka delivery acknowledgements fence durable source progress. Topic metadata
//! is committed independently before the first record is sent to that topic.
pub(crate) mod acks;
pub(crate) mod client_id;
mod ddl_route;
mod debezium_delivery;
mod limits;
pub(crate) mod replication;
pub(crate) mod retry;
pub(crate) mod sasl;
pub(crate) mod security;
mod simple_delivery;
pub(crate) mod string_options;
#[cfg(test)]
pub(crate) use simple_delivery::simple_view_metadata;
pub(crate) mod timeouts;
pub(crate) mod topic_dimensions;
mod topics;

pub(crate) fn is_kafka(uri: &str) -> bool {
    uri.starts_with("kafka://") || uri.starts_with("kafka+ssl://")
}

use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    codec::Table,
    ddl::Fatal,
    filter::{Filter, Spec as FilterSpec},
    message::Message,
    mq::topic_group::{Broker, Member, Topic},
    mq::Route,
    open::Frame,
    replica_validation::DdlDispatchRule,
};
use anyhow::{ensure, Context, Result};
use futures_util::{stream::FuturesUnordered, StreamExt, TryStreamExt};
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::{ClientContext, DefaultClientContext},
    config::ClientConfig,
    error::{KafkaError, RDKafkaErrorCode},
    producer::{FutureProducer, FutureRecord, Producer},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::MySqlPool;
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

/// Native sink admission opens a broker client before constructing its encoder.
/// This probe shares no SQL registry or durable delivery state with a worker.
#[cfg(test)]
pub(crate) async fn probe_native_metadata(
    uri: &str,
    replica: Option<&Value>,
    legacy_errors: bool,
) -> Result<()> {
    probe_native_metadata_at(uri, replica, legacy_errors, None).await
}
pub(crate) async fn probe_native_metadata_at(
    uri: &str,
    replica: Option<&Value>,
    legacy_errors: bool,
    identity: Option<(&str, &client_id::Identity)>,
) -> Result<()> {
    let (failure, no_brokers) = if legacy_errors {
        (
            "[CDC:ErrKafkaNewProducer]Kafka metadata admission failed",
            "[CDC:ErrKafkaNewProducer]Kafka metadata has no brokers",
        )
    } else {
        (
            "[CDC:ErrNewKafkaSink]Kafka metadata admission failed",
            "[CDC:ErrNewKafkaSink]Kafka metadata has no brokers",
        )
    };
    let parsed = crate::compat::uri::Uri::parse(uri)?;
    retry::configured(&parsed)?;
    let acknowledgements = acks::Bound::bind(&parsed)?;
    sasl::bind(&parsed)?;
    topic_dimensions::Bound::bind(&parsed)?
        .configured(replica.map(|value| &value["sink"]["kafka_config"]))?;
    let client_id = client_id::configured(uri, replica.map(|v| &v["sink"]["kafka_config"]))?;
    let client_id = if let Some((address, identity)) = identity {
        identity.resolve(address, &client_id)?
    } else {
        client_id
    };
    let io_timeouts =
        timeouts::Spec::configured(&parsed, replica.map(|v| &v["sink"]["kafka_config"]))?
            .unwrap_or_default();
    acknowledgements.configured(replica.map(|v| &v["sink"]["kafka_config"]))?;
    let sasl = sasl::Options::configured(&parsed, replica.map(|v| &v["sink"]["kafka_config"]))?;
    let security = security::Spec::parse(uri, replica.map(|v| &v["sink"]["kafka_config"]))?;
    let uri = parsed;
    ensure!(
        matches!(uri.scheme.as_str(), "kafka" | "kafka+ssl"),
        "[CDC:ErrRustUnsupportedFeature]Kafka metadata admission currently requires kafka://"
    );
    let brokers = String::from_utf8(uri.host.clone())
        .context("[CDC:ErrKafkaInvalidConfig]invalid Kafka brokers")?;
    let version = string_options::configured(
        &uri,
        replica.map(|value| &value["sink"]["kafka_config"]),
        "kafka-version",
        "kafka_version",
    )?;
    let selected = version
        .as_deref()
        .map(string_options::parse_version)
        .transpose()?;
    if let Some(version) = selected {
        ensure!(
            version.0 >= [0, 8, 2, 0],
            "[CDC:ErrKafkaInvalidConfig]Kafka version must be at least0.8.2.0"
        );
    }
    crate::kafka_wire::Client::probe_authenticated(
        &brokers,
        security.as_ref(),
        selected,
        &client_id,
        io_timeouts,
        Some(&sasl),
    )?
    .metadata(None)
    .await
    .and_then(|metadata| {
        ensure!(metadata.has_brokers(), "{no_brokers}");
        Ok(())
    })
    .context(failure)
}

/// Native admission also makes the default topic visible before a caller can
/// start consumers. It writes no SQL sink binding or ownership registry.
pub(crate) async fn probe_native_options(spec: &Spec) -> Result<()> {
    let clients = Clients::open(spec)?;
    let cluster = clients.cluster().await?;
    clients.message_limit(spec, &cluster).await?;
    clients.ensure_topic(spec, &spec.topic, &cluster).await?;
    if let Some(cfg) = &spec.avro {
        crate::avro::Registry::from_config(cfg).await?;
    }
    Ok(())
}

pub(crate) fn oversized_delivery(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<KafkaError>()
        .and_then(KafkaError::rdkafka_error_code)
        == Some(RDKafkaErrorCode::MessageSizeTooLarge)
}

fn delivery_error(error: anyhow::Error) -> anyhow::Error {
    if oversized_delivery(&error) {
        error.context("[CDC:ErrKafkaSendMessage]Kafka rejected an oversized message")
    } else {
        error
    }
}

pub fn unavailable(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<KafkaError>()
        .and_then(|error| {
            if let KafkaError::AdminOp(code) = error {
                Some(*code)
            } else {
                error.rdkafka_error_code()
            }
        })
        .is_some_and(|code| {
            matches!(
                code,
                RDKafkaErrorCode::BrokerTransportFailure
                    | RDKafkaErrorCode::AllBrokersDown
                    | RDKafkaErrorCode::OperationTimedOut
                    | RDKafkaErrorCode::RequestTimedOut
                    | RDKafkaErrorCode::NetworkException
                    | RDKafkaErrorCode::BrokerNotAvailable
                    | RDKafkaErrorCode::LeaderNotAvailable
                    | RDKafkaErrorCode::NotLeaderForPartition
                    | RDKafkaErrorCode::ReplicaNotAvailable
                    | RDKafkaErrorCode::NotController
            )
        })
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub brokers: String,
    pub topic: String,
    pub partitions: Option<i32>,
    pub replication_factor: i32,
    pub auto_create: bool,
    pub max_message_bytes: usize,
    pub max_batch_size: usize,
    pub delivery_timeout_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeouts: Option<timeouts::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_retry: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_acks: Option<i16>,
    pub routes: Vec<Route>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<security::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sasl: Option<sasl::Options>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canal: Option<crate::canal::Config>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ddl_dispatch_rule: Option<DdlDispatchRule>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_large_message: Option<crate::large_message::Spec>,
    #[serde(default, skip_serializing_if = "crate::open::Config::is_default")]
    pub open: crate::open::Config,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simple: Option<crate::simple::Config>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avro: Option<Box<crate::avro::Config>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debezium: Option<Box<crate::debezium::Config>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_router: Option<crate::mq_route::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_selectors: Option<crate::column_selector::Spec>,
    #[serde(
        default,
        skip_serializing_if = "crate::kafka_compression::Compression::is_none"
    )]
    pub compression: crate::kafka_compression::Compression,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub client_id: String,
    #[serde(skip)]
    runtime_client_id: Option<Arc<str>>,
}
impl Spec {
    pub fn parse(uri: &str, routes: Vec<Route>) -> Result<Self> {
        Self::parse_options(uri, routes, None, None, None)
    }

    pub(crate) fn parse_native(uri: &str, replica: &Value) -> Result<Self> {
        let configured_protocol = replica["sink"]["protocol"].as_str().unwrap_or_default();
        let parsed = crate::compat::uri::Uri::parse(uri)?;
        let value = parsed.get("protocol");
        let protocol = if value.is_empty() {
            configured_protocol
        } else {
            std::str::from_utf8(value).context("invalid Kafka protocol")?
        };
        let protocol =
            crate::replica_validation::protocol(protocol).context("unknown Kafka protocol")?;
        Self::parse_options(
            uri,
            vec![],
            Some(protocol),
            Some(&replica["sink"]["kafka_config"]),
            replica["sink"]["ddl_dispatch_rule"].as_str(),
        )
    }

    fn parse_options(
        uri: &str,
        routes: Vec<Route>,
        native_protocol: Option<&str>,
        configured: Option<&Value>,
        configured_ddl_rule: Option<&str>,
    ) -> Result<Self> {
        let rest = uri
            .strip_prefix("kafka://")
            .or_else(|| uri.strip_prefix("kafka+ssl://"))
            .context("sink-uri must use kafka:// or kafka+ssl://")?;
        let (brokers, path) = rest
            .split_once('/')
            .context("Kafka URI requires a topic path")?;
        ensure!(
            !brokers.is_empty()
                && !brokers.contains(['@', '?', '#'])
                && brokers
                    .split(',')
                    .all(|b| !b.is_empty() && !b.chars().any(char::is_whitespace)),
            "invalid Kafka broker list"
        );
        let url = reqwest::Url::parse(&format!("http://placeholder/{path}"))?;
        ensure!(
            url.fragment().is_none(),
            "Kafka URI fragments are unsupported"
        );
        let parsed = crate::compat::uri::Uri::parse(uri)?;
        let max_retry = retry::configured(&parsed)?;
        let acknowledgements = acks::Bound::bind(&parsed)?;
        sasl::bind(&parsed)?;
        let dimensions = topic_dimensions::Bound::bind(&parsed)?.configured(configured)?;
        let client_id = client_id::configured(uri, configured)?;
        let auto_create = acknowledgements.auto_create(configured)?;
        let timeouts = timeouts::Spec::configured(&parsed, configured)?;
        let required_acks = acknowledgements.configured(configured)?;
        let sasl = sasl::Options::configured(&parsed, configured)?;
        let mut spec = Self {
            brokers: brokers.into(),
            topic: url.path().trim_start_matches('/').into(),
            partitions: dimensions.partitions,
            replication_factor: dimensions.replication_factor,
            auto_create,
            max_message_bytes: 10 * 1024 * 1024,
            max_batch_size: 16,
            delivery_timeout_ms: 10000,
            timeouts,
            max_retry,
            required_acks,
            routes,
            version: string_options::configured(
                &parsed,
                configured,
                "kafka-version",
                "kafka_version",
            )?,
            tls: security::Spec::parse(uri, configured)?,
            sasl: sasl.enabled().then_some(sasl),
            canal: None,
            ddl_dispatch_rule: None,
            open_large_message: None,
            open: crate::open::Config::default(),
            simple: None,
            avro: None,
            debezium: None,
            native_router: None,
            column_selectors: None,
            compression: crate::kafka_compression::Compression::native(
                string_options::configured(&parsed, configured, "compression", "compression")?
                    .as_deref()
                    .unwrap_or("none"),
            ),
            client_id,
            runtime_client_id: None,
        };
        let mut protocol = native_protocol.unwrap_or("open-protocol").to_string();
        let mut canal = crate::canal::Config::default();
        canal.bind_output_row_key(uri)?;
        let mut simple = crate::simple::Config::default();
        let mut avro = crate::avro::Config::default();
        if let Some(codec) = configured
            .map(|kafka| &kafka["codec_config"])
            .filter(|_| protocol == "avro")
        {
            avro.include_before_value = codec["avro_include_before_value"]
                .as_bool()
                .unwrap_or(false);
            avro.watermark = codec["avro_enable_watermark"].as_bool().unwrap_or(false);
            canal.enable_tidb_extension = codec["enable_tidb_extension"].as_bool().unwrap_or(false);
            if let Some(mode) = codec["avro_decimal_handling_mode"].as_str() {
                avro.decimal = mode.into();
            }
            if let Some(mode) = codec["avro_bigint_unsigned_handling_mode"].as_str() {
                avro.unsigned = mode.into();
            }
        }
        let mut debezium = crate::debezium::Config::default();
        let native_limits = if native_protocol.is_some() {
            let mut limits = crate::codec_config::Limits::default();
            limits.apply(&crate::compat::uri::Uri::parse(uri)?, configured)?;
            limits.validate()?;
            spec.max_message_bytes = usize::try_from(limits.max_message_bytes)?;
            spec.max_batch_size = usize::try_from(limits.max_batch_size)?;
            Some(limits)
        } else {
            None
        };
        let mut seen = BTreeSet::new();
        for (key, value) in url.query_pairs() {
            if matches!(key.as_ref(), "output-row-key" | "ddl-dispatch-rule") {
                continue;
            }
            if timeouts::KEYS.contains(&key.as_ref())
                || matches!(
                    key.as_ref(),
                    "max-retry"
                        | "required-acks"
                        | "auto-create-topic"
                        | "partition-num"
                        | "replication-factor"
                )
            {
                continue;
            }
            if security::KEYS.contains(&key.as_ref())
                || sasl::KEYS.contains(&key.as_ref())
                || matches!(
                    key.as_ref(),
                    "kafka-client-id" | "kafka-version" | "compression"
                )
            {
                continue;
            }
            // Native URL.Query.Get uses the first protocol and ignores an
            // empty value. It was resolved against the config before parsing
            // protocol-specific encoder options, without rewriting the URI.
            if native_protocol.is_some() && key == "protocol" {
                continue;
            }
            if native_limits.is_some()
                && matches!(key.as_ref(), "max-message-bytes" | "max-batch-size")
            {
                continue;
            }
            if key == "only-output-updated-columns"
                && matches!(
                    native_protocol
                        .map(str::as_bytes)
                        .unwrap_or_else(|| parsed.get("protocol")),
                    b"" | b"open-protocol"
                )
            {
                continue;
            }
            ensure!(seen.insert(key.to_string()), "duplicate Kafka option {key}");
            match key.as_ref() {
                "protocol" => protocol = value.to_string(),
                "schema-registry" => avro.registry = value.to_string(),
                "debezium-include-start-ts" => debezium.include_start_ts = value.parse()?,
                "debezium-disable-schema" => debezium.disable_schema = value.parse()?,
                "debezium-binary-handling-mode"
                | "debezium-decimal-handling-mode"
                | "debezium-bigint-unsigned-handling-mode" => {}
                "avro-decimal-handling-mode" => avro.decimal = value.to_string(),
                "avro-bigint-unsigned-handling-mode" => avro.unsigned = value.to_string(),
                "avro-enable-watermark" => avro.watermark = value.parse()?,
                "avro-include-before-value" => avro.include_before_value = value.parse()?,
                "simple-include-start-ts" => simple.include_start_ts = Some(value.parse()?),
                "encoding-format" if !value.is_empty() => {
                    simple.encoding_format = value.to_string()
                }
                "encoding-format" => {}
                "enable-tidb-extension" => canal.enable_tidb_extension = value.parse()?,
                "only-output-updated-columns" => {
                    canal.only_output_updated_columns = value.parse()?
                }
                "content-compatible" => canal.content_compatible = value.parse()?,
                "max-message-bytes" => spec.max_message_bytes = value.parse()?,
                "max-batch-size" => spec.max_batch_size = value.parse()?,
                "delivery-timeout-ms" => spec.delivery_timeout_ms = value.parse()?,
                _ => anyhow::bail!("unsupported Kafka sink option {key}"),
            }
        }
        debezium.handling =
            crate::debezium::Handling::configured(&parsed, &Value::Null, protocol == "debezium")?;
        let rule = match parsed.query.get(b"ddl-dispatch-rule".as_slice()) {
            Some(_) => Some(std::str::from_utf8(parsed.get("ddl-dispatch-rule"))?),
            None => configured_ddl_rule,
        };
        spec.ddl_dispatch_rule = rule
            .map(|rule| DdlDispatchRule::parse(rule, &parsed.scheme, &protocol))
            .transpose()?;
        let simple = simple.for_protocol(Some(protocol.as_str()));
        match protocol.as_str() {
            "canal-json" => spec.canal = Some(canal),
            "simple" => spec.simple = simple,
            "debezium" | "debezium-avro" => {
                if protocol == "debezium-avro" {
                    avro.validate()?;
                    debezium.avro = Some(Box::new(avro));
                }
                debezium.extension = canal.enable_tidb_extension;
                spec.debezium = Some(Box::new(debezium));
            }
            "avro" => {
                avro.extension = canal.enable_tidb_extension;
                spec.avro = Some(Box::new(avro));
            }
            "open-protocol" => {
                ensure!(
                    !seen.iter().any(|s| matches!(
                        s.as_str(),
                        "enable-tidb-extension" | "content-compatible"
                    )),
                    "Canal-JSON options require protocol=canal-json"
                );
                spec.open = crate::open::Config::configured(uri, None)?;
            }
            _ => anyhow::bail!("unsupported Kafka protocol {protocol}"),
        }
        ensure!(
            protocol == "debezium" || !seen.contains("debezium-include-start-ts"),
            "debezium-include-start-ts requires protocol=debezium"
        );
        ensure!(
            protocol == "debezium" || !seen.contains("debezium-disable-schema"),
            "debezium-disable-schema requires protocol=debezium"
        );
        ensure!(
            protocol == "avro" || !seen.contains("avro-include-before-value"),
            "avro-include-before-value requires protocol=avro"
        );
        ensure!(
            matches!(protocol.as_str(), "avro" | "debezium-avro")
                || !seen
                    .iter()
                    .any(|k| k.starts_with("avro-") || k == "schema-registry"),
            "Avro options require protocol=avro"
        );
        ensure!(
            matches!(protocol.as_str(), "canal-json" | "open-protocol")
                || !seen.iter().any(|k| matches!(
                    k.as_str(),
                    "only-output-updated-columns" | "content-compatible"
                )),
            "Canal-JSON options require protocol=canal-json"
        );
        ensure!(
            protocol == "simple" || !seen.contains("simple-include-start-ts"),
            "simple-include-start-ts requires protocol=simple"
        );
        ensure!(
            protocol == "simple" || !seen.contains("encoding-format"),
            "encoding-format requires protocol=simple"
        );
        spec.validate()?;
        Ok(spec)
    }
    pub(crate) fn for_capture(
        &self,
        address: &str,
        identity: Option<&client_id::Identity>,
    ) -> Result<Self> {
        let mut effective = self.clone();
        effective.runtime_client_id = identity
            .map(|identity| identity.resolve(address, &self.client_id))
            .transpose()?
            .map(Arc::from);
        effective.validate()?;
        Ok(effective)
    }
    pub(crate) fn client_id(&self) -> &str {
        if !self.client_id.is_empty() {
            &self.client_id
        } else {
            self.runtime_client_id
                .as_deref()
                .filter(|id| !id.is_empty())
                .unwrap_or("ticdc-rs")
        }
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.ddl_dispatch_rule.is_none() || self.canal.is_some(),
            "ddl-dispatch-rule requires protocol=canal-json"
        );
        ensure!(
            self.open.is_default()
                || (self.canal.is_none()
                    && self.simple.is_none()
                    && self.avro.is_none()
                    && self.debezium.is_none()),
            "Open row settings conflict with another Kafka protocol"
        );
        if let Some(value) = self.required_acks {
            ensure!(
                matches!(value, -1..=1),
                retry::Error::invalid(format!(
                    "invalid required acks {value}, only support these values: 0(NoResponse), 1(WaitForLocal) and -1(WaitForAll)"
                ))
            );
        }
        ensure!(
            self.max_retry.unwrap_or_default() <= i64::MAX as u64,
            "[CDC:ErrKafkaInvalidConfig]max-retry exceeds the native signed integer range"
        );
        client_id::validate(&self.client_id)?;
        client_id::validate(self.runtime_client_id.as_deref().unwrap_or_default())?;
        if let Some(tls) = &self.tls {
            tls.validate()?;
        }
        if let Some(sasl) = &self.sasl {
            ensure!(
                sasl.oauth.msk.is_none() || self.tls.as_ref().is_some_and(|t| t.enabled),
                "AWS MSK IAM requires TLS"
            );
            sasl.validate_runtime()?;
        }
        if let Some(version) = &self.version {
            ensure!(
                string_options::parse_version(version)?.0 >= [0, 8, 2, 0],
                "Kafka version must be at least 0.8.2.0"
            );
        }
        self.compression.validate(self.version.as_deref())?;
        if self.debezium.is_some() {
            ensure!(
                self.canal.is_none()
                    && self.simple.is_none()
                    && self.avro.is_none()
                    && self.open_large_message.is_none(),
                "Debezium settings conflict with another Kafka protocol"
            );
        }
        if let Some(avro) = &self.avro {
            ensure!(
                self.canal.is_none() && self.simple.is_none() && self.open_large_message.is_none(),
                "Avro settings conflict with another Kafka protocol"
            );
            avro.validate()?;
        }
        if let Some(simple) = &self.simple {
            ensure!(
                self.canal.is_none() && self.open_large_message.is_none(),
                "Simple settings conflict with another Kafka protocol"
            );
            simple.validate()?;
        }
        if let Some(large) = &self.open_large_message {
            ensure!(
                self.canal.is_none(),
                "Open Protocol large-message settings conflict with Canal-JSON"
            );
            large.validate_open()?;
        }
        if let Some(config) = &self.canal {
            if let Some(large) = &config.large_message {
                large.validate(config.enable_tidb_extension)?;
            }
        }
        if let Some(spec) = &self.column_selectors {
            spec.compile(self.native_router.as_ref())?;
        }
        topic_name(&self.topic)?;
        if let Some(router) = &self.native_router {
            router.compile_for_codec(false, self.avro.is_some())?;
        }
        topic_dimensions::validate(self.partitions, self.replication_factor)?;
        crate::codec_config::validate_sizes(self.max_message_bytes, self.max_batch_size)?;
        if let Some(timeouts) = self.timeouts {
            timeouts.validate()?;
        }
        ensure!(
            (2000..=600000).contains(&self.delivery_timeout_ms),
            "delivery-timeout-ms must be 2000..600000"
        );
        for route in &self.routes {
            FilterSpec {
                rules: route.matcher.clone(),
                case_sensitive: true,
            }
            .compile()?;
            let sample = route
                .topic
                .replace("{schema}", "db")
                .replace("{table}", "t");
            topic_name(&sample)?;
        }
        Ok(())
    }
}
fn topic_name(topic: &str) -> Result<()> {
    ensure!(
        !topic.is_empty()
            && topic.len() <= 249
            && !matches!(
                topic,
                "." | ".." | "__consumer_offsets" | "__transaction_state"
            )
            && topic
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c)),
        "invalid or reserved Kafka topic name {topic}"
    );
    Ok(())
}
enum Clients {
    Auto {
        producer: FutureProducer<ProducerMetrics>,
        admin: AdminClient<DefaultClientContext>,
    },
    Wire(Box<crate::kafka_wire::Client>),
}

#[derive(Default)]
struct ProducerMetrics(Mutex<ProducerStatistics>);

#[derive(Default)]
struct ProducerStatistics {
    requests: std::collections::HashMap<String, u64>,
    messages: std::collections::HashMap<(String, i32), MessageTransmissions>,
}

#[derive(Default)]
struct MessageTransmissions {
    enqueued: u64,
    transmitted: u64,
    reported_excess: u64,
}

impl MessageTransmissions {
    fn observe(&mut self, enqueued: u64, transmitted: u64) -> u64 {
        if enqueued < self.enqueued || transmitted < self.transmitted {
            self.reported_excess = 0;
        }
        self.enqueued = enqueued;
        self.transmitted = transmitted;
        // Queued first sends can mask repeats. Report only increases in the
        // observed lower bound, even when new enqueues temporarily reduce it.
        let excess = transmitted.saturating_sub(enqueued);
        let delta = excess.saturating_sub(self.reported_excess);
        self.reported_excess = self.reported_excess.max(excess);
        delta
    }
}

impl ClientContext for ProducerMetrics {
    fn stats(&self, statistics: rdkafka::Statistics) {
        let mut previous = self.0.lock().unwrap();
        let mut retries = 0_u64;
        for (name, broker) in statistics.brokers {
            let last = previous
                .requests
                .insert(name, broker.txretries)
                .unwrap_or_default();
            retries = retries.saturating_add(
                broker
                    .txretries
                    .checked_sub(last)
                    .unwrap_or(broker.txretries),
            );
        }
        let mut retransmitted = 0_u64;
        for (topic, stats) in statistics.topics {
            for (partition, counters) in stats.partitions {
                let tracker = previous
                    .messages
                    .entry((topic.clone(), partition))
                    .or_default();
                retransmitted =
                    retransmitted.saturating_add(tracker.observe(counters.msgs, counters.txmsgs));
            }
        }
        crate::ticdc_metrics::operations::broker_retries("kafka", "librdkafka_request", retries);
        crate::ticdc_metrics::operations::broker_retransmitted(
            "kafka",
            "librdkafka",
            retransmitted,
        );
    }
}

struct ReadyTopic {
    clients: Arc<Clients>,
    count: i32,
    physical_count: i32,
    wire: Option<crate::kafka_wire::Metadata>,
}

const PRODUCE_CONCURRENCY: usize = 8;

fn routing_image_empty(row: &crate::cdcpb::event::Row) -> bool {
    if row.op_type == 2 {
        row.old_value.is_empty()
    } else {
        row.value.is_empty()
    }
}

// Bound both producer queue residency and retry scope per partition.
// Reserve space for record headers, compression overhead and the batch.
fn batch_count(packets: &[Message], limit: usize) -> usize {
    // Fit a complete 256-row broker window when messages are small.
    // Claims and large messages still use the single-packet path.
    let mut remaining = limit.min(256 << 10).saturating_sub(256);
    let mut count = 0;
    for packet in packets.iter().take(256) {
        let cost = packet.key.len() + packet.value.len() + 64;
        if packet.claim.is_some() || cost > remaining {
            break;
        }
        remaining -= cost;
        count += 1;
    }
    count.max(1)
}

impl Clients {
    async fn cluster(&self) -> Result<String> {
        match self {
            Clients::Wire(client) => Ok(client.metadata(None).await?.cluster),
            Clients::Auto { producer, .. } => {
                let probe = producer.clone();
                tokio::task::spawn_blocking(move || {
                    probe.client().fetch_cluster_id(Duration::from_secs(5))
                })
                .await?
                .ok_or(KafkaError::MetadataFetch(
                    RDKafkaErrorCode::OperationTimedOut,
                ))
                .context("Kafka cluster ID is unavailable")
            }
        }
    }
    fn open(spec: &Spec) -> Result<Arc<Self>> {
        if let Some(version) = &spec.version {
            return Ok(Arc::new(Self::Wire(Box::new(
                crate::kafka_wire::Client::new(spec, version)?,
            ))));
        }
        if spec.tls.is_some()
            || spec.sasl.is_some()
            || spec.timeouts.is_some()
            || spec.max_retry.is_some()
            || spec.required_acks.is_some()
            || spec.native_router.is_some()
        {
            return Ok(Arc::new(Self::Wire(Box::new(
                crate::kafka_wire::Client::automatic(spec)?,
            ))));
        }
        let mut options = ClientConfig::new();
        options
            .set("bootstrap.servers", &spec.brokers)
            .set("client.id", spec.client_id())
            .set("compression.codec", spec.compression.name())
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("allow.auto.create.topics", "false")
            .set("statistics.interval.ms", "10000")
            .set("delivery.timeout.ms", spec.delivery_timeout_ms.to_string())
            .set(
                "request.timeout.ms",
                (spec.delivery_timeout_ms / 2).min(5000).to_string(),
            )
            .set("linger.ms", "1")
            .set(
                "message.max.bytes",
                // The encoder accounts for native 36-byte overhead. librdkafka
                // reserves its larger worst-case record header separately.
                crate::codec_config::transport_max_bytes(spec.max_message_bytes).to_string(),
            );
        Ok(Arc::new(Self::Auto {
            producer: options.create_with_context(ProducerMetrics::default())?,
            admin: options.create()?,
        }))
    }
}
fn reconnectable(error: &anyhow::Error) -> bool {
    unavailable(error)
        || error.downcast_ref::<KafkaError>().is_some_and(|error| {
            error.rdkafka_error_code() == Some(RDKafkaErrorCode::MessageTimedOut)
        })
}
/// Reuse only broker client connections across ordered dispatcher requests.
/// Registry sessions, topic membership, encoders and authority are per request.
#[derive(Clone)]
pub(crate) struct Transport {
    requested: Spec,
    effective: usize,
    clients: Arc<Mutex<Arc<Clients>>>,
}
impl Transport {
    fn matches(&self, requested: &Spec) -> bool {
        &self.requested == requested
    }
}

pub struct Kafka {
    spec: Spec,
    requested: Spec,
    feed: String,
    cluster: String,
    scope: Option<crate::storage::ShareScope>,
    group_format: Option<String>,
    topic_group: OnceLock<Member>,
    clients: Arc<Mutex<Arc<Clients>>>,
    registry: Option<MySqlPool>,
    routes: Vec<(Filter, String)>,
    native_router: Option<crate::mq_route::Router>,
    plans: crate::mq::plans::Cache,
    claim_publisher: Option<crate::claim_check::Publisher>,
    column_selectors: Option<crate::column_selector::Selectors>,
    simple_state: tokio::sync::Mutex<crate::simple::bootstrap::State>,
    avro: Option<crate::avro::Encoder>,
    connect_registry: Option<crate::avro::Registry>,
}
impl Kafka {
    pub async fn connect(spec: Spec, feed: &str, registry: MySqlPool) -> Result<Arc<Self>> {
        Self::connect_scoped(spec, feed, registry, None).await
    }

    pub(crate) async fn connect_scoped(
        spec: Spec,
        feed: &str,
        registry: MySqlPool,
        scope: Option<crate::storage::ShareScope>,
    ) -> Result<Arc<Self>> {
        Self::connect_using(spec, feed, registry, scope, None).await
    }

    pub(crate) fn transport(&self) -> Transport {
        Transport {
            requested: self.requested.clone(),
            effective: self.spec.max_message_bytes,
            clients: self.clients.clone(),
        }
    }

    pub(crate) fn cluster_id(&self) -> &str {
        &self.cluster
    }

    pub(crate) async fn connect_using(
        spec: Spec,
        feed: &str,
        registry: MySqlPool,
        scope: Option<crate::storage::ShareScope>,
        transport: Option<Transport>,
    ) -> Result<Arc<Self>> {
        Self::open(spec, feed, Some(registry), scope, transport).await
    }

    pub(crate) async fn open(
        mut spec: Spec,
        feed: &str,
        registry: Option<MySqlPool>,
        scope: Option<crate::storage::ShareScope>,
        transport: Option<Transport>,
    ) -> Result<Arc<Self>> {
        spec.validate()?;
        let group_format = Self::shared_topic_format(&spec)?;
        let requested = spec.clone();
        let transport = transport.filter(|value| value.matches(&requested));
        let clients = match &transport {
            Some(value) => value.clients.lock().unwrap().clone(),
            None => Clients::open(&spec)?,
        };
        // Never trust a cached cluster identity or encoder limit: validate
        // these on every assignment, including after a broker reconnect.
        let cluster = clients.cluster().await?;
        let effective = clients.message_limit(&spec, &cluster).await?;
        if effective != spec.max_message_bytes {
            log::info!(
                "Kafka max-message-bytes adjusted from {} to {} for default topic {}",
                spec.max_message_bytes,
                effective,
                spec.topic
            );
            spec.max_message_bytes = effective;
        }
        let clients = match transport {
            Some(value) if value.effective == effective => value.clients,
            None if effective == requested.max_message_bytes => Arc::new(Mutex::new(clients)),
            _ => Arc::new(Mutex::new(Clients::open(&spec)?)),
        };
        let connect_registry = match spec.debezium.as_ref().and_then(|c| c.avro.as_ref()) {
            Some(cfg) => Some(crate::avro::Registry::from_config(cfg).await?),
            None => None,
        };
        let avro = match &spec.avro {
            Some(cfg) => Some(crate::avro::Encoder::open(cfg.as_ref().clone()).await?),
            None => None,
        };
        if let Some(registry) = &registry {
            let mut conn = registry.acquire().await?;
            let saved: Option<String> =
                sqlx::query_scalar("SELECT cluster_id FROM tidb_cdc.kafka_feeds WHERE feed=?")
                    .bind(feed)
                    .fetch_optional(&mut *conn)
                    .await?;
            if let Some(saved) = saved {
                ensure!(
                    saved == cluster,
                    "Kafka cluster identity changed; refusing to reuse progress"
                );
            } else {
                sqlx::query("INSERT INTO tidb_cdc.kafka_feeds VALUES (?,?)")
                    .bind(feed)
                    .bind(&cluster)
                    .execute(&mut *conn)
                    .await?;
            }
        }
        let routes = spec
            .routes
            .iter()
            .map(|r| {
                Ok((
                    FilterSpec {
                        rules: r.matcher.clone(),
                        case_sensitive: true,
                    }
                    .compile()?,
                    r.topic.clone(),
                ))
            })
            .collect::<Result<_>>()?;
        let native_router = spec
            .native_router
            .as_ref()
            .map(|s| s.compile_for_codec(false, spec.avro.is_some()))
            .transpose()?;
        let column_selectors = spec
            .column_selectors
            .as_ref()
            .map(|s| s.compile(spec.native_router.as_ref()))
            .transpose()?;
        let claim_publisher = match spec
            .large_message_policy()
            .and_then(|c| c.claim_check.clone())
        {
            Some(spec) => Some(crate::claim_check::Publisher::open(spec).await?),
            None => None,
        };
        let kafka = Arc::new(Self {
            group_format,
            scope,
            topic_group: OnceLock::new(),
            spec,
            requested,
            feed: feed.into(),
            cluster,
            clients,
            registry,
            routes,
            native_router,
            plans: Default::default(),
            claim_publisher,
            column_selectors,
            simple_state: Default::default(),
            connect_registry,
            avro,
        });
        let topics: Vec<String> = if let Some(registry) = &kafka.registry {
            sqlx::query_scalar("SELECT CAST(topic AS CHAR) FROM tidb_cdc.kafka_topics WHERE feed=?")
                .bind(feed)
                .fetch_all(registry)
                .await?
        } else {
            vec![]
        };
        kafka.ensure_topic(&kafka.spec.topic).await?;
        for topic in topics {
            kafka.ensure_topic(&topic).await?;
        }
        Ok(kafka)
    }

    pub(crate) async fn cluster_for_admission(spec: &Spec) -> Result<String> {
        Clients::open(spec)?.cluster().await
    }

    pub(crate) fn shared_topic_format(spec: &Spec) -> Result<Option<String>> {
        if !spec.routes.is_empty()
            || spec
                .native_router
                .as_ref()
                .is_some_and(|router| !router.rules.is_empty())
            || spec.simple.is_some()
            || spec.avro.is_some()
            || spec.debezium.as_ref().is_some_and(|cfg| !cfg.extension)
            || spec
                .canal
                .as_ref()
                .is_some_and(|canal| !canal.enable_tidb_extension)
        {
            return Ok(None);
        }
        let mut binding = spec.clone();
        binding.brokers.clear();
        binding.client_id.clear();
        binding.timeouts = None;
        binding.max_retry = None;
        binding.required_acks = None;
        binding.sasl = None;
        Ok(Some(format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&binding)?)
        )))
    }
    fn clients(&self) -> Arc<Clients> {
        self.clients.lock().unwrap().clone()
    }
    fn reconnect(&self, failed: &Arc<Clients>, error: &anyhow::Error) -> Result<()> {
        if !reconnectable(error) {
            return Ok(());
        }
        let mut clients = self.clients.lock().unwrap();
        if Arc::ptr_eq(&clients, failed) {
            *clients = Clients::open(&self.spec)?;
            log::info!(
                "Kafka transport clients reopened; replay remains at the durable checkpoint"
            );
        }
        Ok(())
    }
    fn route(&self, db: &str, table: &str) -> Result<String> {
        if let Some(router) = &self.native_router {
            let topic = router.topic(db, table, &self.spec.topic)?;
            topic_name(&topic)?;
            return Ok(topic);
        }
        let topic = self
            .routes
            .iter()
            .find(|(filter, _)| filter.matches(db, table))
            .map(|(_, topic)| topic.replace("{schema}", db).replace("{table}", table))
            .unwrap_or_else(|| self.spec.topic.clone());
        topic_name(&topic)?;
        Ok(topic)
    }
    async fn ensure_topic(&self, topic: &str) -> Result<i32> {
        Ok(self.ready_topic(topic).await?.count)
    }

    async fn ready_topic(&self, topic: &str) -> Result<ReadyTopic> {
        let clients = self.clients();
        let result = clients
            .ensure_topic_metadata(&self.spec, topic, &self.cluster)
            .await;
        if let Err(error) = &result {
            self.reconnect(&clients, error)?;
        }
        let actual = result?;
        if let Some(registry) = &self.registry {
            let mut down = registry.acquire().await?;
            let format = self
                .group_format
                .as_deref()
                .filter(|_| topic == self.spec.topic);
            let ownership = Topic {
                kind: Broker::Kafka,
                namespace: &self.cluster,
                name: topic,
            };
            let shared = topic == self.spec.topic && self.topic_group.get().is_some();
            if shared
                || !ownership
                    .owns_exclusively(&mut down, &self.feed, actual.partitions)
                    .await?
            {
                let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
                let member = ownership
                    .claim(
                        &mut tx,
                        &self.feed,
                        actual.partitions,
                        self.scope.as_ref(),
                        format,
                    )
                    .await?;
                tx.commit().await?;
                if let Some(member) = member {
                    self.topic_group.get_or_init(|| member);
                }
            }
        }
        // Keep the physical count above; partition-num only limits dispatch.
        Ok(ReadyTopic {
            clients,
            count: topic_dimensions::selected(self.spec.partitions, actual.partitions)?,
            physical_count: actual.partitions,
            wire: actual.wire,
        })
    }
    async fn send_to_topic(
        &self,
        topic: &str,
        partition: i32,
        packet: &Message,
        ready: &ReadyTopic,
    ) -> Result<()> {
        let encoded;
        let packet = if let Some(registry) = &self.connect_registry {
            encoded =
                crate::avro::connect::encode(registry, topic, packet, self.spec.max_message_bytes)
                    .await?;
            &encoded
        } else {
            packet
        };
        if let Some(claim) = &packet.claim {
            self.claim_publisher
                .as_ref()
                .context("claim-check has no bound external publisher")?
                .publish(claim)
                .await?;
            crate::canal::check_reference(packet, self.spec.max_message_bytes)?;
            log::warn!(
                "Kafka oversized row uses claim-check name={} length={} max_message_bytes={}",
                claim.name,
                packet.value.len() + crate::large_message::RECORD_OVERHEAD,
                self.spec.max_message_bytes
            );
        }
        // Tests can change the topic limit after encoding a single wide row
        // but before the broker receives it, even on a fresh assignment.
        #[cfg(feature = "failpoints")]
        if packet.value.len() > self.requested.max_message_bytes {
            crate::failpoints::value("ticdc-rs/kafka/BeforeSendLargeRecord").await;
        }
        let clients = self.clients();
        let pending = crate::ticdc_metrics::operations::BrokerMessage::new("kafka");
        let producer = match clients.as_ref() {
            Clients::Wire(client) => {
                let metadata = ready
                    .wire
                    .as_ref()
                    .filter(|_| Arc::ptr_eq(&clients, &ready.clients));
                let result = client
                    .send_with_metadata(
                        topic,
                        partition,
                        packet,
                        &self.cluster,
                        Some(ready.physical_count),
                        metadata,
                    )
                    .await;
                if let Err(error) = &result {
                    packet.log_delivery_error("Kafka", topic, error);
                    self.reconnect(&clients, error)?;
                }
                if result.is_ok() && self.spec.required_acks != Some(0) {
                    pending.acknowledged();
                }
                return result.map_err(delivery_error);
            }
            Clients::Auto { producer, .. } => producer,
        };
        let record = Self::record(topic, partition, packet);
        let result = producer
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(error, _)| {
                anyhow::Error::new(error).context("Kafka delivery was not acknowledged")
            });
        if let Err(error) = &result {
            packet.log_delivery_error("Kafka", topic, error);
            self.reconnect(&clients, error)?;
        }
        result.map_err(delivery_error)?;
        pending.acknowledged();
        Ok(())
    }
    fn record<'a>(
        topic: &'a str,
        partition: i32,
        packet: &'a Message,
    ) -> FutureRecord<'a, [u8], [u8]> {
        let record = FutureRecord::<[u8], [u8]>::to(topic).partition(partition);
        let record = if packet.tombstone {
            record
        } else {
            record.payload(packet.value.as_slice())
        };
        if packet.key.is_empty() {
            record
        } else {
            record.key(packet.key.as_slice())
        }
    }

    // Keep registration, claim publication, DDL and resolved barriers on
    // the single-record path. Only already encoded DML can be coalesced.
    async fn send_packets(
        &self,
        topic: &str,
        partition: i32,
        owned: Vec<Message>,
        ready: &ReadyTopic,
    ) -> Result<()> {
        let mut packets = owned.as_slice();
        let mut pending = Vec::new();
        let mut deliveries = Vec::new();
        while let Some(first) = packets.first() {
            let count = if self.connect_registry.is_some() || self.spec.required_acks == Some(0) {
                1
            } else {
                batch_count(packets, self.spec.max_message_bytes)
            };
            if count == 1 {
                self.send_to_topic(topic, partition, first, ready).await?;
                first.acknowledge();
                packets = &packets[1..];
                continue;
            }
            let batch = &packets[..count];
            let clients = self.clients();
            pending.reserve(count);
            let result = match clients.as_ref() {
                Clients::Wire(client) => {
                    let metadata = ready
                        .wire
                        .as_ref()
                        .filter(|_| Arc::ptr_eq(&clients, &ready.clients));
                    pending.resize_with(count, || {
                        crate::ticdc_metrics::operations::BrokerMessage::new("kafka")
                    });
                    client
                        .send_batch(
                            topic,
                            partition,
                            batch,
                            &self.cluster,
                            Some(ready.physical_count),
                            metadata,
                        )
                        .await
                }
                Clients::Auto { producer, .. } => {
                    // Enqueue synchronously in source order. Never let a later
                    // record pass a queue-full error. Drain accepted records
                    // before using the normal bounded queue wait on the suffix.
                    deliveries.reserve(count);
                    for packet in batch {
                        match producer.send_result(Self::record(topic, partition, packet)) {
                            Ok(delivery) => {
                                pending.push(crate::ticdc_metrics::operations::BrokerMessage::new(
                                    "kafka",
                                ));
                                deliveries.push(delivery);
                            }
                            Err(_) => break,
                        }
                    }
                    if deliveries.is_empty() {
                        self.send_to_topic(topic, partition, first, ready).await?;
                        first.acknowledge();
                        packets = &packets[1..];
                        continue;
                    }
                    let mut result = Ok(());
                    for delivery in deliveries.drain(..) {
                        let delivered =
                            delivery
                                .await
                                .context("Kafka producer stopped")
                                .and_then(|ack| {
                                    ack.map_err(|(error, _)| {
                                        anyhow::Error::new(error)
                                            .context("Kafka delivery was not acknowledged")
                                    })
                                });
                        result = result.and(delivered.map(|_| ()));
                    }
                    result
                }
            };
            if let Err(error) = result {
                first.log_delivery_error("Kafka", topic, &error);
                self.reconnect(&clients, &error)?;
                return Err(error);
            }
            packets = &packets[pending.len()..];
            for (packet, metric) in batch.iter().zip(pending.drain(..)) {
                metric.acknowledged();
                packet.acknowledge();
            }
        }
        // The producer no longer borrows any payload and callbacks have run.
        for packet in owned {
            crate::message::buffer::recycle(packet.key);
            crate::message::buffer::recycle(packet.value);
        }
        Ok(())
    }

    async fn messages(&self, table: &Table, packets: Vec<Message>) -> Result<()> {
        if packets.is_empty() {
            return Ok(());
        }
        let topic = self.route(&table.db, &table.name)?;
        let ready = self.ready_topic(&topic).await?;
        let partition = (table_hash(&table.db, &table.name) % ready.count as u32) as i32;
        self.send_packets(&topic, partition, packets, &ready).await
    }
    fn selector(&self, table: &Table) -> Result<Option<&crate::filter::ColumnFilter>> {
        let Some(selectors) = &self.column_selectors else {
            return Ok(None);
        };
        selectors.verify(
            table,
            &self.spec.topic,
            if self.spec.canal.is_some() {
                "canal-json"
            } else if self.spec.debezium.is_some() {
                "debezium"
            } else if self.spec.avro.is_some() {
                "avro"
            } else if self.spec.simple.is_some() {
                "simple"
            } else {
                "open-protocol"
            },
        )?;
        Ok(selectors.get(table))
    }
    pub async fn register(&self, table: &Table) -> Result<()> {
        self.selector(table)?;
        self.ensure_topic(&self.route(&table.db, &table.name)?)
            .await?;
        self.simple_register(table).await?;
        if self.spec.debezium.is_some() {
            self.simple_state.lock().await.remember(table);
        }
        Ok(())
    }
    async fn open_packets(&self, frames: Vec<Frame>) -> Result<Vec<Message>> {
        let mut packets = crate::open::PacketBuilder::new(
            self.spec.max_message_bytes,
            self.requested.max_message_bytes,
            self.spec.max_batch_size,
        )?;
        for frame in frames {
            let frame = frame.configured(&self.spec.open)?;
            let pending = frame.prepare(
                self.spec.open_large_message.as_ref(),
                self.spec.max_message_bytes,
            )?;
            if let Some(claim) = &pending.claim {
                self.claim_publisher
                    .as_ref()
                    .context("Open claim-check has no bound publisher")?
                    .publish(claim)
                    .await?;
            }
            packets.push(pending.finish(self.spec.max_message_bytes)?)?;
        }
        Ok(packets.finish())
    }

    pub(crate) fn supports_partition_window(&self) -> bool {
        self.spec.canal.as_ref().is_none_or(|canal| {
            canal
                .large_message
                .as_ref()
                .is_none_or(|large| large.claim_check.is_none())
        }) && self.spec.debezium.is_none()
            && self.spec.avro.is_none()
            && self.spec.simple.is_none()
            && self
                .spec
                .open_large_message
                .as_ref()
                .is_none_or(|spec| spec.claim_check.is_none())
    }

    pub(crate) async fn rows_partition_window(
        &self,
        tables: &[&Table],
        groups: Vec<(usize, Vec<crate::cdcpb::event::Row>)>,
    ) -> Result<()> {
        ensure!(
            self.supports_partition_window(),
            "unsupported Kafka partition window"
        );
        let mut dimensions = BTreeMap::<String, ReadyTopic>::new();
        enum PartitionRows {
            Open(Vec<Frame>),
            Canal(Vec<Message>),
        }
        let mut partitions = BTreeMap::<(String, i32), PartitionRows>::new();
        for (index, rows) in groups {
            let table = tables.get(index).context("unknown MQ window table")?;
            let topic = self.route(&table.db, &table.name)?;
            let count = match dimensions.get(&topic) {
                Some(ready) => ready.count,
                None => {
                    let ready = self.ready_topic(&topic).await?;
                    let count = ready.count;
                    dimensions.insert(topic.clone(), ready);
                    count
                }
            };
            let selector = self.selector(table)?;
            let plans = self.plans.get(table);
            let canal = self
                .spec
                .canal
                .as_ref()
                .map(|cfg| crate::canal::RowEncoder::new(table, cfg, selector, &plans))
                .transpose()?;
            let mut open = crate::open::RowEncoder::new(table, selector, &plans);
            let plan = self
                .native_router
                .as_ref()
                .map(|r| r.cached_plan(table, &plans))
                .transpose()?;
            let mask = plans.decode_mask(table, selector, plan);
            let mut buffers = crate::codec::TypedBuffers::default();
            for row in &rows {
                if plan.is_some() && routing_image_empty(row) {
                    continue;
                }
                let images = buffers.decode_selected(table, row, mask, true)?;
                let partition = if let Some(plan) = &plan {
                    let Some(values) = images.routing_values() else {
                        continue;
                    };
                    plan.kafka_index(values, row.commit_ts, count as usize)? as i32
                } else {
                    (table_hash(&table.db, &table.name) % count as u32) as i32
                };
                // Preserve encounter order within a partition, including
                // table switches. Canal keeps one Kafka record per row.
                let group = partitions.entry((topic.clone(), partition));
                if let Some(encoder) = &canal {
                    if let Some(packet) = encoder.event(row, images, self.spec.max_message_bytes)? {
                        let PartitionRows::Canal(packets) =
                            group.or_insert_with(|| PartitionRows::Canal(Vec::new()))
                        else {
                            unreachable!()
                        };
                        packets.push(packet);
                    }
                } else if let Some(frame) = open.row(row, images)? {
                    let PartitionRows::Open(frames) =
                        group.or_insert_with(|| PartitionRows::Open(Vec::new()))
                    else {
                        unreachable!()
                    };
                    frames.push(frame);
                }
            }
        }
        // Separate partitions do not have a shared broker ordering contract.
        // The caller cannot publish the global resolved timestamp until *all*
        // packets in this window are acknowledged.
        let mut sends = FuturesUnordered::new();
        for ((topic, partition), rows) in partitions {
            let ready = &dimensions[&topic];
            sends.push(async move {
                let packets = match rows {
                    PartitionRows::Open(frames) => self.open_packets(frames).await?,
                    PartitionRows::Canal(packets) => packets,
                };
                self.send_packets(&topic, partition, packets, ready).await
            });
            if sends.len() == PRODUCE_CONCURRENCY {
                sends.try_next().await?;
            }
        }
        while sends.try_next().await?.is_some() {}
        Ok(())
    }

    pub async fn rows(&self, table: &Table, rows: &[crate::cdcpb::event::Row]) -> Result<()> {
        self.simple_rows(table, rows.len()).await?;
        if rows.is_empty() {
            return Ok(());
        }
        let selector = self.selector(table)?;
        let plans = self.plans.get(table);
        let mut open = crate::open::RowEncoder::new(table, selector, &plans);
        let topic = self.route(&table.db, &table.name)?;
        let routing = if let Some(router) = &self.native_router {
            Some((
                router.cached_plan(table, &plans)?,
                self.ready_topic(&topic).await?,
            ))
        } else {
            None
        };
        let debezium = self
            .spec
            .debezium
            .as_ref()
            .map(|cfg| crate::debezium::RowEncoder::new(table, cfg, selector, &plans))
            .transpose()?;
        let canal = self
            .spec
            .canal
            .as_ref()
            .map(|cfg| crate::canal::RowEncoder::new(table, cfg, selector, &plans))
            .transpose()?;
        let max = self.spec.max_message_bytes;
        let mask = plans.decode_mask(table, selector, routing.as_ref().map(|(plan, _)| *plan));
        let suppress_unchanged =
            self.avro.is_none() && debezium.is_none() && self.spec.simple.is_none();
        let mut buffers = crate::codec::TypedBuffers::default();
        // Keep only encoded output, never clones of raw events or decoded columns.
        // Open Protocol must still batch frames separately for each partition.
        #[derive(Default)]
        struct Batch {
            frames: Vec<Frame>,
            packets: Vec<Message>,
        }
        fn batch_for<'a>(
            groups: &'a mut BTreeMap<usize, Batch>,
            routing: &Option<(&crate::mq_route::PartitionPlan, ReadyTopic)>,
            ts: u64,
            images: &crate::codec::WireImages<'_, impl crate::codec::WireCell>,
        ) -> Result<Option<&'a mut Batch>> {
            let Some(values) = images.routing_values() else {
                return Ok(None);
            };
            let partition = match routing {
                Some((plan, ready)) => plan.kafka_index(values, ts, ready.count as usize)?,
                None => 0,
            };
            Ok(Some(groups.entry(partition).or_default()))
        }
        let mut groups = BTreeMap::<usize, Batch>::new();
        for row in rows {
            if routing.is_some() && routing_image_empty(row) {
                continue;
            }
            let images = buffers.decode_selected(table, row, mask, suppress_unchanged)?;
            let Some(batch) = batch_for(&mut groups, &routing, row.commit_ts, &images)? else {
                continue;
            };
            let packet = if let Some(avro) = &self.avro {
                avro.decoded_row(&topic, table, row, images, max, selector, &plans)
                    .await?
            } else if let Some(encoder) = &debezium {
                encoder.row(row, images)?
            } else if let Some(config) = &self.spec.simple {
                crate::simple::decoded_row(table, row, images, config, max, selector, &plans)?
            } else if let Some(encoder) = &canal {
                encoder.event(row, images, max)?
            } else {
                if let Some(frame) = open.row(row, images)? {
                    batch.frames.push(frame);
                }
                continue;
            };
            if let Some(packet) = packet {
                batch.packets.push(packet);
            }
        }
        // Keep publication of claims and schema registration ordered. For
        // ordinary DML, a partition has a single sender and its own FIFO.
        let parallel = groups.len() > 1
            && self.connect_registry.is_none()
            && self.spec.required_acks != Some(0)
            && self
                .spec
                .open_large_message
                .as_ref()
                .is_none_or(|p| p.claim_check.is_none())
            && groups
                .values()
                .all(|batch| batch.packets.iter().all(|p| p.claim.is_none()));
        let mut sends = FuturesUnordered::new();
        let mut result = Ok(());
        for (partition, batch) in groups {
            let packets = if batch.frames.is_empty() {
                batch.packets
            } else {
                match self.open_packets(batch.frames).await {
                    Ok(packets) => packets,
                    Err(error) => {
                        result = Err(error);
                        break;
                    }
                }
            };
            if let Some((_, ready)) = &routing {
                let send = self.send_packets(&topic, partition as i32, packets, ready);
                if !parallel {
                    send.await?;
                    continue;
                }
                sends.push(send);
                if sends.len() == PRODUCE_CONCURRENCY {
                    if let Err(error) = sends.try_next().await {
                        result = Err(error);
                        break;
                    }
                }
            } else {
                self.messages(table, packets).await?;
            }
        }
        // Drain already started partitions even on error. A later barrier may
        // advance only after the entire window was positively acknowledged.
        while let Some(sent) = sends.next().await {
            result = result.and(sent);
        }
        result
    }
    pub(crate) fn snapshot_row_keys(&self) -> bool {
        self.spec
            .canal
            .as_ref()
            .is_some_and(|c| c.enable_tidb_extension && c.output_row_key)
    }
    pub(crate) async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[crate::mq::SnapshotRow<'_>],
    ) -> Result<()> {
        let selector = self.selector(table)?;
        let plans = self.plans.get(table);
        let mut open = crate::open::RowEncoder::new(table, selector, &plans);
        self.simple_rows(table, rows.len()).await?;
        let debezium = self
            .spec
            .debezium
            .as_ref()
            .map(|cfg| crate::debezium::RowEncoder::new(table, cfg, selector, &plans))
            .transpose()?;
        if let Some(router) = &self.native_router {
            if rows.is_empty() {
                return Ok(());
            }
            let topic = self.route(&table.db, &table.name)?;
            let ready = self.ready_topic(&topic).await?;
            let mut groups = BTreeMap::<usize, Vec<crate::mq::SnapshotRow<'_>>>::new();
            let plan = router.cached_plan(table, &plans)?;
            for values in rows {
                let destination = plan.kafka_index(values.values, ts, ready.count as usize)?;
                groups.entry(destination).or_default().push(*values);
            }
            for (destination, values) in groups {
                let packets = if let Some(avro) = &self.avro {
                    let mut packets = Vec::new();
                    for row in &values {
                        packets.push(
                            avro.cached_row_values(
                                &topic,
                                table,
                                ts,
                                Some(row.values),
                                None,
                                None,
                                self.spec.max_message_bytes,
                                selector,
                                &plans,
                            )
                            .await?,
                        );
                    }
                    packets
                } else if let Some(encoder) = &debezium {
                    values
                        .iter()
                        .map(|row| {
                            encoder.encode(ts, Some(row.values), None, crate::simple::now_ms())
                        })
                        .collect::<Result<Vec<_>>>()?
                } else if let Some(config) = &self.spec.simple {
                    values
                        .iter()
                        .map(|row| {
                            crate::simple::cached_row_values(
                                table,
                                partition.unwrap_or(table.id),
                                ts,
                                Some(row.values),
                                None,
                                None,
                                config,
                                self.spec.max_message_bytes,
                                selector,
                                crate::simple::now_ms(),
                                &plans,
                            )
                        })
                        .collect::<Result<Vec<_>>>()?
                } else if let Some(config) = &self.spec.canal {
                    crate::canal::row_batch::snapshots(
                        table,
                        ts,
                        &values,
                        config,
                        self.spec.max_message_bytes,
                        selector,
                        &plans,
                    )?
                } else {
                    let frames = values
                        .iter()
                        .map(|r| open.encode(ts, partition, Some(r.values), None))
                        .collect::<Result<Vec<_>>>()?;
                    self.open_packets(frames).await?
                };
                self.send_packets(&topic, destination as i32, packets, &ready)
                    .await?;
            }
            return Ok(());
        }
        let packets = if let Some(avro) = &self.avro {
            let topic = self.route(&table.db, &table.name)?;
            let mut packets = Vec::new();
            for row in rows {
                packets.push(
                    avro.cached_row_values(
                        &topic,
                        table,
                        ts,
                        Some(row.values),
                        None,
                        None,
                        self.spec.max_message_bytes,
                        selector,
                        &plans,
                    )
                    .await?,
                );
            }
            packets
        } else if let Some(encoder) = &debezium {
            rows.iter()
                .map(|row| encoder.encode(ts, Some(row.values), None, crate::simple::now_ms()))
                .collect::<Result<Vec<_>>>()?
        } else if let Some(config) = &self.spec.simple {
            rows.iter()
                .map(|row| {
                    crate::simple::cached_row_values(
                        table,
                        partition.unwrap_or(table.id),
                        ts,
                        Some(row.values),
                        None,
                        None,
                        config,
                        self.spec.max_message_bytes,
                        selector,
                        crate::simple::now_ms(),
                        &plans,
                    )
                })
                .collect::<Result<Vec<_>>>()?
        } else if let Some(config) = &self.spec.canal {
            crate::canal::row_batch::snapshots(
                table,
                ts,
                rows,
                config,
                self.spec.max_message_bytes,
                selector,
                &plans,
            )?
        } else {
            let frames = rows
                .iter()
                .map(|row| open.encode(ts, partition, Some(row.values), None))
                .collect::<Result<_>>()?;
            self.open_packets(frames).await?
        };
        self.messages(table, packets).await
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn ddl(
        &self,
        names: &[(String, String)],
        header: Option<&(String, String)>,
        start_ts: u64,
        ts: u64,
        kind: u64,
        query: &str,
        tables: &[&Table],
        metadata: Option<crate::mq::DdlMetadata<'_>>,
    ) -> Result<()> {
        if self.spec.simple.is_some() {
            return self
                .simple_ddl(names, header, start_ts, ts, kind, query, tables, metadata)
                .await;
        }
        if names.is_empty() {
            return Ok(());
        }
        let (source_db, source_table) = metadata
            .and_then(|m| m.header)
            .or(header)
            .unwrap_or(&names[0]);
        let topics = self.ddl_topics(names, header, kind, query, metadata)?;
        let (db, table) = crate::mq::ddl_target(
            (source_db, source_table),
            tables,
            metadata.and_then(|m| m.target_header),
        );
        let mut debezium_current = None;
        let packet = if let Some(config) = &self.spec.debezium {
            let Some((packet, current)) = self
                .debezium_ddl_packet(
                    source_db,
                    source_table,
                    ts,
                    kind,
                    query,
                    tables,
                    metadata,
                    config,
                )
                .await?
            else {
                return Ok(());
            };
            debezium_current = current;
            packet
        } else if let Some(config) = &self.spec.avro {
            let Some(packet) = crate::avro::ddl(db, table, ts, kind, query, config)? else {
                return Ok(());
            };
            packet
        } else if let Some(config) = &self.spec.canal {
            crate::canal::ddl(
                db,
                table,
                ts,
                kind,
                query,
                config,
                self.spec.max_message_bytes,
            )?
        } else {
            crate::open::control(
                Frame::ddl(db, table, ts, kind, query)?,
                self.spec
                    .open_large_message
                    .as_ref()
                    .map_or(crate::large_message::Compression::None, |s| s.compression),
            )?
        };
        let packet = packet.with_start_ts(start_ts);
        for topic in topics {
            let ready = self.ready_topic(&topic).await?;
            for partition in 0..ddl_route::partition_count(&self.spec, ready.count) {
                self.send_to_topic(&topic, partition, &packet, &ready)
                    .await?;
            }
        }
        packet.acknowledge();
        if self.spec.debezium.is_some() {
            let mut state = self.simple_state.lock().await;
            if kind == 2 {
                state.forget_database(source_db);
            }
            if let Some(table) = debezium_current {
                state.forget_name(&table.db, &table.name);
                if !matches!(kind, 4 | 24) {
                    state.remember(&table);
                }
            }
            if !matches!(kind, 4 | 24) {
                for table in tables {
                    state.forget_name(&table.db, &table.name);
                    state.remember(table);
                }
            }
        }
        Ok(())
    }
    pub async fn resolved(&self, ts: u64, names: &[(&str, &str)]) -> Result<()> {
        self.simple_tick().await?;
        let member = self.topic_group.get();
        let ts = if let Some(member) = member {
            member
                .offer(
                    self.registry
                        .as_ref()
                        .context("shared Kafka topic requires a registry")?,
                    ts,
                )
                .await?
        } else {
            ts
        };
        let packet = if let Some(config) = &self.spec.debezium {
            let Some(packet) = crate::debezium::watermark(ts, config, crate::simple::now_ms())?
            else {
                return Ok(());
            };
            packet
        } else if let Some(config) = &self.spec.avro {
            let Some(packet) = crate::avro::watermark(ts, config) else {
                return Ok(());
            };
            packet
        } else if let Some(config) = &self.spec.simple {
            crate::simple::watermark(ts, config, crate::simple::now_ms())?
        } else if let Some(config) = &self.spec.canal {
            let Some(packet) = crate::canal::resolved(ts, config, self.spec.max_message_bytes)?
            else {
                return Ok(());
            };
            packet
        } else {
            crate::open::control(
                Frame::resolved(ts)?,
                crate::large_message::Compression::None,
            )?
        };
        let topics: Vec<String> = if member.is_some() {
            vec![self.spec.topic.clone()]
        } else if let Some(router) = &self.native_router {
            router.active_topics(names.iter().copied(), &self.spec.topic)?
        } else {
            crate::mq::checkpoint::topics(names, &self.spec.topic, |db, table| {
                self.route(db, table)
            })?
        };
        for topic in topics {
            let ready = self.ready_topic(&topic).await?;
            let mut sends = FuturesUnordered::new();
            for partition in 0..ready.count {
                sends.push(self.send_to_topic(&topic, partition, &packet, &ready));
                if sends.len() == PRODUCE_CONCURRENCY {
                    sends.try_next().await?;
                }
            }
            while sends.try_next().await?.is_some() {}
        }
        packet.acknowledge();
        Ok(())
    }
}
/// TiCDC table dispatcher's PositionInertia: IEEE CRC32(schema || table).
pub fn table_hash(db: &str, table: &str) -> u32 {
    let mut crc = !0u32;
    for byte in db.bytes().chain(table.bytes()) {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0xedb88320 } else { 0 };
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn partition_batches_bound_bytes_and_count_without_splitting_messages() {
        let mut packets = (0..300).map(|_| Message::default()).collect::<Vec<_>>();
        assert_eq!(batch_count(&packets, 1 << 20), 256);
        packets[0].value = vec![0; (256 << 10) - 256 - 128];
        assert_eq!(batch_count(&packets, 1 << 20), 2);
        packets[0].value.clear();
        assert_eq!(batch_count(&packets, 256 + 3 * 64), 3);
        packets[2].value = vec![0; 1 << 20];
        assert_eq!(batch_count(&packets, 1 << 20), 2);
        assert_eq!(batch_count(&packets[2..], 1 << 20), 1);
    }

    #[test]
    fn librdkafka_retransmission_lower_bound_handles_enqueue_bursts_and_resets() {
        let mut tracker = MessageTransmissions::default();
        assert_eq!(tracker.observe(7, 5), 0);
        assert_eq!(tracker.observe(7, 9), 2);
        assert_eq!(tracker.observe(11, 9), 0);
        assert_eq!(tracker.observe(11, 13), 0);
        assert_eq!(tracker.observe(11, 14), 1);
        assert_eq!(tracker.observe(1, 2), 1);
    }

    #[test]
    fn cached_kafka_transport_is_exact_to_effective_capture_binding() {
        let spec =
            Spec::parse("kafka://127.0.0.1:9092/events?kafka-version=2.6.0", vec![]).unwrap();
        let transport = Transport {
            requested: spec.clone(),
            effective: spec.max_message_bytes,
            clients: Arc::new(Mutex::new(Clients::open(&spec).unwrap())),
        };
        assert!(transport.matches(&spec));
        let mut changed = spec.clone();
        changed.runtime_client_id = Some(Arc::from("another-capture"));
        assert!(!transport.matches(&changed));
        changed = spec.clone();
        changed.max_message_bytes += 1;
        assert!(!transport.matches(&changed));
        changed = spec.clone();
        changed.brokers = "127.0.0.1:9093".into();
        assert!(!transport.matches(&changed));
    }

    #[test]
    fn open_packets_keep_mixed_table_frames_in_partition_order() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-compaction-native.json"
        ))
        .unwrap();
        let mut schema = fixture["table"].clone();
        schema["name"] = serde_json::json!({"O":"a","L":"a"});
        let a = Table::from_value(&schema, "test", "a").unwrap();
        schema["name"] = serde_json::json!({"O":"b","L":"b"});
        let b = Table::from_value(&schema, "test", "b").unwrap();
        let values = [Value::from(1), Value::from(2), Value::from(3)];
        let frames = [(&a, 10), (&b, 10), (&a, 20)]
            .into_iter()
            .map(|(table, ts)| Frame::row(table, ts, None, Some(&values), None, None).unwrap())
            .collect();
        let packets = crate::open::packets(frames, 1024 * 1024, 16).unwrap();
        assert_eq!(packets.len(), 1);
        let mut key = &packets[0].key[8..];
        let mut headers = Vec::new();
        while !key.is_empty() {
            let len = u64::from_be_bytes(key[..8].try_into().unwrap()) as usize;
            let header: Value = serde_json::from_slice(&key[8..8 + len]).unwrap();
            headers.push((
                header["tbl"].as_str().unwrap().to_owned(),
                header["ts"].as_u64().unwrap(),
            ));
            key = &key[8 + len..];
        }
        assert_eq!(
            headers,
            [("a".into(), 10), ("b".into(), 10), ("a".into(), 20)]
        );
    }

    #[test]
    fn startup_retries_only_structured_transport_errors() {
        for code in [
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::ReplicaNotAvailable,
            RDKafkaErrorCode::NotController,
        ] {
            assert!(unavailable(
                &anyhow::Error::new(KafkaError::MetadataFetch(code))
                    .context("Kafka initialization")
            ));
        }
        assert!(unavailable(
            &KafkaError::AdminOp(RDKafkaErrorCode::RequestTimedOut).into()
        ));
        for code in [
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::InvalidTopic,
        ] {
            assert!(!unavailable(&KafkaError::MetadataFetch(code).into()));
            assert!(!reconnectable(&KafkaError::MetadataFetch(code).into()));
        }
        let ambiguous = anyhow::Error::new(KafkaError::MessageProduction(
            RDKafkaErrorCode::MessageTimedOut,
        ))
        .context("Kafka delivery was not acknowledged");
        assert!(reconnectable(&ambiguous));
        assert!(!unavailable(&ambiguous));
        assert!(!unavailable(
            &Fatal("Kafka partition count changed".into()).into()
        ));
        assert!(!unavailable(&anyhow::anyhow!("BrokerTransportFailure")));
    }
    #[test]
    fn uri_rejects_unsupported_or_ambiguous_delivery_options() {
        let good = Spec::parse(
            "kafka://host1:9092,host2:9092/events?protocol=open-protocol&partition-num=3",
            vec![],
        )
        .unwrap();
        assert_eq!(good.brokers, "host1:9092,host2:9092");
        // TiCDC query binding takes the first partition value.
        assert_eq!(
            Spec::parse("kafka://host/a?partition-num=1&partition-num=2", vec![])
                .unwrap()
                .partitions,
            Some(1)
        );
        for uri in [
            "kafka://host/",
            "kafka://host/a?partition-num=0",
            "kafka://user:secret@host/a",
            "kafka://host/__consumer_offsets",
            "kafka://host/a?transactional-id=x",
        ] {
            assert!(Spec::parse(uri, vec![]).is_err(), "{uri}");
        }
        assert!(Spec::parse(
            "kafka://host/default",
            vec![Route {
                matcher: vec!["db.*".into()],
                topic: "{unknown}".into()
            }]
        )
        .is_err());
        assert_eq!(table_hash("test", "items"), 0xb942b399);
    }
    #[test]
    fn codec_options_preserve_old_open_bindings_and_reject_protocol_mixes() {
        let open = Spec::parse("kafka://host/events", vec![]).unwrap();
        let saved = serde_json::to_value(&open).unwrap();
        assert!(saved.get("canal").is_none());
        assert_eq!(serde_json::from_value::<Spec>(saved).unwrap(), open);
        let canal=Spec::parse("kafka://host/events?protocol=canal-json&enable-tidb-extension=true&content-compatible=true",vec![]).unwrap();
        assert_eq!(
            canal.canal,
            Some(crate::canal::Config {
                enable_tidb_extension: true,
                content_compatible: true,
                ..Default::default()
            })
        );
        for uri in [
            "kafka://host/events?enable-tidb-extension=true",
            "kafka://host/events?protocol=canal-json&content-compatible=1",
        ] {
            assert!(Spec::parse(uri, vec![]).is_err(), "{uri}");
        }
    }
}

#[cfg(test)]
mod admission_tests {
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
}

#[cfg(test)]
mod security_test {
    use super::security::*;
    use anyhow::Result;
    use serde_json::Value;
    use std::{fs, path::PathBuf, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        sync::oneshot,
    };
    struct Fixture {
        root: PathBuf,
        value: Value,
    }
    impl Fixture {
        fn new() -> Self {
            let root = std::env::temp_dir().join(format!("kafka-tls-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&root).unwrap();
            let value: Value =
                serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json"))
                    .unwrap();
            for (name, id) in value["identities"].as_object().unwrap() {
                fs::write(
                    root.join(format!("{name}.pem")),
                    id["cert"].as_str().unwrap(),
                )
                .unwrap();
                fs::write(
                    root.join(format!("{name}-key.pem")),
                    id["key"].as_str().unwrap(),
                )
                .unwrap();
            }
            Self { root, value }
        }
        fn path(&self, name: &str) -> String {
            self.root.join(name).to_string_lossy().into_owned()
        }
        fn spec(&self, ca: &str, identity: &str, insecure: bool) -> Spec {
            Spec {
                enabled: true,
                ca: self.path(&format!("{ca}.pem")),
                cert: self.path(&format!("{identity}.pem")),
                key: self.path(&format!("{identity}-key.pem")),
                insecure,
            }
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
    async fn broker(
        fixture: &Fixture,
        identity: &str,
    ) -> (
        std::net::SocketAddr,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        broker_stream(fixture, identity, false).await
    }
    async fn broker_stream(
        fixture: &Fixture,
        identity: &str,
        disconnect: bool,
    ) -> (
        std::net::SocketAddr,
        oneshot::Sender<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let server = crate::tls::Transport::new(
            crate::tls::Spec {
                ca: fixture.path("root.pem"),
                cert: fixture.path(&format!("{identity}.pem")),
                key: fixture.path(&format!("{identity}-key.pem")),
                allowed: vec!["client".into()],
                mtls: true,
            },
            false,
        )
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(server.server_config().unwrap().unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                 _=&mut stopped=>break,
                 socket=listener.accept()=>{let(socket,_)=socket.unwrap();let acceptor=acceptor.clone();tasks.spawn(async move {
                  let Ok(mut stream)=acceptor.accept(socket).await else{return;};
                  while let Ok(length)=stream.read_i32().await {
                   if !(8..1<<20).contains(&length){break;}
                   let mut request=vec![0;length as usize];if stream.read_exact(&mut request).await.is_err(){break;}
                   let api=i16::from_be_bytes([request[0],request[1]]);assert_eq!(i16::from_be_bytes([request[2],request[3]]),0);
                   if api==18 {
                    let mut response=request[4..8].to_vec();response.extend(0i16.to_be_bytes());response.extend(4i32.to_be_bytes());for key in 0i16..4 {response.extend(key.to_be_bytes());response.extend(0i16.to_be_bytes());response.extend(0i16.to_be_bytes());}
                    if stream.write_all(&(response.len()as i32).to_be_bytes()).await.is_err()||stream.write_all(&response).await.is_err(){break;}
                    continue;
                   }
                   assert_eq!(api,3);
                   // Native Metadata v0 response: one broker, no topics. Addresses in
                   // encrypted metadata must be used by later requests with the same policy.
                   let mut response=request[4..8].to_vec();response.extend(1i32.to_be_bytes());response.extend(1i32.to_be_bytes());response.extend(9i16.to_be_bytes());response.extend(b"127.0.0.1");response.extend(i32::from(address.port()).to_be_bytes());response.extend(0i32.to_be_bytes());
                   if stream.write_all(&(response.len()as i32).to_be_bytes()).await.is_err()||stream.write_all(&response).await.is_err(){break;}
                   if disconnect {break;}
                  }
                 });}
                }
            }
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        });
        (address, stop, task)
    }

    #[tokio::test]
    async fn automatic_kafka_tls_reloads_identity_on_the_same_client_after_disconnect() -> Result<()>
    {
        let fixture = Fixture::new();
        let (address, stop, task) = broker_stream(&fixture, "server", true).await;
        let mut spec = super::Spec::parse(&format!("kafka://{address}/events"), vec![])?;
        spec.tls = Some(fixture.spec("root", "client", false));
        let clients = super::Clients::open(&spec)?;
        assert!(matches!(clients.as_ref(), super::Clients::Wire(_)));
        assert!(spec.version.is_none());
        async fn accepted(clients: &super::Clients) -> bool {
            // The broker closes each metadata exchange. A cached socket can report
            // EOF once; the next attempt must perform a fresh authenticated handshake.
            for _ in 0..2 {
                if matches!(
                    tokio::time::timeout(Duration::from_secs(2), clients.cluster()).await,
                    Ok(Ok(_))
                ) {
                    return true;
                }
            }
            false
        }
        assert!(accepted(&clients).await);
        let cert = fs::read(fixture.path("client.pem"))?;
        let key = fs::read(fixture.path("client-key.pem"))?;
        fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem"))?;
        fs::copy(
            fixture.path("unknown-key.pem"),
            fixture.path("client-key.pem"),
        )?;
        assert!(!accepted(&clients).await);
        fs::write(fixture.path("client.pem"), &cert)?;
        fs::write(fixture.path("client-key.pem"), &key)?;
        assert!(accepted(&clients).await);
        fs::write(fixture.path("client.pem"), "invalid PEM")?;
        assert!(!accepted(&clients).await);
        fs::write(fixture.path("client.pem"), cert)?;
        assert!(accepted(&clients).await);
        assert!(spec.version.is_none());
        drop(clients);
        let _ = stop.send(());
        task.await?;
        Ok(())
    }
    #[tokio::test]
    async fn pinned_kafka_tls_verifies_certificates_and_only_bypasses_when_explicit() {
        let fixture = Fixture::new();
        let cases = [
            ("server", "root", "client", false, true),
            ("server", "foreign", "client", false, false),
            ("server", "root", "unknown", false, false),
            ("server", "root", "expired", false, false),
            ("bad-host", "root", "client", false, false),
            ("bad-host", "root", "client", true, true),
            ("expired", "root", "client", false, false),
            ("expired", "root", "client", true, true),
            ("client-only", "root", "client", false, false),
            ("client-only", "root", "client", true, true),
        ];
        for (server_id, ca, client_id, insecure, expected) in cases {
            let (address, stop, task) = broker(&fixture, server_id).await;
            let mut spec = super::Spec::parse(
                &format!("kafka://{address}/events?kafka-version=0.9.0.1"),
                vec![],
            )
            .unwrap();
            spec.tls = Some(fixture.spec(ca, client_id, insecure));
            let client = crate::kafka_wire::Client::new(&spec, "0.9.0.1").unwrap();
            let result = tokio::time::timeout(Duration::from_secs(2), client.metadata(None)).await;
            let accepted = matches!(result, Ok(Ok(_)));
            drop(client);
            let _ = stop.send(());
            task.await.unwrap();
            assert_eq!(
                accepted, expected,
                "{server_id}/{ca}/{client_id}/insecure={insecure}"
            );
        }
    }
    #[tokio::test]
    async fn pinned_kafka_tls_reloads_identity_after_a_connection_is_replaced() -> Result<()> {
        let fixture = Fixture::new();
        let mut spec =
            super::Spec::parse("kafka://127.0.0.1:1/events?kafka-version=0.9.0.1", vec![])?;
        spec.tls = Some(fixture.spec("root", "client", false));
        let transport = Transport::new(spec.tls.as_ref())?;
        async fn request(transport: &Transport, fixture: &Fixture) -> bool {
            let (address, stop, task) = broker(fixture, "server").await;
            let result: Result<bool> = async {
                let mut connection = transport.connect(&address.to_string()).await?;
                let mut frame = vec![];
                frame.extend(3i16.to_be_bytes());
                frame.extend(0i16.to_be_bytes());
                frame.extend(42i32.to_be_bytes());
                frame.extend(0i16.to_be_bytes());
                frame.extend((-1i32).to_be_bytes());
                connection
                    .write_all(&(frame.len() as i32).to_be_bytes())
                    .await?;
                connection.write_all(&frame).await?;
                let length = connection.read_i32().await?;
                anyhow::ensure!((4..1 << 20).contains(&length));
                let mut response = vec![0; length as usize];
                connection.read_exact(&mut response).await?;
                Ok(response[..4] == 42i32.to_be_bytes())
            }
            .await;
            let _ = stop.send(());
            task.await.unwrap();
            result.unwrap_or(false)
        }
        // A full metadata exchange proves both peers completed certificate auth.
        async fn metadata(spec: &super::Spec, fixture: &Fixture) -> bool {
            let (address, stop, task) = broker(fixture, "server").await;
            let mut spec = spec.clone();
            spec.brokers = address.to_string();
            let client = crate::kafka_wire::Client::new(&spec, "0.9.0.1").unwrap();
            let ok = client.metadata(None).await.is_ok();
            drop(client);
            let _ = stop.send(());
            task.await.unwrap();
            ok
        }
        assert!(metadata(&spec, &fixture).await);
        // Retain the same resolver/config across new handshakes; unlike rebuilding a
        // client, this catches accidental one-time identity loading.
        assert!(request(&transport, &fixture).await);
        fs::copy(fixture.path("unknown.pem"), fixture.path("client.pem"))?;
        fs::copy(
            fixture.path("unknown-key.pem"),
            fixture.path("client-key.pem"),
        )?;
        assert!(!request(&transport, &fixture).await);
        fs::write(
            fixture.path("client.pem"),
            fixture.value["identities"]["client"]["cert"]
                .as_str()
                .unwrap(),
        )?;
        fs::write(
            fixture.path("client-key.pem"),
            fixture.value["identities"]["client"]["key"]
                .as_str()
                .unwrap(),
        )?;
        assert!(request(&transport, &fixture).await);
        assert!(metadata(&spec, &fixture).await);
        Ok(())
    }
}

#[cfg(test)]
mod topic_subset_test {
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
            let error = match Kafka::connect(
                spec.clone(),
                &format!("other_{feed}"),
                registry.clone(),
            )
            .await
            {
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
            assert!(
                error.is::<Fatal>() && error.to_string().contains("changed partition count: 3->5")
            );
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
}

#[cfg(test)]
mod client_id_test {
    use super::*;
    use serde_json::json;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn native_client_id_precedence_validation_and_persisted_bindings() {
        let prepared = crate::replica_validation::prepare(
        &json!({"sink_uri":"kafka://localhost/events", "replica_config":{"sink":{"protocol":"open-protocol","kafka_config":{"kafka_client_id":"file_ID.1"}}}}),
        |_| async { Ok(()) },
    ).await.unwrap();
        for (query, expected) in [
            ("", "file_ID.1"),
            ("?kafka-client-id=", "file_ID.1"),
            ("?kafka-client-id=uri-ID_2", "uri-ID_2"),
            ("?kafka-client-id=first&kafka-client-id=second", "first"),
            ("?kafka-client-id=&kafka-client-id=second", "file_ID.1"),
            ("?kafka-client-id=%41%2E%5F%2D09", "A._-09"),
        ] {
            let uri = format!("kafka://localhost/events{query}");
            crate::native_create::runtime_guard(&prepared.replica, &uri)
                .await
                .unwrap();
            let crate::mq::Spec::Kafka(spec) =
                crate::mq::Spec::native(&uri, &prepared.replica).unwrap()
            else {
                panic!("not Kafka");
            };
            let saved = serde_json::to_value(&spec).unwrap();
            assert_eq!(saved["client_id"], expected, "{query}");
            let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
            restored.validate().unwrap();
            assert_eq!(serde_json::to_value(restored).unwrap(), saved);
        }
        let mut invalid_file = prepared.replica.clone();
        invalid_file["sink"]["kafka_config"]["kafka_client_id"] = json!("bad/file");
        let crate::mq::Spec::Kafka(valid) = crate::mq::Spec::native(
            "kafka://localhost/events?kafka-client-id=uri-valid",
            &invalid_file,
        )
        .unwrap() else {
            panic!("not Kafka");
        };
        assert_eq!(
            serde_json::to_value(valid).unwrap()["client_id"],
            "uri-valid"
        );
        assert!(crate::mq::Spec::native(
            "kafka://localhost/events?kafka-client-id=",
            &invalid_file
        )
        .is_err());
        for raw in [
            "^invalid$",
            "a+b",
            "a%2Bb",
            "%E4%B8%AD%E6%96%87",
            "a%00b",
            "a/b",
            "%FF",
        ] {
            assert!(
                Spec::parse(
                    &format!("kafka://localhost/events?kafka-client-id={raw}"),
                    vec![]
                )
                .is_err(),
                "{raw}"
            );
        }
        for suffix in ["", "?kafka-client-id="] {
            let spec = Spec::parse(&format!("kafka://localhost/events{suffix}"), vec![]).unwrap();
            let saved = serde_json::to_value(&spec).unwrap();
            assert!(saved.get("client_id").is_none());
            assert_eq!(serde_json::from_value::<Spec>(saved).unwrap(), spec);
        }
        let mut corrupt =
            serde_json::to_value(Spec::parse("kafka://localhost/events", vec![]).unwrap()).unwrap();
        corrupt["client_id"] = json!("bad/id");
        assert!(serde_json::from_value::<Spec>(corrupt)
            .unwrap()
            .validate()
            .is_err());
    }

    #[tokio::test]
    async fn native_client_id_reaches_admission_and_automatic_producer_requests() {
        let root = std::env::temp_dir().join(format!("client-id-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json"))
                .unwrap();
        for (name, identity) in fixture["identities"].as_object().unwrap() {
            std::fs::write(
                root.join(format!("{name}.pem")),
                identity["cert"].as_str().unwrap(),
            )
            .unwrap();
            std::fs::write(
                root.join(format!("{name}-key.pem")),
                identity["key"].as_str().unwrap(),
            )
            .unwrap();
        }
        let path = |name: &str| {
            root.join(format!("{name}.pem"))
                .to_string_lossy()
                .into_owned()
        };
        let server = crate::tls::Transport::new(
            crate::tls::Spec {
                ca: path("root"),
                cert: path("server"),
                key: path("server-key"),
                allowed: vec!["client".into()],
                mtls: true,
            },
            false,
        )
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(server.server_config().unwrap().unwrap());
        for (serial, (tls, version, producer)) in [
            (false, None, false),
            (false, Some("0.9.0.1"), false),
            (true, None, false),
            (true, Some("0.9.0.1"), false),
            (false, None, true),
        ]
        .into_iter()
        .enumerate()
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let expected = format!("client_ID-{serial}");
            let accepted = acceptor.clone();
            let observed = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut stream: security::Connection = if tls {
                    Box::new(accepted.accept(socket).await.unwrap())
                } else {
                    Box::new(socket)
                };
                let length = stream.read_i32().await.unwrap();
                assert!((10..1 << 20).contains(&length));
                let mut bytes = vec![0; length as usize];
                stream.read_exact(&mut bytes).await.unwrap();
                let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
                assert!(10 + size <= bytes.len());
                String::from_utf8(bytes[10..10 + size].to_vec()).unwrap()
            });
            let uri = format!(
                "kafka://{address}/events?kafka-client-id={expected}{}",
                version
                    .map(|v| format!("&kafka-version={v}"))
                    .unwrap_or_default()
            );
            let replica = if tls {
                json!({"sink":{"kafka_config":{"enable_tls":true,"ca":path("root"),"cert":path("client"),"key":path("client-key")}}})
            } else {
                Value::Null
            };
            let result = tokio::time::timeout(Duration::from_secs(8), async {
                if producer {
                    let spec = Spec::parse(&uri, vec![]).unwrap();
                    Clients::open(&spec).unwrap().cluster().await.map(|_| ())
                } else {
                    probe_native_metadata(&uri, Some(&replica), false).await
                }
            })
            .await;
            assert!(result.is_ok(), "metadata request did not terminate");
            assert!(
                result.unwrap().is_err(),
                "capture peer returns no Kafka response"
            );
            assert_eq!(
                observed.await.unwrap(),
                expected,
                "tls={tls},version={version:?},producer={producer}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod default_client_id_test {
    use super::*;
    use serde_json::json;
    use tokio::io::AsyncReadExt;

    #[test]
    fn default_client_id_matches_complete_native_options_oracle() {
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-default-client-native.json"
        ))
        .unwrap();
        assert_eq!(rows.len(), 39);
        for row in rows {
            let replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"kafka_client_id":row["file"]}}});
            let uri = format!(
                "kafka://localhost/events?{}",
                row["query"].as_str().unwrap()
            );
            let spec = Spec::parse_native(&uri, &replica);
            let identity = client_id::Identity {
                keyspace: row["keyspace"].as_str().unwrap().into(),
                name: row["name"].as_str().unwrap().into(),
            };
            let actual = spec.and_then(|spec| {
                spec.for_capture(row["capture"].as_str().unwrap(), Some(&identity))
            });
            assert_eq!(actual.is_err(), row["error"].as_bool().unwrap(), "{row}");
            if let Ok(actual) = actual {
                assert_eq!(
                    actual.client_id(),
                    row["id"].as_str().unwrap(),
                    "native generated identity {row}"
                );
            }
        }
    }

    #[test]
    fn default_client_id_is_runtime_only_and_refreshes_after_binding_restore() {
        let spec = Spec::parse_native(
            "kafka://localhost/events",
            &json!({"sink":{"protocol":"open-protocol"}}),
        )
        .unwrap();
        let saved = serde_json::to_value(&spec).unwrap();
        assert!(saved.get("client_id").is_none());
        let identity = client_id::Identity::native("orders-1");
        let first = spec.for_capture("capture-a:8300", Some(&identity)).unwrap();
        assert_eq!(
            first.client_id(),
            "TiCDC_producer_capture-a_8300_default_orders-1",
            "native generated identity"
        );
        assert_eq!(serde_json::to_value(&first).unwrap(), saved);
        let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
        let second = restored
            .for_capture("capture-b:8301", Some(&identity))
            .unwrap();
        assert_eq!(
            second.client_id(),
            "TiCDC_producer_capture-b_8301_default_orders-1"
        );
        assert_eq!(serde_json::to_value(&second).unwrap(), saved);
        assert_ne!(first.client_id(), second.client_id());
    }

    #[test]
    fn default_client_id_keeps_explicit_and_legacy_omitted_bindings_stable() {
        let identity = client_id::Identity::native("orders-1");
        let explicit = Spec::parse(
            "kafka://localhost/events?kafka-client-id=explicit.ID_1",
            vec![],
        )
        .unwrap();
        let saved = serde_json::to_value(&explicit).unwrap();
        for address in ["capture-a:8300", "中文", "[::1]:8300"] {
            let effective = explicit.for_capture(address, Some(&identity)).unwrap();
            assert_eq!(effective.client_id(), "explicit.ID_1");
            assert_eq!(serde_json::to_value(effective).unwrap(), saved);
        }
        let legacy = Spec::parse("kafka://localhost/events", vec![]).unwrap();
        let before = serde_json::to_value(&legacy).unwrap();
        assert_eq!(
            legacy
                .for_capture("capture-a:8300", None)
                .unwrap()
                .client_id(),
            "ticdc-rs"
        );
        assert_eq!(serde_json::to_value(legacy).unwrap(), before);
    }

    #[tokio::test]
    async fn default_client_id_context_reaches_metadata_tls_and_automatic_producer() {
        let root = std::env::temp_dir().join(format!("default-client-id-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json"))
                .unwrap();
        for (name, identity) in fixture["identities"].as_object().unwrap() {
            std::fs::write(
                root.join(format!("{name}.pem")),
                identity["cert"].as_str().unwrap(),
            )
            .unwrap();
            std::fs::write(
                root.join(format!("{name}-key.pem")),
                identity["key"].as_str().unwrap(),
            )
            .unwrap();
        }
        let path = |name: &str| {
            root.join(format!("{name}.pem"))
                .to_string_lossy()
                .into_owned()
        };
        let server = crate::tls::Transport::new(
            crate::tls::Spec {
                ca: path("root"),
                cert: path("server"),
                key: path("server-key"),
                allowed: vec!["client".into()],
                mtls: true,
            },
            false,
        )
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(server.server_config().unwrap().unwrap());
        for (tls, version, producer) in [
            (false, None, false),
            (false, Some("0.9.0.1"), false),
            (true, None, false),
            (true, Some("0.9.0.1"), false),
            (false, None, true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let accepted = acceptor.clone();
            let observed = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut stream: security::Connection = if tls {
                    Box::new(accepted.accept(socket).await.unwrap())
                } else {
                    Box::new(socket)
                };
                let length = stream.read_i32().await.unwrap();
                assert!((10..1 << 20).contains(&length));
                let mut bytes = vec![0; length as usize];
                stream.read_exact(&mut bytes).await.unwrap();
                let size = i16::from_be_bytes(bytes[8..10].try_into().unwrap()) as usize;
                assert!(10 + size <= bytes.len());
                String::from_utf8(bytes[10..10 + size].to_vec()).unwrap()
            });
            let uri = format!(
                "kafka://{address}/events{}",
                version
                    .map(|v| format!("?kafka-version={v}"))
                    .unwrap_or_default()
            );
            let replica = if tls {
                json!({"sink":{"protocol":"open-protocol","kafka_config":{"enable_tls":true,"ca":path("root"),"cert":path("client"),"key":path("client-key")}}})
            } else {
                json!({"sink":{"protocol":"open-protocol"}})
            };
            let identity = client_id::Identity::native("orders-1");
            let result = tokio::time::timeout(Duration::from_secs(8), async {
                if producer {
                    let spec = Spec::parse_native(&uri, &replica)
                        .unwrap()
                        .for_capture("capture-a:8300", Some(&identity))
                        .unwrap();
                    Clients::open(&spec).unwrap().cluster().await.map(|_| ())
                } else {
                    probe_native_metadata_at(
                        &uri,
                        Some(&replica),
                        false,
                        Some(("capture-a:8300", &identity)),
                    )
                    .await
                }
            })
            .await;
            assert!(result.is_ok(), "metadata request did not terminate");
            assert!(
                result.unwrap().is_err(),
                "capture peer sends no Kafka response"
            );
            assert_eq!(
                observed.await.unwrap(),
                "TiCDC_producer_capture-a_8300_default_orders-1",
                "native generated identity tls={tls},version={version:?},producer={producer}"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod codec_config_tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn native_file_and_uri_limits_reach_the_runtime_binding() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/codec-file-limit-api-witnesses.json"
        ))
        .unwrap();
        let producer_fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-producer-codec-bind-boundary.json"
        ))
        .unwrap();
        let producer_rows = producer_fixture["rows"].as_array().unwrap();
        assert_eq!(producer_rows.len(), 36);
        let mut producer_boundaries = 0;
        for row in fixture["cases"].as_array().unwrap() {
            let uri = row["uri"].as_str().unwrap();
            let bound = crate::config_binding::bind(
                &serde_json::to_vec(&json!({
                    "sink_uri":uri,"replica_config":row["api_replica"]
                }))
                .unwrap(),
            )
            .unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async {
                panic!("disabled consistency must not access storage")
            })
            .await
            .unwrap();
            let result = crate::mq::Spec::native(uri, &prepared.replica);
            let expected_error = if row["apply_error"]["nil"] == false {
                &row["apply_error"]
            } else {
                &row["validation_error"]
            };
            if expected_error["nil"] == false {
                let error = result.expect_err("invalid codec limits must be rejected");
                if let Some(producer) = producer_rows
                    .iter()
                    .find(|sample| sample["id"] == row["id"])
                {
                    // The full producer binds URL integers before the codec helper.
                    // Replay the helper separately to retain every original codec assertion.
                    assert_eq!(producer["uri"], row["uri"]);
                    assert_eq!(producer["api_replica"], row["api_replica"]);
                    assert_eq!(error.to_string(), producer["error"].as_str().unwrap());
                    assert_eq!(producer["error_code"], "CDC:ErrKafkaInvalidConfig");
                    let mut codec = crate::codec_config::Limits::default();
                    let helper_error = codec
                        .apply(
                            &crate::compat::uri::Uri::parse(uri).unwrap(),
                            Some(&prepared.replica["sink"]["kafka_config"]),
                        )
                        .unwrap_err();
                    assert_eq!(helper_error.code, expected_error["code"].as_str().unwrap());
                    assert_eq!(
                        helper_error.to_string(),
                        expected_error["message"].as_str().unwrap()
                    );
                    producer_boundaries += 1;
                } else {
                    let error = error.downcast_ref::<crate::codec_config::Error>().unwrap();
                    assert_eq!(error.code, expected_error["code"].as_str().unwrap());
                }
            } else {
                let crate::mq::Spec::Kafka(spec) = result.unwrap() else {
                    panic!("wrong sink")
                };
                assert_eq!(
                    spec.max_message_bytes as u64,
                    row["after"]["max_message_bytes"].as_u64().unwrap()
                );
                assert_eq!(
                    spec.max_batch_size as u64,
                    row["after"]["max_batch_size"].as_u64().unwrap()
                );
                crate::native_create::runtime_guard(&prepared.replica, uri)
                    .await
                    .unwrap();
            }
        }
        assert_eq!(producer_boundaries, 36);
        let mut replica = crate::config_binding::replica_defaults();
        replica["sink"]["protocol"] = json!("open-protocol");
        replica["sink"]["kafka_config"] = json!({"codec_config":{
            "max_batch_size":10001,"enable_tidb_extension":true
        }});
        assert!(
            crate::native_create::runtime_guard(&replica, "kafka://127.0.0.1:9092/topic")
                .await
                .is_err()
        );
    }

    #[test]
    fn encoder_budget_and_librdkafka_transport_limits_remain_independent() {
        for requested in [1, 255, 256, 100000001, 1_000_000_000, i64::MAX as usize] {
            let spec = Spec::parse(
                &format!(
                "kafka://127.0.0.1:9092/topic?max-message-bytes={requested}&max-batch-size=10001"
            ),
                vec![],
            )
            .unwrap();
            assert_eq!(spec.max_message_bytes, requested);
            let producer: rdkafka::producer::BaseProducer = rdkafka::ClientConfig::new()
                // No bootstrap servers: verify the real SDK's config range without
                // opening a broker connection or sending any records.
                .set("log_level", "0")
                .set(
                    "message.max.bytes",
                    crate::codec_config::transport_max_bytes(requested).to_string(),
                )
                .create()
                .unwrap();
            drop(producer);
        }
        let schema: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/debezium-ddl-original-assertions.json"
        ))
        .unwrap();
        let native = schema["observations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["kind"] == "codec_call")
            .unwrap();
        let table = Table::from_value(&native["table_info"], "test", "table2").unwrap();
        let frame =
            |id| crate::open::Frame::row(&table, 10, None, Some(&[json!(id)]), None, None).unwrap();
        let error = crate::open::packets(vec![frame(1)], 1, 10001)
            .err()
            .expect("actual row exceeds one-byte codec budget");
        assert!(error.is::<crate::large_message::TooLarge>());
        let separate =
            crate::open::batched_packets(vec![frame(1), frame(2)], 4096, 1, 10001).unwrap();
        assert_eq!(separate.len(), 2);
        assert!(separate.iter().all(|p| p.rows_count == 1));
        let packets =
            crate::open::packets(vec![frame(1), frame(2)], i64::MAX as usize, 10001).unwrap();
        assert_eq!(packets.len(), 1);
        assert!(!packets[0].key.is_empty() && !packets[0].value.is_empty());
    }
}

#[cfg(test)]
mod timeouts_binding_test {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn timeout_options_reach_binding_and_the_runtime_guard() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-timeout-original-assertions.json"
        ))
        .unwrap();
        for row in fixture["supplemental_observations"].as_array().unwrap() {
            let uri = row["uri"].as_str().unwrap();
            let bound = crate::config_binding::bind(&serde_json::to_vec(&json!({
            "sink_uri":uri,"replica_config":{"sink":{"protocol":"open-protocol","kafka_config":row["file"]}}
        })).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async {
                panic!("disabled consistency must not access storage")
            })
            .await
            .unwrap();
            match crate::mq::Spec::native(uri, &prepared.replica) {
                Err(error) => {
                    assert_eq!(row["error_nil"], false, "{row}");
                    let error = error.downcast_ref::<timeouts::Error>().unwrap();
                    assert_eq!(error.code(), row["error_code"].as_str().unwrap());
                    assert_eq!(error.to_string(), row["error"].as_str().unwrap());
                    let error = probe_native_metadata(uri, Some(&prepared.replica), false)
                        .await
                        .unwrap_err();
                    assert_eq!(
                        error.downcast_ref::<timeouts::Error>().unwrap().code(),
                        "CDC:ErrKafkaInvalidConfig"
                    );
                }
                Ok(crate::mq::Spec::Kafka(spec)) => {
                    assert_eq!(row["error_nil"], true, "{row}");
                    assert_eq!(
                        serde_json::to_value(spec.timeouts.unwrap_or_default()).unwrap(),
                        row["after"]
                    );
                    crate::native_create::runtime_guard(&prepared.replica, uri)
                        .await
                        .unwrap();
                    let clients = Clients::open(&spec).unwrap();
                    assert!(matches!(&*clients, Clients::Wire(_)));
                }
                Ok(_) => panic!("wrong sink"),
            }
        }
        let plain = Spec::parse("kafka://host/topic", vec![]).unwrap();
        let json = serde_json::to_value(&plain).unwrap();
        assert!(json.get("timeouts").is_none());
        assert_eq!(serde_json::from_value::<Spec>(json).unwrap(), plain);
        let mut replica = crate::config_binding::replica_defaults();
        replica["sink"]["kafka_config"] = json!({"dial_timeout":"1s","unknown_timeout":"1s"});
        assert!(
            crate::native_create::runtime_guard(&replica, "kafka://host/topic")
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod original_client_id_test {
    use crate::kafka::client_id::Identity;
    use serde_json::Value;

    #[test]
    fn client_id_validation_matches_reference_cases() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-kafka-client-id-table.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 5);
        for (index, row) in rows.iter().enumerate() {
            let identity = Identity {
                keyspace: "default".into(),
                name: row["name"].as_str().unwrap().into(),
            };
            let actual = identity.resolve(
                row["capture"].as_str().unwrap(),
                row["configured_id"].as_str().unwrap(),
            );
            println!(
                "ORIGINAL_KAFKA_CLIENT_ID {}",
                serde_json::json!({
                    "index": index,
                    "input": row,
                    "actual_error": actual.is_err(),
                    "actual_id": actual.as_ref().ok(),
                })
            );
            if row["error"].as_bool().unwrap() {
                assert!(actual.is_err(), "{row}");
            } else {
                assert!(actual.is_ok(), "{row}: {actual:?}");
                assert_eq!(actual.unwrap(), row["expected"].as_str().unwrap(), "{row}");
            }
        }
    }
}

#[cfg(test)]
mod acks_test {
    use super::*;
    use serde_json::json;

    #[test]
    fn complete_required_acks_configuration_matches_reference() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-required-acks-native.json"
        ))
        .unwrap();
        let rows: Vec<_> = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "config")
            .collect();
        assert_eq!(rows.len(), 125);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?kafka-version=0.9.0.1&{}",
                row["query"].as_str().unwrap()
            );
            let config = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":row["file_before"]}}});
            let result = Spec::parse_native(&uri, &config);
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            let actual = result
                .as_ref()
                .ok()
                .map(|spec| spec.required_acks.unwrap_or(acks::ALL));
            assert_eq!(
                result.is_ok(),
                row["error_nil"].as_bool().unwrap(),
                "{row}: {error}"
            );
            assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
            assert_eq!(json!(actual), row["producer_required_acks"], "{row}");
            if let Ok(spec) = result {
                let saved = serde_json::to_value(&spec).unwrap();
                let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
                restored.validate().unwrap();
                assert_eq!(restored, spec);
                assert_eq!(serde_json::to_value(restored).unwrap(), saved);
            }
            println!(
                "KAFKA_REQUIRED_ACKS_CONFIG {}",
                json!({"index":row["index"],"query":row["query"],"file_before":row["file_before"],"error_nil":error.is_empty(),"error":error,"producer_required_acks":actual})
            );
        }
    }

    #[tokio::test]
    async fn required_acks_and_auto_create_file_options_reach_native_admission() {
        for ack in [-1, 0, 1] {
            let uri = "kafka://localhost/events?protocol=open-protocol";
            let replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":ack,"auto_create_topic":false}}});
            let bound = crate::config_binding::bind(
                &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica})).unwrap(),
            )
            .unwrap();
            let normalized = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap()
                .replica;
            crate::native_create::runtime_guard(&normalized, uri)
                .await
                .unwrap();
            let spec = Spec::parse_native(uri, &normalized).unwrap();
            assert_eq!(spec.required_acks, Some(ack));
            assert!(!spec.auto_create);
            assert!(matches!(*Clients::open(&spec).unwrap(), Clients::Wire(_)));
        }
        let original = Spec::parse("kafka://localhost/events", vec![]).unwrap();
        let saved = serde_json::to_value(&original).unwrap();
        assert!(saved.get("required_acks").is_none());
        let mut restored: Spec = serde_json::from_value(saved).unwrap();
        assert_eq!(restored.required_acks, None);
        restored.required_acks = Some(2);
        assert!(restored.validate().unwrap_err().is::<retry::Error>());
    }

    #[test]
    fn existing_file_pointer_mutations_match_reference() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-required-acks-native.json"
        ))
        .unwrap();
        let rows: Vec<_> = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "config")
            .collect();
        assert_eq!(rows.len(), 125);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?kafka-version=0.9.0.1&{}",
                row["query"].as_str().unwrap()
            );
            let parsed = crate::compat::uri::Uri::parse(&uri).unwrap();
            let mut file = if row["file_before"].is_null() {
                None
            } else {
                Some(json!({"required_acks":row["file_before"]}))
            };
            let result = (|| -> Result<i16> {
                retry::configured(&parsed)?;
                let bound = acks::Bound::bind(&parsed)?;
                if let Some(file) = file.as_mut() {
                    bound.apply_file_overrides(file);
                }
                client_id::configured(&uri, file.as_ref())?;
                timeouts::Spec::configured(&parsed, file.as_ref())?;
                Ok(bound.configured(file.as_ref())?.unwrap_or(acks::ALL))
            })();
            let after = file.as_ref().map(|file| file["required_acks"].clone());
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            assert_eq!(json!(after), row["file_after"], "{row}");
            assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
            assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
            assert_eq!(json!(result.ok()), row["producer_required_acks"], "{row}");
            println!(
                "KAFKA_REQUIRED_ACKS_FILE_OVERRIDE {}",
                json!({"index":row["index"],"file_after":after,"error":error})
            );
        }
    }

    #[test]
    fn saved_nonzero_file_override_controls_later_zero_uri_update() {
        for before in [None, Some(-1), Some(0), Some(1), Some(2)] {
            let uri = "kafka://localhost/events?protocol=open-protocol&required-acks=1";
            let mut replica = json!({"sink":{"protocol":"open-protocol","kafka_config":{"required_acks":before}}});
            let initial = Spec::parse_native(uri, &replica).unwrap();
            assert_eq!(initial.required_acks, Some(1));
            acks::preserve_file_overrides(uri, &mut replica).unwrap();
            let saved = serde_json::to_vec(&replica).unwrap();
            let restored: Value = serde_json::from_slice(&saved).unwrap();
            assert_eq!(
                restored["sink"]["kafka_config"]["required_acks"],
                json!(before.map(|_| 1))
            );
            let updated_uri = uri.replace("required-acks=1", "required-acks=0");
            let updated = Spec::parse_native(&updated_uri, &restored).unwrap();
            assert_eq!(
                updated.required_acks,
                Some(if before.is_some() { 1 } else { 0 })
            );
            assert_eq!(
                Kafka::shared_topic_format(&initial).unwrap(),
                Kafka::shared_topic_format(&updated).unwrap()
            );
            assert_eq!(saved, serde_json::to_vec(&restored).unwrap());
        }
    }
}

#[cfg(test)]
mod topic_dimensions_test {
    use super::*;
    use serde_json::json;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-topic-dimensions-native.json"
        ))
        .unwrap()
    }

    #[test]
    fn complete_topic_dimension_options_match_reference() {
        let data = fixture();
        let rows = data["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 210);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?{}",
                row["query"].as_str().unwrap()
            );
            let config = json!({"sink":{"protocol":"open-protocol","kafka_config":{"partition_num":row["partition_before"],"replication_factor":row["replication_before"]}}});
            let result = Spec::parse_native(&uri, &config);
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            assert_eq!(
                result.is_ok(),
                row["error_nil"].as_bool().unwrap(),
                "{row}: {error}"
            );
            assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
            let options = result
                .as_ref()
                .ok()
                .map(|spec| (spec.partitions.unwrap_or(0), spec.replication_factor));
            if let Some((partition, replication)) = options {
                assert_eq!(json!(partition), row["partition_num"], "{row}");
                assert_eq!(json!(replication), row["replication_factor"], "{row}");
                let spec = result.unwrap();
                let saved = serde_json::to_value(&spec).unwrap();
                let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
                restored.validate().unwrap();
                assert_eq!(serde_json::to_value(restored).unwrap(), saved);
            }
            println!(
                "KAFKA_TOPIC_DIMENSIONS_CONFIG {}",
                json!({"index":row["index"],"error_nil":error.is_empty(),"error":error,"options":options})
            );
        }
    }

    #[test]
    fn file_topic_dimensions_and_error_priority_match_reference() {
        let data = fixture();
        let rows = data["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 210);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?{}",
                row["query"].as_str().unwrap()
            );
            let parsed = crate::compat::uri::Uri::parse(&uri).unwrap();
            let mut file = json!({"partition_num":row["partition_before"],"replication_factor":row["replication_before"]});
            let result = (|| -> Result<topic_dimensions::Options> {
                retry::configured(&parsed)?;
                let acknowledgements = acks::Bound::bind(&parsed)?;
                let bound = topic_dimensions::Bound::bind(&parsed)?;
                bound.apply_file_overrides(&mut file);
                acknowledgements.apply_file_overrides(&mut file);
                let options = bound.configured(Some(&file))?;
                client_id::configured(&uri, Some(&file))?;
                timeouts::Spec::configured(&parsed, Some(&file))?;
                acknowledgements.configured(Some(&file))?;
                Ok(options)
            })();
            assert_eq!(file["partition_num"], row["partition_after"], "{row}");
            assert_eq!(
                file["replication_factor"], row["replication_after"],
                "{row}"
            );
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
            assert_eq!(error, row["error"].as_str().unwrap(), "{row}");
            if let Ok(options) = result {
                assert_eq!(
                    json!(options.partitions.unwrap_or(0)),
                    row["derived_partition_num"]
                );
                assert_eq!(
                    json!(options.replication_factor),
                    row["derived_replication_factor"]
                );
            }
            println!(
                "KAFKA_TOPIC_DIMENSIONS_FILE {}",
                json!({"index":row["index"],"partition_after":file["partition_num"],"replication_after":file["replication_factor"],"error":error})
            );
        }
    }

    #[test]
    fn partition_count_matches_reference_cases() {
        let selected = topic_dimensions::selected(None, 2);
        assert!(selected.is_ok());
        assert_eq!(selected.unwrap(), 2);
        let selected = topic_dimensions::selected(Some(1), 2);
        assert!(selected.is_ok());
        assert_eq!(selected.unwrap(), 1);
        let selected = topic_dimensions::selected(Some(3), 2);
        assert!(selected.is_err());
        assert_eq!(selected.unwrap_err().to_string(),"[CDC:ErrKafkaInvalidConfig]the number of partition (3) specified in sink-uri is more than that of actual topic (2)");
    }

    #[tokio::test]
    async fn file_topic_dimensions_survive_admission_and_later_zero_uri_updates() {
        let uri="kafka://localhost/events?protocol=open-protocol&partition-num=4&replication-factor=3&required-acks=1";
        let input = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":"open-protocol","kafka_config":{"partition_num":2,"replication_factor":1,"required_acks":-1}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let mut prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let initial = Spec::parse_native(uri, &prepared.replica).unwrap();
        assert_eq!(
            (
                initial.partitions,
                initial.replication_factor,
                initial.required_acks
            ),
            (Some(4), 3, Some(1))
        );
        topic_dimensions::preserve_file_overrides(uri, &mut prepared.replica).unwrap();
        let saved = serde_json::to_vec(&prepared.replica).unwrap();
        let restored: Value = serde_json::from_slice(&saved).unwrap();
        assert_eq!(restored["sink"]["kafka_config"]["partition_num"], 4);
        assert_eq!(restored["sink"]["kafka_config"]["replication_factor"], 3);
        assert_eq!(restored["sink"]["kafka_config"]["required_acks"], 1);
        let updated_uri = uri
            .replace("partition-num=4", "partition-num=0")
            .replace("replication-factor=3", "replication-factor=0")
            .replace("required-acks=1", "required-acks=0");
        crate::native_create::runtime_guard(&restored, &updated_uri)
            .await
            .unwrap();
        let updated = Spec::parse_native(&updated_uri, &restored).unwrap();
        assert_eq!(updated, initial);
        let mut invalid = restored.clone();
        invalid["sink"]["kafka_config"]["partition_num"] = json!(0);
        assert!(crate::native_create::runtime_guard(
            &invalid,
            "kafka://localhost/events?protocol=open-protocol"
        )
        .await
        .unwrap_err()
        .is::<retry::Error>());
        let mut invalid = initial;
        invalid.partitions = Some(0);
        assert!(invalid.validate().unwrap_err().is::<retry::Error>());
    }
}

#[cfg(test)]
mod complete_options_test {
    use super::*;
    use serde_json::json;

    #[test]
    fn complete_options_match_reference_settings() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-kafka-complete-options-native.json"
        ))
        .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 14);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["index"], json!(index));
            let uri = row["uri"].as_str().unwrap();
            assert!(crate::compat::uri::Uri::parse(uri).is_ok(), "{row}");
            let result = Spec::parse(uri, vec![]);
            assert_eq!(result.is_ok(), row["error_nil"].as_bool().unwrap(), "{row}");
            let mut options = Value::Null;
            let error = match result {
                Ok(spec) => {
                    options = json!({
                        "partitions":spec.partitions.unwrap_or(0),
                        "replication_factor":spec.replication_factor,
                        "version":spec.version.as_deref().unwrap_or("2.4.0"),
                        "max_message_bytes":spec.max_message_bytes,
                        "required_acks":spec.required_acks.unwrap_or(-1),
                        "max_retry":spec.max_retry.unwrap_or(retry::DEFAULT),
                        "brokers":spec.brokers.split(',').collect::<Vec<_>>(),
                        "auto_create":spec.auto_create,
                        "compression":spec.compression,
                    });
                    for key in [
                        "partitions",
                        "replication_factor",
                        "version",
                        "max_message_bytes",
                        "required_acks",
                        "max_retry",
                        "brokers",
                        "auto_create",
                        "compression",
                    ] {
                        assert_eq!(options[key], row[key], "{index}: {key}: {row}");
                    }
                    if index == 0 {
                        assert_eq!(spec.client_id, "unit-test");
                        assert_eq!(spec.max_batch_size, 5);
                    }
                    String::new()
                }
                Err(error) => {
                    let error = error.to_string();
                    assert!(
                        error.starts_with("[CDC:ErrKafkaInvalidConfig]"),
                        "{row}: {error}"
                    );
                    match index {
                        2 | 5 | 6 | 7 => assert!(error.contains("invalid syntax"), "{error}"),
                        3 => assert!(error.contains("invalid replication-factor 0"), "{error}"),
                        4 => assert!(error.contains("invalid replication-factor -1"), "{error}"),
                        8 => assert!(error.contains("invalid partition num"), "{error}"),
                        9 => assert!(error.contains("invalid required acks 3"), "{error}"),
                        10 => {}
                        _ => panic!("unexpected failing original case {index}: {error}"),
                    }
                    error
                }
            };
            println!(
                "ORIGINAL_KAFKA_COMPLETE_OPTIONS {}",
                json!({"index":index,"uri":uri,"error":error,"options":options})
            );
        }
    }
}

#[cfg(test)]
mod string_options_test {
    use super::*;
    use serde_json::json;

    fn rows() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-string-options-native.json"
        ))
        .unwrap();
        fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "config")
            .cloned()
            .collect()
    }

    #[test]
    fn merged_string_options_and_factory_errors_match_reference() {
        let rows = rows();
        assert_eq!(rows.len(), 432);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?{}",
                row["query"].as_str().unwrap()
            );
            let config =
                json!({"sink":{"protocol":"open-protocol","kafka_config":row["file_before"]}});
            let result = Spec::parse_native(&uri, &config);
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            assert_eq!(error, row["runtime_error"], "{row}");
            let mut effective = Value::Null;
            if let Ok(spec) = result {
                let version = if row["version_assigned"] == true {
                    Some(row["version"].as_str().unwrap().to_owned())
                } else {
                    None
                };
                assert_eq!(spec.version, version, "{row}");
                assert_eq!(
                    json!(spec.compression as u8),
                    row["compression_code"],
                    "{row}"
                );
                let client = client_id::Identity::native("string-witness")
                    .resolve(row["capture_addr"].as_str().unwrap(), &spec.client_id)
                    .unwrap();
                assert_eq!(json!(client), row["client_id"], "{row}");
                assert_eq!(
                    serde_json::to_value(spec.timeouts.unwrap_or_default()).unwrap(),
                    row["timeouts"],
                    "{row}"
                );
                let saved = serde_json::to_value(&spec).unwrap();
                let restored: Spec = serde_json::from_value(saved.clone()).unwrap();
                restored.validate().unwrap();
                assert_eq!(restored, spec, "{row}");
                effective = json!({"version":spec.version,"compression_code":spec.compression as u8,"client_id":client,"timeouts":spec.timeouts.unwrap_or_default()});
            }
            println!(
                "KAFKA_STRING_CONFIG {}",
                json!({"index":row["index"],"error":error,"effective":effective})
            );
        }
    }

    #[test]
    fn existing_string_file_pointer_mutations_and_apply_error_priority_match_reference() {
        let rows = rows();
        assert_eq!(rows.len(), 432);
        for row in rows {
            let uri = format!(
                "kafka://127.0.0.1:9092/events?{}",
                row["query"].as_str().unwrap()
            );
            let parsed = crate::compat::uri::Uri::parse(&uri).unwrap();
            let mut file = row["file_before"].clone();
            let result = (|| -> Result<()> {
                retry::configured(&parsed)?;
                let acknowledgements = acks::Bound::bind(&parsed)?;
                let dimensions = topic_dimensions::Bound::bind(&parsed)?;
                string_options::apply_file_overrides(&parsed, &mut file);
                dimensions.apply_file_overrides(&mut file);
                acknowledgements.apply_file_overrides(&mut file);
                dimensions.configured(Some(&file))?;
                client_id::configured(&uri, Some(&file))?;
                timeouts::Spec::configured(&parsed, Some(&file))?;
                acknowledgements.configured(Some(&file))?;
                Ok(())
            })();
            let error = result
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default();
            assert_eq!(error, row["apply_error"], "{row}");
            assert_eq!(file, row["file_after"], "{row}");
            println!(
                "KAFKA_STRING_FILE {}",
                json!({"index":row["index"],"error":error,"file_after":file})
            );
        }
    }

    #[tokio::test]
    async fn string_file_overrides_survive_native_admission_persistence_and_empty_uri_updates() {
        let uri = "kafka://localhost/events?protocol=open-protocol&kafka-version=2.6.0&compression=gzip&kafka-client-id=uri-client&dial-timeout=4s&write-timeout=5s&read-timeout=6s";
        let input = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":"open-protocol","kafka_config":{"kafka_version":"2.4.1","compression":" ZSTD ","kafka_client_id":"file-client","dial_timeout":"1s","write_timeout":"2s","read_timeout":"3s"}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let mut prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let initial = crate::mq::Spec::native(uri, &prepared.replica).unwrap();
        string_options::preserve_file_overrides(uri, &mut prepared.replica).unwrap();
        let restored: Value =
            serde_json::from_slice(&serde_json::to_vec(&prepared.replica).unwrap()).unwrap();
        for (field, expected) in [
            ("kafka_version", "2.6.0"),
            ("compression", "gzip"),
            ("kafka_client_id", "uri-client"),
            ("dial_timeout", "4s"),
            ("write_timeout", "5s"),
            ("read_timeout", "6s"),
        ] {
            assert_eq!(restored["sink"]["kafka_config"][field], expected, "{field}");
        }
        let empty = "kafka://localhost/events?protocol=open-protocol&kafka-version=&compression=&kafka-client-id=&dial-timeout=&write-timeout=&read-timeout=";
        crate::native_create::runtime_guard(&restored, empty)
            .await
            .unwrap();
        let updated = crate::mq::Spec::native(empty, &restored).unwrap();
        assert_eq!(
            serde_json::to_value(initial).unwrap(),
            serde_json::to_value(updated).unwrap()
        );
        let mut nil = json!({"sink":{"kafka_config":{"kafka_version":null,"compression":null,"kafka_client_id":null,"dial_timeout":null,"write_timeout":null,"read_timeout":null}}});
        let before = nil.clone();
        string_options::preserve_file_overrides(uri, &mut nil).unwrap();
        assert_eq!(nil, before);
        println!(
            "KAFKA_STRING_PERSISTENCE {}",
            json!({"existing_fields":6,"restored_fields":6,"empty_update_retained":true,"nil_fields_created":false})
        );
    }
}
