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
include!("inline_tests.rs");
pub(crate) mod timeouts;
pub(crate) mod topic_dimensions;
mod topics;

pub(crate) fn is_kafka(uri: &str) -> bool {
    uri.starts_with("kafka://") || uri.starts_with("kafka+ssl://")
}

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
use futures_util::{stream::FuturesUnordered, TryStreamExt};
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
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

#[cfg(test)]
include!("inline_tests_2.rs");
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
    let parsed = crate::go_uri::Uri::parse(uri)?;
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
        let parsed = crate::go_uri::Uri::parse(uri)?;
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
        let parsed = crate::go_uri::Uri::parse(uri)?;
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
        let mut debezium = crate::debezium::Config::default();
        let native_limits = if native_protocol.is_some() {
            let mut limits = crate::codec_config::Limits::default();
            limits.apply(&crate::go_uri::Uri::parse(uri)?, configured)?;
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
                "debezium-disable-schema" => debezium.disable_schema = value.parse()?,
                "avro-decimal-handling-mode" => avro.decimal = value.to_string(),
                "avro-bigint-unsigned-handling-mode" => avro.unsigned = value.to_string(),
                "avro-enable-watermark" => avro.watermark = value.parse()?,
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
            protocol == "debezium" || !seen.contains("debezium-disable-schema"),
            "debezium-disable-schema requires protocol=debezium"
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
                matches!(value, -1 | 0 | 1),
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
    registry: MySqlPool,
    routes: Vec<(Filter, String)>,
    native_router: Option<crate::mq_route::Router>,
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

    pub(crate) async fn connect_using(
        mut spec: Spec,
        feed: &str,
        registry: MySqlPool,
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
        drop(conn);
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
            .canal
            .as_ref()
            .and_then(|c| c.large_message.as_ref())
            .or(spec.open_large_message.as_ref())
            .or(spec.simple.as_ref().and_then(|s| s.large_message.as_ref()))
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
            claim_publisher,
            column_selectors,
            simple_state: Default::default(),
            connect_registry,
            avro,
        });
        let topics: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(topic AS CHAR) FROM tidb_cdc.kafka_topics WHERE feed=?",
        )
        .bind(feed)
        .fetch_all(&kafka.registry)
        .await?;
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
            || spec.debezium.is_some()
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
        let mut down = self.registry.acquire().await?;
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
                return result;
            }
            Clients::Auto { producer, .. } => producer,
        };
        let record = FutureRecord::<[u8], [u8]>::to(topic).partition(partition);
        let record = if packet.tombstone {
            record
        } else {
            record.payload(packet.value.as_slice())
        };
        let record = if packet.key.is_empty() {
            record
        } else {
            record.key(packet.key.as_slice())
        };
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
        result?;
        pending.acknowledged();
        Ok(())
    }
    async fn messages(&self, table: &Table, packets: Vec<Message>) -> Result<()> {
        if packets.is_empty() {
            return Ok(());
        }
        let topic = self.route(&table.db, &table.name)?;
        let ready = self.ready_topic(&topic).await?;
        let partition = (table_hash(&table.db, &table.name) % ready.count as u32) as i32;
        for packet in packets {
            self.send_to_topic(&topic, partition, &packet, &ready)
                .await?;
            packet.acknowledge();
        }
        Ok(())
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
        let mut prepared = Vec::with_capacity(frames.len());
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
            prepared.push(pending.finish(self.spec.max_message_bytes)?);
        }
        crate::open::packets(
            prepared,
            self.spec.max_message_bytes,
            self.spec.max_batch_size,
        )
    }
    async fn row_packets(
        &self,
        table: &Table,
        rows: &[crate::cdcpb::event::Row],
    ) -> Result<Vec<Message>> {
        if let Some(avro) = &self.avro {
            let topic = self.route(&table.db, &table.name)?;
            let mut packets = Vec::new();
            for row in rows {
                if let Some(packet) = avro
                    .row(
                        &topic,
                        table,
                        row,
                        self.spec.max_message_bytes,
                        self.selector(table)?,
                    )
                    .await?
                {
                    packets.push(packet);
                }
            }
            return Ok(packets);
        }
        let selector = self.selector(table)?;
        let packets = if let Some(config) = &self.spec.debezium {
            rows.iter()
                .map(|row| crate::debezium::row(table, row, config, selector))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect()
        } else if let Some(config) = &self.spec.simple {
            rows.iter()
                .map(|row| {
                    crate::simple::row(table, row, config, self.spec.max_message_bytes, selector)
                })
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect()
        } else if let Some(config) = &self.spec.canal {
            crate::canal::row_batch::events(
                table,
                rows,
                config,
                self.spec.max_message_bytes,
                selector,
            )?
        } else {
            let frames = rows
                .iter()
                .map(|row| crate::open::row(table, row, selector))
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .collect();
            self.open_packets(frames).await?
        };
        Ok(packets)
    }
    pub(crate) fn supports_open_window(&self) -> bool {
        self.spec.canal.is_none()
            && self.spec.debezium.is_none()
            && self.spec.avro.is_none()
            && self.spec.simple.is_none()
            && self
                .spec
                .open_large_message
                .as_ref()
                .is_none_or(|spec| spec.claim_check.is_none())
    }

    pub(crate) async fn rows_open_window(
        &self,
        tables: &[&Table],
        groups: Vec<(usize, Vec<crate::cdcpb::event::Row>)>,
    ) -> Result<()> {
        ensure!(
            self.supports_open_window(),
            "mixed-table window requires Open Protocol"
        );
        let mut dimensions = BTreeMap::<String, ReadyTopic>::new();
        let mut partitions = BTreeMap::<(String, i32), Vec<Frame>>::new();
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
            for row in rows {
                let partition = if let Some(router) = &self.native_router {
                    let raw = if row.op_type == 2 {
                        &row.old_value
                    } else {
                        &row.value
                    };
                    if raw.is_empty() {
                        continue;
                    }
                    let values = table.wire_values(&row.key, raw)?;
                    router
                        .partition(table, &values, row.commit_ts)?
                        .index(count as usize, false) as i32
                } else {
                    (table_hash(&table.db, &table.name) % count as u32) as i32
                };
                if let Some(frame) = crate::open::row(table, &row, selector)? {
                    // All frames headed for the same broker partition remain
                    // in original delivery order, even across table switches.
                    partitions
                        .entry((topic.clone(), partition))
                        .or_default()
                        .push(frame);
                }
            }
        }
        // Separate partitions do not have a shared broker ordering contract.
        // The caller cannot publish the global resolved timestamp until *all*
        // packets in this window are acknowledged.
        let mut sends = FuturesUnordered::new();
        for ((topic, partition), frames) in partitions {
            let ready = &dimensions[&topic];
            sends.push(async move {
                for packet in self.open_packets(frames).await? {
                    self.send_to_topic(&topic, partition, &packet, ready)
                        .await?;
                    packet.acknowledge();
                }
                Ok::<_, anyhow::Error>(())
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
        if let Some(router) = &self.native_router {
            if rows.is_empty() {
                return Ok(());
            }
            let topic = self.route(&table.db, &table.name)?;
            let ready = self.ready_topic(&topic).await?;
            let mut groups = std::collections::BTreeMap::<usize, Vec<_>>::new();
            for row in rows {
                let raw = if row.op_type == 2 {
                    &row.old_value
                } else {
                    &row.value
                };
                if raw.is_empty() {
                    continue;
                }
                let values = table.wire_values(&row.key, raw)?;
                let partition = router
                    .partition(table, &values, row.commit_ts)?
                    .index(ready.count as usize, false);
                groups.entry(partition).or_default().push(row.clone());
            }
            for (partition, group) in groups {
                for packet in self.row_packets(table, &group).await? {
                    self.send_to_topic(&topic, partition as i32, &packet, &ready)
                        .await?;
                    packet.acknowledge();
                }
            }
            return Ok(());
        }
        self.messages(table, self.row_packets(table, rows).await?)
            .await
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
        self.simple_rows(table, rows.len()).await?;
        if let Some(router) = &self.native_router {
            if rows.is_empty() {
                return Ok(());
            }
            let topic = self.route(&table.db, &table.name)?;
            let ready = self.ready_topic(&topic).await?;
            let mut groups =
                std::collections::BTreeMap::<usize, Vec<crate::mq::SnapshotRow<'_>>>::new();
            for values in rows {
                let destination = router
                    .partition(table, values.values, ts)?
                    .index(ready.count as usize, false);
                groups.entry(destination).or_default().push(*values);
            }
            for (destination, values) in groups {
                let packets = if let Some(avro) = &self.avro {
                    let mut packets = Vec::new();
                    for row in &values {
                        packets.push(
                            avro.row_values(
                                &topic,
                                table,
                                ts,
                                Some(row.values),
                                None,
                                None,
                                self.spec.max_message_bytes,
                                selector,
                            )
                            .await?,
                        );
                    }
                    packets
                } else if let Some(config) = &self.spec.debezium {
                    values
                        .iter()
                        .map(|row| {
                            crate::debezium::row_values(
                                table,
                                ts,
                                Some(row.values),
                                None,
                                config,
                                selector,
                                crate::simple::now_ms(),
                            )
                        })
                        .collect::<Result<Vec<_>>>()?
                } else if let Some(config) = &self.spec.simple {
                    values
                        .iter()
                        .map(|row| {
                            crate::simple::row_values(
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
                    )?
                } else {
                    let frames = values
                        .iter()
                        .map(|r| Frame::row(table, ts, partition, Some(r.values), None, selector))
                        .collect::<Result<Vec<_>>>()?;
                    self.open_packets(frames).await?
                };
                for packet in packets {
                    self.send_to_topic(&topic, destination as i32, &packet, &ready)
                        .await?;
                    packet.acknowledge();
                }
            }
            return Ok(());
        }
        let packets = if let Some(avro) = &self.avro {
            let topic = self.route(&table.db, &table.name)?;
            let mut packets = Vec::new();
            for row in rows {
                packets.push(
                    avro.row_values(
                        &topic,
                        table,
                        ts,
                        Some(row.values),
                        None,
                        None,
                        self.spec.max_message_bytes,
                        selector,
                    )
                    .await?,
                );
            }
            packets
        } else if let Some(config) = &self.spec.debezium {
            rows.iter()
                .map(|row| {
                    crate::debezium::row_values(
                        table,
                        ts,
                        Some(row.values),
                        None,
                        config,
                        selector,
                        crate::simple::now_ms(),
                    )
                })
                .collect::<Result<Vec<_>>>()?
        } else if let Some(config) = &self.spec.simple {
            rows.iter()
                .map(|row| {
                    crate::simple::row_values(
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
            )?
        } else {
            let frames = rows
                .iter()
                .map(|row| Frame::row(table, ts, partition, Some(row.values), None, selector))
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
                self.send_to_topic(&topic, partition, &packet, &ready).await?;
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
            member.offer(&self.registry, ts).await?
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
mod tests;

#[cfg(test)]
mod admission_tests;

#[cfg(test)]
mod security_test;

#[cfg(test)]
mod topic_subset_test;

#[cfg(test)]
mod client_id_test;
#[cfg(test)]
mod default_client_id_test;

#[cfg(test)]
mod codec_config_tests;

#[cfg(test)]
mod timeouts_binding_test;

#[cfg(test)]
mod original_client_id_test;

#[cfg(test)]
mod acks_test;

#[cfg(test)]
mod topic_dimensions_test;

#[cfg(test)]
mod complete_options_test;

#[cfg(test)]
mod string_options_test;
