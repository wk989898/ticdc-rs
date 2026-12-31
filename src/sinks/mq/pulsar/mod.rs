//! Pulsar receipts fence the SQL checkpoint. Topic ownership and its exact
//! partition topology are durable; producers share broker access within a feed.
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    canal,
    codec::Table,
    ddl::Fatal,
    filter::{Filter, Spec as FilterSpec},
    message::Message,
    mq::topic_group::{Broker, Member, Topic},
    mq::Route,
};
use ::pulsar::{
    Authentication, ConnectionRetryOptions, OperationRetryOptions, Producer, ProducerOptions,
    Pulsar as Client, TokioExecutor,
};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::MySqlPool;
use std::{
    borrow::Cow,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::sync::Mutex;

mod http_lookup;
pub(crate) mod native_options;
mod oauth;
mod receipts;
pub(crate) mod security;

pub(crate) fn is_pulsar(uri: &str) -> bool {
    [
        "pulsar://",
        "pulsar+ssl://",
        "pulsar+http://",
        "pulsar+https://",
    ]
    .iter()
    .any(|scheme| uri.starts_with(scheme))
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub broker: String,
    pub topic: String,
    pub partitions: Option<u32>,
    pub auto_create: bool,
    pub max_message_bytes: usize,
    pub delivery_timeout_ms: u64,
    pub canal: canal::Config,
    pub routes: Vec<Route>,
    pub token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tls: Option<security::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token_file: Option<security::TokenFile>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inline_auth: Option<security::InlineAuth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    oauth2: Option<oauth::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_router: Option<crate::mq_route::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_selectors: Option<crate::column_selector::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    native_options: Option<native_options::Options>,
}
impl Spec {
    pub fn parse(uri: &str, routes: Vec<Route>) -> Result<Self> {
        let mut url = reqwest::Url::parse(uri)?;
        ensure!(
            matches!(url.scheme(), "pulsar" | "pulsar+ssl")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none(),
            "Pulsar URI requires pulsar:// or pulsar+ssl:// without credentials or fragments"
        );
        let name = percent_encoding::percent_decode_str(url.path().trim_start_matches('/'))
            .decode_utf8()?
            .into_owned();
        let mut spec = Self {
            broker: String::new(),
            topic: topic_name(&name)?,
            partitions: None,
            auto_create: true,
            max_message_bytes: 5 * 1024 * 1024,
            delivery_timeout_ms: 10000,
            canal: canal::Config::default(),
            routes,
            token_env: None,
            tls: None,
            token_file: None,
            inline_auth: None,
            oauth2: None,
            native_router: None,
            column_selectors: None,
            native_options: None,
        };
        let mut seen = BTreeSet::new();
        spec.canal.bind_output_row_key(uri)?;
        for (key, value) in url.query_pairs() {
            if key == "output-row-key" {
                continue;
            }
            ensure!(
                seen.insert(key.to_string()),
                "duplicate Pulsar option {key}"
            );
            match key.as_ref() {
                "protocol" => ensure!(value == "canal-json", "Pulsar requires protocol=canal-json"),
                "enable-tidb-extension" => spec.canal.enable_tidb_extension = value.parse()?,
                "only-output-updated-columns" => {
                    spec.canal.only_output_updated_columns = value.parse()?
                }
                "content-compatible" => spec.canal.content_compatible = value.parse()?,
                "partition-num" => spec.partitions = Some(value.parse()?),
                "auto-create-topic" => spec.auto_create = value.parse()?,
                "max-message-bytes" => spec.max_message_bytes = value.parse()?,
                "delivery-timeout-ms" => spec.delivery_timeout_ms = value.parse()?,
                "auth-token-env" => spec.token_env = Some(value.into_owned()),
                _ => anyhow::bail!("unsupported Pulsar sink option {key}"),
            }
        }
        let port = url.port().unwrap_or(if url.scheme() == "pulsar+ssl" {
            6651
        } else {
            6650
        });
        url.set_port(Some(port))
            .map_err(|_| anyhow::anyhow!("invalid Pulsar broker port"))?;
        url.set_path("");
        url.set_query(None);
        spec.broker = url.as_str().trim_end_matches('/').to_string();
        spec.validate()?;
        Ok(spec)
    }
    pub(crate) fn parse_native(raw: &str, replica: &Value) -> Result<Self> {
        let config = replica["sink"]
            .get("pulsar_config")
            .or_else(|| replica["sink"].get("pulsar-config"))
            .unwrap_or(&Value::Null);
        let native = native_options::Config::new(raw, config)?;
        let mut uri = reqwest::Url::parse(raw)?;
        let fields = uri
            .query_pairs()
            .filter(|(key, _)| {
                matches!(
                    key.as_ref(),
                    "protocol"
                        | "enable-tidb-extension"
                        | "only-output-updated-columns"
                        | "content-compatible"
                        | "partition-num"
                        | "auto-create-topic"
                        | "max-message-bytes"
                        | "delivery-timeout-ms"
                        | "auth-token-env"
                )
            })
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect::<Vec<_>>();
        let tls = matches!(uri.scheme(), "pulsar+ssl" | "pulsar+https");
        let http = matches!(uri.scheme(), "pulsar+http" | "pulsar+https");
        uri.set_scheme(if tls { "pulsar+ssl" } else { "pulsar" })
            .map_err(|_| anyhow::anyhow!("invalid Pulsar scheme"))?;
        let _ = uri.set_username("");
        let _ = uri.set_password(None);
        uri.set_fragment(None);
        uri.set_query(None);
        let mut seen = BTreeSet::new();
        for (key, value) in fields {
            // Repeated query parameters use the first value.
            if seen.insert(key.clone()) {
                uri.query_pairs_mut().append_pair(&key, &value);
            }
        }
        let mut spec = Self::parse(uri.as_str(), vec![])?;
        spec.canal.bind_output_row_key(raw)?;
        spec.topic = topic_name(std::str::from_utf8(&native.default_topic)?)?;
        if http {
            spec.broker = native.broker_url;
        }
        spec.native_options = Some(native.options);
        Ok(spec)
    }
    pub(crate) fn apply_replica(&mut self, replica: &Value) -> Result<()> {
        self.column_selectors = crate::column_selector::Spec::from_replica(replica)?;
        let sink = &replica["sink"];
        let config = sink
            .get("pulsar_config")
            .or_else(|| sink.get("pulsar-config"))
            .unwrap_or(&Value::Null);
        self.native_options = Some(native_options::Options::from_config(config)?);
        (self.inline_auth, self.token_file) = security::native_auth(config)?;
        self.oauth2 = oauth::Spec::from_replica(config)?;
        self.tls = security::Spec::from_config(
            config,
            self.token_env.is_none()
                && self.inline_auth.is_none()
                && self.token_file.is_none()
                && self.oauth2.is_none(),
        )?;
        Ok(())
    }

    pub(crate) fn without_inline_auth(&self) -> Cow<'_, Self> {
        if self.inline_auth.is_none() && self.native_options.is_none() {
            return Cow::Borrowed(self);
        }
        Cow::Owned(Self {
            inline_auth: None,
            // Client/producer timing and compression do not change the logical
            // topic format. Keep existing SQL bindings and topic groups readable.
            native_options: None,
            ..self.clone()
        })
    }

    fn authentication(
        &self,
        timeout: Duration,
    ) -> Result<Option<Box<dyn ::pulsar::authentication::Authentication>>> {
        if let Some(name) = &self.token_env {
            let token = std::env::var(name).with_context(|| {
                format!("Pulsar token environment variable {name} is unavailable")
            })?;
            ensure!(!token.is_empty(), "Pulsar token is empty");
            return Ok(Some(Box::new(Authentication {
                name: "token".into(),
                data: token.into_bytes(),
            })));
        }
        if let Some(auth) = &self.inline_auth {
            return Ok(Some(auth.provider()));
        }
        if let Some(token_file) = &self.token_file {
            return Ok(Some(Box::new(token_file.clone())));
        }
        if let Some(oauth) = &self.oauth2 {
            return Ok(Some(oauth.provider(timeout)?));
        }
        if self.tls.as_ref().is_some_and(|tls| tls.authenticate) {
            return Ok(Some(Box::new(Authentication {
                name: "tls".into(),
                data: Vec::new(),
            })));
        }
        Ok(None)
    }

    pub fn validate(&self) -> Result<()> {
        if let Some(router) = &self.native_router {
            router.compile(true)?;
        }
        if let Some(selectors) = &self.column_selectors {
            selectors.compile(self.native_router.as_ref())?;
        }
        ensure!(
            self.canal
                .large_message
                .as_ref()
                .is_none_or(|spec| spec.claim_check.is_none()),
            "claim-check execution requires Kafka"
        );
        let broker = reqwest::Url::parse(&self.broker)?;
        ensure!(
            matches!(broker.scheme(), "pulsar" | "pulsar+ssl" | "http" | "https")
                && broker.host_str().is_some()
                && broker.username().is_empty()
                && broker.password().is_none()
                && broker.query().is_none()
                && broker.fragment().is_none()
                && (broker.path().is_empty()
                    || matches!(broker.scheme(), "http" | "https") && broker.path() == "/"),
            "invalid Pulsar broker endpoint"
        );
        if let Some(tls) = &self.tls {
            ensure!(
                matches!(broker.scheme(), "pulsar+ssl" | "https"),
                "Pulsar TLS credentials require pulsar+ssl://"
            );
            tls.validate()?;
        }
        if let Some(token_file) = &self.token_file {
            token_file.validate()?;
        }
        if let Some(auth) = &self.inline_auth {
            auth.validate()?;
        }
        if let Some(oauth) = &self.oauth2 {
            oauth.validate()?;
        }
        ensure!(
            topic_name(&self.topic)? == self.topic,
            "Pulsar topic must be canonical"
        );
        ensure!(
            self.partitions.is_none_or(|p| (1..=1024).contains(&p)),
            "partition-num must be 1..1024"
        );
        ensure!(
            (256..=100_000_000).contains(&self.max_message_bytes),
            "max-message-bytes must be 256..100000000"
        );
        ensure!(
            (2000..=600000).contains(&self.delivery_timeout_ms),
            "delivery-timeout-ms must be 2000..600000"
        );
        if let Some(name) = &self.token_env {
            ensure!(
                !name.is_empty()
                    && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    && !name.as_bytes()[0].is_ascii_digit(),
                "auth-token-env must name an environment variable"
            );
        }
        for route in &self.routes {
            FilterSpec {
                rules: route.matcher.clone(),
                case_sensitive: true,
            }
            .compile()?;
            topic_name(
                &route
                    .topic
                    .replace("{schema}", "db")
                    .replace("{table}", "t"),
            )?;
        }
        Ok(())
    }
    fn timeout(&self) -> Duration {
        self.native_options.as_ref().map_or_else(
            || Duration::from_millis(self.delivery_timeout_ms),
            native_options::Options::operation_timeout,
        )
    }
    async fn operation<T>(
        &self,
        request: impl std::future::Future<Output = std::result::Result<T, ::pulsar::Error>>,
    ) -> Result<T> {
        if self.native_options.is_some() {
            // The SDK owns each RPC budget. Connection establishment and HTTP retries
            // have separate deadlines and must not consume one outer RPC budget.
            Box::pin(request).await.map_err(classify)
        } else {
            bounded(self.timeout(), request).await
        }
    }

    async fn client(&self) -> Result<Client<TokioExecutor>> {
        let timeout = self.timeout();
        let mut builder = Client::builder(&self.broker, TokioExecutor)
            .with_connection_retry_options(ConnectionRetryOptions {
                max_retries: 1,
                connection_timeout: self.native_options.as_ref().map_or(
                    timeout.min(Duration::from_secs(5)),
                    native_options::Options::connection_timeout,
                ),
                protocol_handshake_timeout: self
                    .native_options
                    .as_ref()
                    .map(|_| Duration::from_secs(30)),
                tls_connection_timeout_elapsed: self
                    .native_options
                    .as_ref()
                    .is_some_and(|options| options.connection_timeout_ns < 0),
                keep_alive: self.native_options.as_ref().map_or_else(
                    || ConnectionRetryOptions::default().keep_alive,
                    |_| Duration::from_secs(30),
                ),
                ..Default::default()
            })
            .with_operation_retry_options(OperationRetryOptions {
                operation_timeout: timeout,
                retry_delay: Duration::from_millis(100),
                max_retries: Some(0),
            });
        if let Some(tls) = &self.tls {
            builder = builder.with_rustls_config(tls.client_config()?);
        }
        let authentication = self
            .authentication(timeout)?
            .map(http_lookup::SharedAuth::new);
        if matches!(
            reqwest::Url::parse(&self.broker)?.scheme(),
            "http" | "https"
        ) {
            builder = builder.with_lookup_provider(Arc::new(http_lookup::Lookup::new(
                self,
                authentication.clone(),
            )?));
        }
        if let Some(auth) = authentication {
            builder = builder.with_auth_provider(Box::new(auth));
        }
        self.operation(Box::pin(builder.build())).await
    }

    async fn enqueue(
        &self,
        producer: &mut Producer<TokioExecutor>,
        message: ::pulsar::producer::Message,
    ) -> Result<::pulsar::producer::SendFuture> {
        if self.native_options.is_some() {
            Box::pin(producer.send_non_blocking(message))
                .await
                .map_err(classify)
        } else {
            bounded(self.timeout(), producer.send_non_blocking(message)).await
        }
    }

    fn confirm(&self, receipt: ::pulsar::producer::SendFuture) -> receipts::Receipt {
        let native = self.native_options.is_some();
        let deadline = tokio::time::Instant::now() + self.timeout();
        Box::pin(async move {
            if native {
                // The SDK owns the deadline after the batch is sent, including
                // when earlier messages in this bounded queue are still waiting.
                receipt.await.map_err(classify)?;
            } else {
                tokio::time::timeout_at(deadline, receipt)
                    .await
                    .map_err(|_| Unavailable("operation timed out".into()))?
                    .map_err(classify)?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
impl Spec {
    async fn publish(
        &self,
        producer: &mut Producer<TokioExecutor>,
        message: ::pulsar::producer::Message,
    ) -> Result<()> {
        let receipt = self.enqueue(producer, message).await?;
        self.confirm(receipt).await
    }
}

fn topic_name(name: &str) -> Result<String> {
    let full = if name.starts_with("persistent://") || name.starts_with("non-persistent://") {
        name.to_string()
    } else if !name.contains('/') {
        format!("persistent://public/default/{name}")
    } else {
        format!("persistent://{name}")
    };
    let parts: Vec<_> = full
        .strip_prefix("persistent://")
        .or_else(|| full.strip_prefix("non-persistent://"))
        .context("invalid Pulsar persistence mode")?
        .splitn(3, '/')
        .collect();
    ensure!(
        parts.len() == 3
            && parts.iter().all(|p| !p.is_empty())
            && full.len() <= 1024
            && !full
                .chars()
                .any(|c| c.is_control() || c.is_whitespace() || "?#{}".contains(c))
            && !full.contains("://persistent://"),
        "invalid Pulsar topic name {name}"
    );
    ensure!(
        !parts[2]
            .rsplit_once("-partition-")
            .is_some_and(|(_, p)| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit())),
        "Pulsar topic must name the base topic, not a partition"
    );
    Ok(full)
}

/// Pulsar's default partition hash applies JavaStringHash to UTF-8 bytes.
pub fn table_hash(key: &str) -> u32 {
    key.bytes()
        .fold(0u32, |h, b| h.wrapping_mul(31).wrapping_add(u32::from(b)))
}

#[derive(Debug)]
struct Unavailable(String);
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Pulsar transport unavailable: {}", self.0)
    }
}
impl std::error::Error for Unavailable {}
#[derive(Debug)]
struct InjectedSend;
impl std::fmt::Display for InjectedSend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("pulsar sink injected error")
    }
}
impl std::error::Error for InjectedSend {}
#[derive(Debug)]
struct AsyncSend;
impl std::fmt::Display for AsyncSend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("pulsar async send message failed")
    }
}
pub fn unavailable(error: &anyhow::Error) -> bool {
    error.downcast_ref::<Unavailable>().is_some() || error.downcast_ref::<InjectedSend>().is_some()
}
pub(crate) fn warning_code(error: &anyhow::Error) -> Option<&'static str> {
    unavailable(error).then(|| {
        if error.downcast_ref::<AsyncSend>().is_some() {
            "CDC:ErrPulsarAsyncSendMessage"
        } else {
            // The native injection is a plain error without an RFC code.
            "CDC:ErrOwnerUnknown"
        }
    })
}
async fn dml_send(feed: &str, send: impl std::future::Future<Output = Result<()>>) -> Result<()> {
    if crate::failpoints::active("ticdc-rs/pulsar/PulsarSinkAsyncSendError").await {
        log::info!("PulsarSinkAsyncSendError error injected changefeed={feed}");
        return Err(InjectedSend.into());
    }
    send.await.map_err(dml_error)
}
fn dml_error(error: anyhow::Error) -> anyhow::Error {
    if unavailable(&error) {
        error.context(AsyncSend)
    } else {
        error
    }
}
fn classify(error: ::pulsar::Error) -> anyhow::Error {
    use ::pulsar::{
        error::{ConnectionError as C, ProducerError as P, ServiceDiscoveryError as D},
        message::proto::ServerError as E,
        Error,
    };
    fn server(error: &Option<E>) -> bool {
        matches!(
            error,
            Some(
                E::ServiceNotReady
                    | E::TooManyRequests
                    | E::MetadataError
                    | E::PersistenceError
                    | E::ProducerBusy
                    | E::ProducerBlockedQuotaExceededError
                    | E::ProducerBlockedQuotaExceededException
            )
        )
    }
    fn connection(error: &C) -> bool {
        matches!(
            error,
            C::Io(_) | C::Disconnected | C::SlowDown | C::Canceled | C::Shutdown
        ) || matches!(error,C::PulsarError(kind,_) if server(kind))
    }
    let transient = match &error {
        Error::Connection(e) => connection(e),
        Error::Producer(P::Connection(e)) => connection(e),
        Error::ServiceDiscovery(D::Connection(e)) => connection(e),
        Error::ServiceDiscovery(D::Query(kind, _)) => server(kind),
        Error::ServiceDiscovery(D::DnsLookupError | D::Canceled | D::Shutdown) => true,
        _ => false,
    };
    if transient {
        Unavailable(error.to_string()).into()
    } else {
        Fatal(format!("Pulsar delivery failed: {error}")).into()
    }
}
fn bounded<T>(
    timeout: Duration,
    future: impl std::future::Future<Output = std::result::Result<T, ::pulsar::Error>>,
) -> impl std::future::Future<Output = Result<T>> {
    // Box before constructing our async state machine: embedding SDK futures
    // through worker/API layers otherwise exhausts the default debug stack.
    let future = Box::pin(future);
    async move {
        tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| Unavailable("operation timed out".into()))?
            .map_err(classify)
    }
}
struct State {
    client: Client<TokioExecutor>,
    producers: BTreeMap<String, Producer<TokioExecutor>>,
    next_partition: usize,
}
/// Broker connections and producer sequence domains carry no SQL authority.
#[derive(Clone)]
pub(crate) struct Transport(Arc<Mutex<Option<State>>>);
pub struct Pulsar {
    spec: Spec,
    feed: String,
    broker_key: String,
    scope: Option<crate::storage::ShareScope>,
    group_format: Option<String>,
    topic_group: OnceLock<Member>,
    registry: Option<MySqlPool>,
    routes: Vec<(Filter, String)>,
    native_router: Option<crate::mq_route::Router>,
    plans: crate::mq::plans::Cache,
    column_selectors: Option<crate::column_selector::Selectors>,
    state: Arc<Mutex<Option<State>>>,
}
impl Pulsar {
    pub(crate) fn logical_renames(&self) -> bool {
        self.native_router.is_some()
    }
    pub async fn connect(spec: Spec, feed: &str, registry: MySqlPool) -> Result<Arc<Self>> {
        Self::connect_using(spec, feed, registry, None).await
    }
    pub(crate) fn transport(&self) -> Transport {
        Transport(self.state.clone())
    }
    pub(crate) async fn connect_using(
        spec: Spec,
        feed: &str,
        registry: MySqlPool,
        transport: Option<Transport>,
    ) -> Result<Arc<Self>> {
        Self::connect_scoped(spec, feed, registry, transport, None).await
    }

    pub(crate) async fn connect_scoped(
        spec: Spec,
        feed: &str,
        registry: MySqlPool,
        transport: Option<Transport>,
        scope: Option<crate::storage::ShareScope>,
    ) -> Result<Arc<Self>> {
        Self::open(spec, feed, Some(registry), transport, scope).await
    }

    pub(crate) async fn open(
        spec: Spec,
        feed: &str,
        registry: Option<MySqlPool>,
        transport: Option<Transport>,
        scope: Option<crate::storage::ShareScope>,
    ) -> Result<Arc<Self>> {
        spec.validate()?;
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
            .map(|s| s.compile(true))
            .transpose()?;
        let column_selectors = spec
            .column_selectors
            .as_ref()
            .map(|selectors| selectors.compile(spec.native_router.as_ref()))
            .transpose()?;
        let sink = Arc::new(Self {
            broker_key: Self::broker_key(&spec),
            group_format: Self::shared_topic_format(&spec)?,
            scope,
            topic_group: OnceLock::new(),
            spec,
            feed: feed.into(),
            registry,
            routes,
            native_router,
            plans: Default::default(),
            column_selectors,
            state: transport.map_or_else(|| Arc::new(Mutex::new(None)), |value| value.0),
        });
        let mut topics: Vec<String> = if let Some(registry) = &sink.registry {
            sqlx::query_scalar(
                "SELECT CAST(topic AS CHAR) FROM tidb_cdc.pulsar_topics WHERE feed=?",
            )
            .bind(feed)
            .fetch_all(registry)
            .await?
        } else {
            vec![]
        };
        topics.push(sink.spec.topic.clone());
        sink.broadcast(&topics, None).await?;
        Ok(sink)
    }

    pub(crate) fn broker_key(spec: &Spec) -> String {
        format!("{:x}", Sha256::digest(spec.broker.as_bytes()))
    }

    pub(crate) fn shared_topic_format(spec: &Spec) -> Result<Option<String>> {
        if !spec.routes.is_empty()
            || spec
                .native_router
                .as_ref()
                .is_some_and(|router| !router.rules.is_empty())
            || !spec.canal.enable_tidb_extension
        {
            return Ok(None);
        }
        Ok(Some(format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(spec.without_inline_auth().as_ref())?)
        )))
    }
    async fn state<'a>(&self, slot: &'a mut Option<State>) -> Result<&'a mut State> {
        if slot.is_none() {
            let client = self.spec.client().await?;
            *slot = Some(State {
                client,
                producers: BTreeMap::new(),
                next_partition: 0,
            });
        }
        Ok(slot.as_mut().unwrap())
    }
    async fn reset(&self, slot: &mut Option<State>) {
        if let Some(state) = slot.take() {
            let mut closes = tokio::task::JoinSet::new();
            for (_, mut producer) in state.producers {
                closes.spawn(async move {
                    let _ = producer.close().await;
                });
            }
            while closes.join_next().await.is_some() {}
        }
    }
    fn route(&self, db: &str, table: &str) -> Result<String> {
        if let Some(router) = &self.native_router {
            return topic_name(&router.topic(db, table, &self.spec.topic)?);
        }
        let name = self
            .routes
            .iter()
            .find(|(filter, _)| filter.matches(db, table))
            .map(|(_, topic)| topic.replace("{schema}", db).replace("{table}", table))
            .unwrap_or_else(|| self.spec.topic.clone());
        topic_name(&name)
    }
    async fn ensure_topic(&self, state: &mut State, topic: &str) -> Result<Vec<String>> {
        let raw = self
            .spec
            .operation(state.client.lookup_partitioned_topic_number(topic))
            .await?;
        ensure!(raw <= 1024, "Pulsar topic has more than 1024 partitions");
        if !self.spec.auto_create && raw == 0 {
            use ::pulsar::message::proto::command_get_topics_of_namespace::Mode;
            let (tail, mode) = if let Some(tail) = topic.strip_prefix("persistent://") {
                (tail, Mode::Persistent)
            } else {
                (
                    topic
                        .strip_prefix("non-persistent://")
                        .context("invalid Pulsar persistence mode")?,
                    Mode::NonPersistent,
                )
            };
            let parts: Vec<_> = tail.splitn(3, '/').collect();
            let found = self
                .spec
                .operation(
                    state
                        .client
                        .get_topics_of_namespace(format!("{}/{}", parts[0], parts[1]), mode),
                )
                .await?;
            ensure!(
                found.iter().any(|t| t == topic),
                "Pulsar topic {topic} is missing and auto-create-topic=false"
            );
        }
        let names = if raw == 0 {
            vec![topic.to_string()]
        } else {
            (0..raw).map(|n| format!("{topic}-partition-{n}")).collect()
        };
        if self
            .spec
            .partitions
            .is_some_and(|n| n as usize != names.len())
        {
            return Err(Fatal(format!(
                "Pulsar partition count differs from partition-num for {topic}"
            ))
            .into());
        }
        let mut down;
        let claim = if let Some(registry) = &self.registry {
            down = registry.acquire().await?;
            let mut tx = crate::sql_sink::begin_metadata(&mut down).await?;
            let format = self
                .group_format
                .as_deref()
                .filter(|_| topic == self.spec.topic);
            let member = Topic {
                kind: Broker::Pulsar,
                namespace: &self.broker_key,
                name: topic,
            }
            .claim(&mut tx, &self.feed, raw as i32, self.scope.as_ref(), format)
            .await?;
            Some((tx, member))
        } else {
            None
        };
        for name in &names {
            if !state.producers.contains_key(name) {
                let mut options = self.spec.native_options.as_ref().map_or_else(
                    || ProducerOptions {
                        // Logical topic ownership is held in SQL. Captures share the topic.
                        access_mode: Some(
                            ::pulsar::message::proto::ProducerAccessMode::Shared as i32,
                        ),
                        ..Default::default()
                    },
                    native_options::Options::producer_options,
                );
                crate::ticdc_metrics::operations::broker_retries("pulsar", "sdk", 0);
                options.on_resend = Some(Arc::new(|| {
                    crate::ticdc_metrics::operations::broker_retries("pulsar", "sdk", 1);
                }));
                let producer = self
                    .spec
                    .operation(
                        state
                            .client
                            .producer()
                            .with_topic(name)
                            // A new sequence-number domain needs a fresh name even
                            // when broker-side deduplication outlives a restart.
                            .with_name(format!("ticdc-rs-{}", uuid::Uuid::new_v4()))
                            .with_options(options)
                            .build(),
                    )
                    .await?;
                state.producers.insert(name.clone(), producer);
            }
        }
        if let Some((tx, member)) = claim {
            tx.commit().await?;
            if let Some(member) = member {
                self.topic_group.get_or_init(|| member);
            }
        }
        Ok(names)
    }
    async fn enqueue(
        &self,
        state: &mut State,
        topic: &str,
        key: &str,
        message: &Message,
    ) -> Result<::pulsar::producer::SendFuture> {
        let producer = state
            .producers
            .get_mut(topic)
            .context("unregistered Pulsar partition")?;
        let wire_message = ::pulsar::producer::Message {
            payload: message.value.clone(),
            partition_key: if key.is_empty() {
                None
            } else {
                Some(key.into())
            },
            partition_key_b64_encoded: Some(false),
            ..Default::default()
        };
        let result = self.spec.enqueue(producer, wire_message).await;
        if let Err(error) = &result {
            message.log_delivery_error("Pulsar", topic, error);
        }
        result
    }
    async fn send(
        &self,
        state: &mut State,
        topic: &str,
        key: &str,
        message: &Message,
    ) -> Result<()> {
        let pending = crate::ticdc_metrics::operations::BrokerMessage::new("pulsar");
        let receipt = self.enqueue(state, topic, key, message).await?;
        let result = self.spec.confirm(receipt).await;
        if let Err(error) = &result {
            message.log_delivery_error("Pulsar", topic, error);
        } else {
            pending.acknowledged();
        }
        result
    }
    async fn enqueue_dml(
        &self,
        state: &mut State,
        queue: &mut receipts::Queue,
        topic: &str,
        key: &str,
        message: Message,
    ) -> Result<()> {
        dml_send(&self.feed, async {
            queue.reserve(message.value.len()).await?;
            let pending = crate::ticdc_metrics::operations::BrokerMessage::new("pulsar");
            let receipt = self.enqueue(state, topic, key, &message).await?;
            let confirmation = self.spec.confirm(receipt);
            queue.push(
                message,
                topic,
                Box::pin(async move {
                    confirmation.await?;
                    pending.acknowledged();
                    Ok(())
                }),
            );
            Ok(())
        })
        .await
    }
    async fn messages(&self, table: &Table, messages: Vec<Message>) -> Result<()> {
        if messages.is_empty() {
            return Ok(());
        }
        let topic = self.route(&table.db, &table.name)?;
        let key = format!("{}.{}", table.db, table.name);
        let mut guard = self.state.lock().await;
        let result = async {
            let state = self.state(&mut guard).await?;
            let names = self.ensure_topic(state, &topic).await?;
            let partition = &names[table_hash(&key) as usize % names.len()];
            let mut receipts = receipts::Queue::default();
            for message in messages {
                self.enqueue_dml(state, &mut receipts, partition, &key, message)
                    .await?;
            }
            receipts.finish().await.map_err(dml_error)
        }
        .await;
        if result.is_err() {
            self.reset(&mut guard).await;
        }
        result
    }
    async fn broadcast(&self, topics: &[String], message: Option<&Message>) -> Result<()> {
        let mut guard = self.state.lock().await;
        let result = async {
            let state = self.state(&mut guard).await?;
            for topic in topics {
                let names = self.ensure_topic(state, topic).await?;
                if let Some(message) = message {
                    for name in names {
                        self.send(state, &name, "", message).await?;
                    }
                }
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            self.reset(&mut guard).await;
        } else if let Some(message) = message {
            message.acknowledge();
        }
        result
    }
    fn selector(&self, table: &Table) -> Result<Option<&crate::filter::ColumnFilter>> {
        let Some(selectors) = &self.column_selectors else {
            return Ok(None);
        };
        selectors.verify_broker(table, "pulsar", &self.spec.topic, "canal-json")?;
        Ok(selectors.get(table))
    }
    pub async fn register(&self, table: &Table) -> Result<()> {
        self.selector(table)?;
        self.broadcast(&[self.route(&table.db, &table.name)?], None)
            .await
    }
    pub fn rows<'a>(
        &'a self,
        table: &'a Table,
        rows: &'a [crate::cdcpb::event::Row],
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        self.rows_window(vec![(table, rows)])
    }

    /// Contiguous source groups share one bounded receipt queue and one topic
    /// claim per name for this window. Per-table Canal encoding and per-row
    /// native routing are unchanged, as is the original enqueue sequence.
    pub(crate) fn rows_window<'a>(
        &'a self,
        groups: Vec<(&'a Table, &'a [crate::cdcpb::event::Row])>,
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        // Keep native delivery state on the heap before embedding it in the
        // catalog DDL/row pipeline on Tokio's default worker stack.
        Box::pin(async move {
            // Column selection and default-codec validation are preflight
            // checks, even for an empty table batch. No broker connection may
            // mask their terminal RFC errors.
            let mut prepared = Vec::with_capacity(groups.len());
            for (table, rows) in groups {
                let selector = self.selector(table)?;
                let plans = self.plans.get(table);
                let messages = if self.native_router.is_none() {
                    let messages = canal::row_batch::events(
                        table,
                        rows,
                        &self.spec.canal,
                        self.spec.max_message_bytes,
                        selector,
                        &plans,
                    )?;
                    if messages.is_empty() {
                        continue;
                    }
                    messages
                } else {
                    Vec::new()
                };
                let topic = self.route(&table.db, &table.name)?;
                prepared.push((table, rows, selector, messages, topic, plans));
            }
            if prepared.is_empty() {
                return Ok(());
            }
            let mut guard = self.state.lock().await;
            let result = async {
                let state = self.state(&mut guard).await?;
                let mut topics = BTreeMap::<String, Vec<String>>::new();
                let mut receipts = receipts::Queue::default();
                for (table, rows, selector, messages, topic, plans) in prepared {
                    if !topics.contains_key(&topic) {
                        let names = self.ensure_topic(state, &topic).await?;
                        topics.insert(topic.clone(), names);
                    }
                    let names = &topics[&topic];
                    if let Some(router) = &self.native_router {
                        let encoder =
                            canal::RowEncoder::new(table, &self.spec.canal, selector, &plans)?;
                        let plan = router.cached_plan(table, &plans)?;
                        let mask = plans.decode_mask(table, selector, Some(plan));
                        let mut buffers = crate::codec::TypedBuffers::default();
                        for row in rows {
                            let raw = if row.op_type == 2 {
                                &row.old_value
                            } else {
                                &row.value
                            };
                            if raw.is_empty() {
                                continue;
                            }
                            let images = buffers.decode_selected(table, row, mask, true)?;
                            let Some(values) = images.routing_values() else {
                                continue;
                            };
                            let partition = plan.partition(values, row.commit_ts)?;
                            if let Some(message) =
                                encoder.event(row, images, self.spec.max_message_bytes)?
                            {
                                let index = if partition.key.is_empty() {
                                    let p = state.next_partition % names.len();
                                    state.next_partition = state.next_partition.wrapping_add(1);
                                    p
                                } else {
                                    partition.index(names.len(), true)
                                };
                                self.enqueue_dml(
                                    state,
                                    &mut receipts,
                                    &names[index],
                                    &partition.key,
                                    message,
                                )
                                .await?;
                            }
                        }
                    } else {
                        let key = format!("{}.{}", table.db, table.name);
                        let partition = &names[table_hash(&key) as usize % names.len()];
                        for message in messages {
                            self.enqueue_dml(state, &mut receipts, partition, &key, message)
                                .await?;
                        }
                    }
                }
                receipts.finish().await.map_err(dml_error)
            }
            .await;
            if result.is_err() {
                self.reset(&mut guard).await;
            }
            result
        })
    }
    pub(crate) fn snapshot_row_keys(&self) -> bool {
        self.spec.canal.enable_tidb_extension && self.spec.canal.output_row_key
    }
    #[cfg(test)]
    fn snapshot_rows<'a>(
        &'a self,
        table: &'a Table,
        ts: u64,
        rows: &'a [Vec<Value>],
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        Box::pin(async move {
            let rows = rows
                .iter()
                .map(|values| crate::mq::SnapshotRow {
                    values,
                    row_key: None,
                })
                .collect::<Vec<_>>();
            self.snapshot_batch(table, ts, &rows).await
        })
    }
    pub(crate) fn snapshot_batch<'a>(
        &'a self,
        table: &'a Table,
        ts: u64,
        rows: &'a [crate::mq::SnapshotRow<'a>],
    ) -> impl std::future::Future<Output = Result<()>> + Send + 'a {
        // Keep native delivery state on the heap before embedding it in the
        // catalog DDL/row pipeline on Tokio's default worker stack.
        Box::pin(async move {
            let selector = self.selector(table)?;
            let plans = self.plans.get(table);
            if let Some(router) = &self.native_router {
                let topic = self.route(&table.db, &table.name)?;
                let mut guard = self.state.lock().await;
                let result = async {
                    let state = self.state(&mut guard).await?;
                    let names = self.ensure_topic(state, &topic).await?;
                    let mut receipts = receipts::Queue::default();
                    let plan = router.cached_plan(table, &plans)?;
                    let encoder =
                        canal::RowEncoder::new(table, &self.spec.canal, selector, &plans)?;
                    for values in rows {
                        let partition = plan.partition(values.values, ts)?;
                        let message = encoder.encode(
                            ts,
                            Some(values.values),
                            None,
                            self.spec.max_message_bytes,
                            values.row_key,
                        )?;
                        let index = if partition.key.is_empty() {
                            let p = state.next_partition % names.len();
                            state.next_partition = state.next_partition.wrapping_add(1);
                            p
                        } else {
                            partition.index(names.len(), true)
                        };
                        self.enqueue_dml(
                            state,
                            &mut receipts,
                            &names[index],
                            &partition.key,
                            message,
                        )
                        .await?;
                    }
                    receipts.finish().await.map_err(dml_error)
                }
                .await;
                if result.is_err() {
                    self.reset(&mut guard).await;
                }
                return result;
            }
            let messages = canal::row_batch::snapshots(
                table,
                ts,
                rows,
                &self.spec.canal,
                self.spec.max_message_bytes,
                selector,
                &plans,
            )?;
            self.messages(table, messages).await
        })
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
        let Some((db, table)) = metadata
            .and_then(|m| m.header)
            .or(header)
            .or_else(|| names.first())
        else {
            return Ok(());
        };
        let topics = if let Some(router) = &self.native_router {
            let previous = metadata.and_then(|m| m.previous).or_else(|| {
                (kind == 14)
                    .then(|| names.iter().find(|name| name.0 != *db || name.1 != *table))
                    .flatten()
            });
            vec![topic_name(&router.ddl_event_topic(
                db,
                table,
                previous.map(|(db, name)| (db.as_str(), name.as_str())),
                &self.spec.topic,
            )?)?]
        } else {
            names
                .iter()
                .map(|(db, t)| self.route(db, t))
                .collect::<Result<BTreeSet<_>>>()?
                .into_iter()
                .collect::<Vec<_>>()
        };
        let (db, table) =
            crate::mq::ddl_target((db, table), tables, metadata.and_then(|m| m.target_header));
        let message = canal::ddl(
            db,
            table,
            ts,
            kind,
            query,
            &self.spec.canal,
            self.spec.max_message_bytes,
        )?;
        let message = message.with_start_ts(start_ts);
        self.broadcast(&topics, Some(&message)).await
    }
    pub async fn resolved(&self, ts: u64, names: &[(&str, &str)]) -> Result<()> {
        let member = self.topic_group.get();
        let ts = if let Some(member) = member {
            member
                .offer(
                    self.registry
                        .as_ref()
                        .context("shared Pulsar topic requires a registry")?,
                    ts,
                )
                .await?
        } else {
            ts
        };
        let Some(message) = canal::resolved(ts, &self.spec.canal, self.spec.max_message_bytes)?
        else {
            return Ok(());
        };
        let topics = if member.is_some() {
            vec![self.spec.topic.clone()]
        } else if let Some(router) = &self.native_router {
            router
                .active_topics(names.iter().copied(), &self.spec.topic)?
                .iter()
                .map(|topic| topic_name(topic))
                .collect::<Result<Vec<_>>>()?
        } else {
            crate::mq::checkpoint::topics(names, &self.spec.topic, |db, table| {
                self.route(db, table)
            })?
        };
        self.broadcast(&topics, Some(&message)).await
    }
}

#[cfg(test)]
mod native_http_tests {
    use super::{native_wire_tests::Peer, *};
    use ::pulsar::{message::proto::command_get_topics_of_namespace::Mode, TopicLookup};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    struct HttpPeer {
        url: String,
        requests: Arc<Mutex<Vec<(String, String)>>>,
        accepted: Arc<AtomicUsize>,
        task: tokio::task::JoinHandle<()>,
    }

    impl HttpPeer {
        async fn start(
            broker: &str,
            partitions: u32,
            tls: Option<tokio_rustls::TlsAcceptor>,
            status: u16,
            delay: Duration,
        ) -> Self {
            Self::start_timing(broker, partitions, tls, status, delay, Duration::ZERO).await
        }

        async fn start_timing(
            broker: &str,
            partitions: u32,
            tls: Option<tokio_rustls::TlsAcceptor>,
            status: u16,
            delay: Duration,
            handshake_delay: Duration,
        ) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!(
                "{}://{}",
                if tls.is_some() { "https" } else { "http" },
                listener.local_addr().unwrap()
            );
            let requests = Arc::new(Mutex::new(Vec::new()));
            let captured = requests.clone();
            let accepted = Arc::new(AtomicUsize::new(0));
            let connections_accepted = accepted.clone();
            let broker = broker.to_owned();
            let task = tokio::spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    let (stream, _) = listener.accept().await.unwrap();
                    connections_accepted.fetch_add(1, Ordering::SeqCst);
                    let (tls, captured, broker) = (tls.clone(), captured.clone(), broker.clone());
                    connections.spawn(async move {
                        match tls {
                            Some(tls) => {
                                tokio::time::sleep(handshake_delay).await;
                                if let Ok(stream) = tls.accept(stream).await {
                                    http_connection(
                                        stream, captured, broker, partitions, status, delay,
                                    )
                                    .await;
                                }
                            }
                            None => {
                                http_connection(stream, captured, broker, partitions, status, delay)
                                    .await
                            }
                        }
                    });
                }
            });
            Self {
                url,
                requests,
                accepted,
                task,
            }
        }
    }

    impl Drop for HttpPeer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    async fn http_connection<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        mut stream: S,
        requests: Arc<Mutex<Vec<(String, String)>>>,
        broker: String,
        partitions: u32,
        status: u16,
        delay: Duration,
    ) {
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            let byte = match stream.read_u8().await {
                Ok(byte) => byte,
                Err(_) => return,
            };
            header.push(byte);
            assert!(header.len() < 32 * 1024);
        }
        let header = String::from_utf8(header).unwrap();
        let path = header
            .lines()
            .next()
            .unwrap()
            .split_whitespace()
            .nth(1)
            .unwrap()
            .to_owned();
        let auth = header
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("authorization")
                    .then(|| value.trim().to_owned())
            })
            .unwrap_or_default();
        requests.lock().await.push((path.clone(), auth));
        tokio::time::sleep(delay).await;
        let body = if path.ends_with("/topics") || path.ends_with("/destinations") {
            json!(["persistent://public/default/native-options"]).to_string()
        } else if path.contains("/partitions?") {
            json!({"partitions":partitions}).to_string()
        } else {
            json!({"brokerUrl":broker,"brokerUrlTls":broker}).to_string()
        };
        let reply = format!("HTTP/1.1 {status} fixture\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        let _ = stream.write_all(reply.as_bytes()).await;
    }

    fn native_spec(http: &HttpPeer, topic: &str, config: Value) -> Spec {
        let uri = format!("{}/{}", http.url.replacen("http", "pulsar+http", 1), topic);
        let replica = json!({"sink":{"pulsar_config":config}});
        let mut spec = Spec::parse_native(&uri, &replica).unwrap();
        spec.apply_replica(&replica).unwrap();
        spec
    }

    async fn send(spec: &Spec) -> Result<()> {
        let client = spec.client().await?;
        let mut producer = client
            .producer()
            .with_topic(&spec.topic)
            .with_options(spec.native_options.as_ref().unwrap().producer_options())
            .build()
            .await?;
        spec.publish(
            &mut producer,
            ::pulsar::producer::Message {
                payload: b"http-discovered-producer".to_vec(),
                ..Default::default()
            },
        )
        .await?;
        producer.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn native_http_discovery_drives_partitioned_producers_and_namespace_queries() {
        let broker = Peer::start(Duration::ZERO, false).await;
        let http = HttpPeer::start(&broker.uri, 2, None, 200, Duration::ZERO).await;
        let spec = native_spec(&http, "native-options", json!({"batching_max_messages":1}));
        send(&spec).await.unwrap();
        let client = spec.client().await.unwrap();
        assert_eq!(
            client
                .get_topics_of_namespace("public/default".into(), Mode::All)
                .await
                .unwrap(),
            ["persistent://public/default/native-options"]
        );
        let requests = http.requests.lock().await;
        for expected in [
        "/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true",
        "/lookup/v2/topic/persistent/public/default/native-options-partition-0",
        "/lookup/v2/topic/persistent/public/default/native-options-partition-1",
        "/admin/v2/namespaces/public/default/topics",
    ] {
        assert!(
            requests.iter().any(|(path, _)| path == expected),
            "{expected}: {requests:?}"
        );
    }
    }

    #[tokio::test]
    async fn native_http_legacy_topic_discovery_and_basic_auth_reach_the_broker() {
        let broker = Peer::start(Duration::ZERO, false).await;
        let http = HttpPeer::start(&broker.uri, 0, None, 200, Duration::ZERO).await;
        let spec = native_spec(
            &http,
            "persistent://tenant/cluster/namespace/events",
            json!({
                "basic_user_name":"fixture-user", "basic_password":"fixture-password", "batching_max_messages":1
            }),
        );
        send(&spec).await.unwrap();
        let requests = http.requests.lock().await;
        assert!(requests
            .iter()
            .any(|(path, _)| path
                == "/lookup/v2/destination/persistent/tenant/cluster/namespace/events"));
        assert!(requests.iter().any(|(path, _)| path == "/admin/persistent/tenant/cluster/namespace/events/partitions?checkAllowAutoCreation=true"));
        use base64::Engine as _;
        let expected = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode(b"fixture-user:fixture-password")
        );
        assert!(requests.iter().all(|(_, auth)| auth == &expected));
        assert!(broker
            .authentication
            .lock()
            .await
            .iter()
            .all(|(method, data)| method == "basic" && data == b"fixture-user:fixture-password"));
    }

    #[tokio::test]
    async fn native_http_shares_credential_state_and_preserves_authentication_errors() {
        use ::pulsar::{
            authentication::Authentication as AuthProvider, error::AuthenticationError,
        };
        struct Auth(Arc<std::sync::atomic::AtomicUsize>);
        #[async_trait::async_trait]
        impl AuthProvider for Auth {
            fn auth_method_name(&self) -> String {
                "token".into()
            }
            async fn initialize(&mut self) -> std::result::Result<(), AuthenticationError> {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
            async fn auth_data(&mut self) -> std::result::Result<Vec<u8>, AuthenticationError> {
                Ok(format!(
                    "fixture-{}",
                    self.0.load(std::sync::atomic::Ordering::SeqCst)
                )
                .into_bytes())
            }
        }
        let broker = Peer::start(Duration::ZERO, false).await;
        let http = HttpPeer::start(&broker.uri, 0, None, 200, Duration::ZERO).await;
        let spec = native_spec(&http, "native-options", json!({}));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut auth = http_lookup::SharedAuth::new(Box::new(Auth(calls.clone())));
        auth.initialize().await.unwrap();
        let lookup = http_lookup::Lookup::new(&spec, Some(auth.clone())).unwrap();
        lookup.lookup_topic(&spec.topic).await.unwrap();
        calls.store(2, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(auth.auth_data().await.unwrap(), b"fixture-2");
        lookup
            .lookup_partitioned_topic_number(&spec.topic)
            .await
            .unwrap();
        let requests = http.requests.lock().await;
        assert_eq!(requests[0].1, "Bearer fixture-1");
        assert_eq!(requests[1].1, "Bearer fixture-2");
    }

    fn tls_server(mtls: bool) -> tokio_rustls::TlsAcceptor {
        let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/integration_tests/_certificates");
        let mut roots = rustls::RootCertStore::empty();
        for cert in crate::tls::certificates(&std::fs::read(base.join("ca.pem")).unwrap()) {
            roots.add(cert).unwrap();
        }
        let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap();
        let builder = if mtls {
            builder.with_client_cert_verifier(
                rustls::server::WebPkiClientVerifier::builder_with_provider(
                    Arc::new(roots),
                    Arc::new(rustls::crypto::ring::default_provider()),
                )
                .build()
                .unwrap(),
            )
        } else {
            builder.with_no_client_auth()
        };
        let cert = crate::tls::certificates(&std::fs::read(base.join("server.pem")).unwrap());
        let key = rustls_pemfile::private_key(&mut std::io::Cursor::new(
            std::fs::read(base.join("server-key.pem")).unwrap(),
        ))
        .unwrap()
        .unwrap();
        tokio_rustls::TlsAcceptor::from(Arc::new(builder.with_single_cert(cert, key).unwrap()))
    }

    #[tokio::test]
    async fn native_https_lookup_and_binary_broker_share_mutual_tls_identity() {
        let broker = Peer::start_tls(Duration::ZERO, false, Some(tls_server(true))).await;
        let http =
            HttpPeer::start(&broker.uri, 0, Some(tls_server(true)), 200, Duration::ZERO).await;
        let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/integration_tests/_certificates");
        let spec = native_spec(
            &http,
            "native-options",
            json!({
                "tls_trust_certs_file_path":base.join("ca.pem"),
                "auth_tls_certificate_path":base.join("client.pem"),
                "auth_tls_private_key_path":base.join("client-key.pem"),
                "batching_max_messages":1
            }),
        );
        send(&spec).await.unwrap();
        assert!(http.requests.lock().await.len() >= 2);
        assert!(broker
            .authentication
            .lock()
            .await
            .iter()
            .any(|(method, _)| method == "tls"));
        let mut missing_identity = spec.clone();
        missing_identity.tls = security::Spec::from_config(
            &json!({"tls_trust_certs_file_path":base.join("ca.pem")}),
            false,
        )
        .unwrap();
        missing_identity
            .native_options
            .as_mut()
            .unwrap()
            .operation_timeout_ns = 150_000_000;
        let lookup = http_lookup::Lookup::new(&missing_identity, None).unwrap();
        assert!(lookup.lookup_topic(&spec.topic).await.is_err());
    }

    #[tokio::test]
    async fn native_http_errors_and_per_request_retry_deadlines_match_reference() {
        use ::pulsar::error::ServiceDiscoveryError;
        use ::pulsar::message::proto::ServerError;
        for (status, code) in [
            (401, ServerError::AuthenticationError),
            (403, ServerError::AuthorizationError),
            (404, ServerError::TopicNotFound),
            (503, ServerError::ServiceNotReady),
        ] {
            let http =
                HttpPeer::start("pulsar://127.0.0.1:1", 0, None, status, Duration::ZERO).await;
            let spec = native_spec(
                &http,
                "native-options",
                json!({"authentication_token":"fixture-secret"}),
            );
            let lookup = http_lookup::Lookup::new(&spec, None).unwrap();
            let error = lookup.lookup_topic(&spec.topic).await.unwrap_err();
            assert!(
                matches!(error, ServiceDiscoveryError::Query(Some(actual), _) if actual == code)
            );
            assert!(!error.to_string().contains("fixture-secret"));
        }
        let http = HttpPeer::start(
            "pulsar://127.0.0.1:1",
            0,
            None,
            200,
            Duration::from_millis(500),
        )
        .await;
        let mut spec = native_spec(&http, "native-options", json!({}));
        spec.native_options.as_mut().unwrap().operation_timeout_ns = 80_000_000;
        let lookup = http_lookup::Lookup::new(&spec, None).unwrap();
        let start = std::time::Instant::now();
        assert!(lookup.lookup_topic(&spec.topic).await.is_err());
        assert!(start.elapsed() >= Duration::from_millis(350));
        assert!(start.elapsed() < Duration::from_millis(800));
        assert_eq!(http.requests.lock().await.len(), 2);
    }

    #[tokio::test]
    #[ignore = "requires the reference Pulsar producer binary"]
    async fn reference_sdk_uses_the_same_http_discovery_paths() {
        let program =
            std::env::var_os("TICDC_PINNED_GO_PULSAR_PRODUCER").expect("reference binary");
        for topic in [
            "persistent://public/default/native-options",
            "persistent://tenant/cluster/namespace/events",
        ] {
            let broker = Peer::start(Duration::ZERO, false).await;
            let http = HttpPeer::start(&broker.uri, 0, None, 200, Duration::ZERO).await;
            let output = tokio::time::timeout(
                Duration::from_secs(8),
                tokio::process::Command::new(&program)
                    .args(["-url", &http.url, "-topic", topic, "-batch=false"])
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let result: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(result["success"], true, "{result}");
            let reference = http.requests.lock().await.clone();
            http.requests.lock().await.clear();
            let spec = native_spec(&http, topic, json!({"batching_max_messages":1}));
            send(&spec).await.unwrap();
            let rust = http.requests.lock().await.clone();
            for (path, _) in &reference {
                assert!(
                    rust.iter().any(|(actual, _)| actual == path),
                    "Reference {reference:?}; Rust {rust:?}"
                );
            }
            println!(
                "ORIGINAL_GO_HTTP {}",
                json!({"topic":topic,"result":result,"go_requests":reference,"rust_requests":rust})
            );
        }
        // Each side uses the identical HTTP peer; the request deadline and retry window
        // are independent, while negative operation timeouts leave this request uncapped.
        for (name, operation, operation_ns, success) in [
            ("http_per_request_and_retry", "50ms", 50_000_000, false),
            ("http_negative_request_timeout", "-50ms", -50_000_000, true),
        ] {
            let http = HttpPeer::start(
                "pulsar://127.0.0.1:1",
                2,
                None,
                200,
                Duration::from_millis(200),
            )
            .await;
            let topic = "persistent://public/default/native-options";
            let output = tokio::time::timeout(
                Duration::from_secs(8),
                tokio::process::Command::new(&program)
                    .args([
                        "-url",
                        &http.url,
                        "-topic",
                        topic,
                        "-partitions-only",
                        "-connection-timeout",
                        "-1s",
                        "-operation-timeout",
                        operation,
                    ])
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                output.status.success(),
                "{name}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let reference: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(reference["success"], success, "{name}: {reference}");
            let reference_requests = http.requests.lock().await.clone();
            http.requests.lock().await.clear();
            let mut spec = native_spec(&http, topic, json!({"connection_timeout":-1}));
            spec.native_options.as_mut().unwrap().operation_timeout_ns = operation_ns;
            let started = std::time::Instant::now();
            let rust = tokio::time::timeout(Duration::from_secs(2), async {
                let client = spec.client().await?;
                spec.operation(client.lookup_partitioned_topic_number(&spec.topic))
                    .await
            })
            .await
            .unwrap();
            let elapsed = started.elapsed();
            assert_eq!(rust.is_ok(), success, "{name}: {rust:?}");
            let rust_requests = http.requests.lock().await.clone();
            assert_eq!(reference_requests.len(), if success { 1 } else { 2 });
            assert_eq!(rust_requests.len(), reference_requests.len());
            assert!(reference_requests.iter().chain(&rust_requests).all(|(path, _)| path == "/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true"));
            let minimum_ms = if success { 200 } else { 290 };
            assert!(
                reference["elapsed_ns"].as_u64().unwrap() >= minimum_ms * 1_000_000,
                "{name}: {reference}"
            );
            assert!(elapsed >= Duration::from_millis(minimum_ms));
            if success {
                assert_eq!(reference["partitions"].as_array().unwrap().len(), 2);
                assert_eq!(rust.unwrap(), 2);
            }
            println!(
                "ORIGINAL_GO_TIMEOUT {}",
                json!({
                    "case":name,"go":reference,"rust_success":success,"rust_elapsed_ns":elapsed.as_nanos(),
                    "go_requests":reference_requests,"rust_requests":rust_requests,"operation_timeout_ns":operation_ns
                })
            );
        }

        // HTTP uses its own TLS deadline even when the binary dial budget is shorter.
        // Neither peer reaches certificate verification before this delayed handshake.
        let http = HttpPeer::start_timing(
            "pulsar://127.0.0.1:1",
            2,
            Some(tls_server(false)),
            200,
            Duration::ZERO,
            Duration::from_secs(12),
        )
        .await;
        let topic = "persistent://public/default/native-options";
        let output = tokio::time::timeout(
            Duration::from_secs(15),
            tokio::process::Command::new(&program)
                .args([
                    "-url",
                    &http.url,
                    "-topic",
                    topic,
                    "-partitions-only",
                    "-connection-timeout",
                    "1s",
                    "-operation-timeout",
                    "-50ms",
                ])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let reference: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(reference["success"], false, "{reference}");
        assert!(
            reference["error"]
                .as_str()
                .unwrap()
                .contains("TLS handshake timeout"),
            "{reference}"
        );
        assert!(
            reference["elapsed_ns"].as_u64().unwrap() >= 9_000_000_000,
            "{reference}"
        );
        assert_eq!(http.accepted.load(Ordering::SeqCst), 1);
        assert!(http.requests.lock().await.is_empty());
        let mut spec = native_spec(&http, topic, json!({"connection_timeout":1}));
        spec.native_options.as_mut().unwrap().operation_timeout_ns = -50_000_000;
        let started = std::time::Instant::now();
        let rust = tokio::time::timeout(Duration::from_secs(15), async {
            let client = spec.client().await?;
            spec.operation(client.lookup_partitioned_topic_number(&spec.topic))
                .await
        })
        .await
        .unwrap();
        let elapsed = started.elapsed();
        let error = rust.unwrap_err();
        assert!(error.to_string().contains("timed out"), "{error:?}");
        assert!(
            elapsed >= Duration::from_secs(9) && elapsed < Duration::from_secs(12),
            "{elapsed:?}"
        );
        assert_eq!(http.accepted.load(Ordering::SeqCst), 2);
        assert!(http.requests.lock().await.is_empty());
        println!(
            "ORIGINAL_GO_HTTP_TLS_TIMEOUT {}",
            json!({
                "case":"https_handshake_deadline", "go":reference, "rust_success":false,
                "rust_elapsed_ns":elapsed.as_nanos(), "handshake_delay_ms":12000,
                "go_connections":1, "rust_connections":1, "http_requests":0,
                "binary_connection_timeout_ns":1_000_000_000, "operation_timeout_ns":-50_000_000,
                "native_HTTP_connection_budget_seconds":30, "native_HTTP_TLS_budget_seconds":10,
            })
        );
    }

    #[tokio::test]
    async fn native_http_negative_operation_and_connection_timeouts_preserve_semantics() {
        let http = HttpPeer::start(
            "pulsar://127.0.0.1:1",
            2,
            None,
            200,
            Duration::from_millis(200),
        )
        .await;
        let mut spec = native_spec(
            &http,
            "native-options",
            json!({"connection_timeout":-1,"operation_timeout":-1}),
        );
        // Use a shorter native duration to keep this protocol fixture inexpensive.
        spec.native_options.as_mut().unwrap().operation_timeout_ns = -50_000_000;
        let client = spec.client().await.unwrap();
        let start = std::time::Instant::now();
        let partitions = tokio::time::timeout(
            Duration::from_secs(2),
            spec.operation(client.lookup_partitioned_topic_number(&spec.topic)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(partitions, 2);
        assert!(start.elapsed() >= Duration::from_millis(200));
        assert_eq!(http.requests.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn native_negative_tls_dial_timeout_fails_before_the_protocol_handshake() {
        let peer = Peer::start_tls(Duration::ZERO, false, Some(tls_server(false))).await;
        let base = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/integration_tests/_certificates");
        let replica = json!({"sink":{"pulsar_config":{"connection_timeout":-1,
        "tls_trust_certs_file_path":base.join("ca.pem")}}});
        let mut spec =
            Spec::parse_native(&format!("{}/native-options", peer.uri), &replica).unwrap();
        spec.apply_replica(&replica).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(1), spec.client())
            .await
            .unwrap();
        assert!(result.is_err());
        assert!(peer.authentication.lock().await.is_empty());
    }

    struct DelayedDns(Duration);
    impl reqwest::dns::Resolve for DelayedDns {
        fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
            assert_eq!(name.as_str(), "localhost");
            let delay = self.0;
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                Ok(Box::new(std::iter::once(std::net::SocketAddr::from((
                    [127, 0, 0, 1],
                    0,
                )))) as reqwest::dns::Addrs)
            })
        }
    }

    fn component_phase_client(dns: Duration, separate: bool) -> reqwest::Client {
        let builder = reqwest::Client::builder()
            .use_rustls_tls()
            .http1_only()
            .no_proxy()
            .danger_accept_invalid_certs(true)
            .dns_resolver(Arc::new(DelayedDns(dns)));
        let builder = if separate {
            builder.rustls_phase_timeouts(Duration::from_millis(200), Duration::from_millis(200))
        } else {
            builder.connect_timeout(Duration::from_millis(200))
        };
        builder.build().unwrap()
    }

    #[tokio::test]
    async fn native_rustls_phase_budgets_allow_dns_plus_tls_beyond_a_combined_limit() {
        for separate in [false, true] {
            let http = HttpPeer::start_timing(
                "pulsar://127.0.0.1:1",
                2,
                Some(tls_server(false)),
                200,
                Duration::ZERO,
                Duration::from_millis(120),
            )
            .await;
            let url = format!("{}/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true",
            http.url.replace("127.0.0.1","localhost"));
            let client = component_phase_client(Duration::from_millis(120), separate);
            let started = std::time::Instant::now();
            let response = client.get(url).send().await;
            assert_eq!(http.accepted.load(Ordering::SeqCst), 1);
            if separate {
                assert_eq!(
                    response.unwrap().json::<Value>().await.unwrap()["partitions"],
                    2
                );
                assert!(started.elapsed() >= Duration::from_millis(240));
                assert_eq!(http.requests.lock().await.len(), 1);
            } else {
                assert!(response.unwrap_err().is_timeout());
                assert!(http.requests.lock().await.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn native_rustls_phase_budgets_bound_dns_and_tls_independently() {
        for (dns, tls, accepted) in [(400, 0, 0), (0, 400, 1)] {
            let http = HttpPeer::start_timing(
                "pulsar://127.0.0.1:1",
                2,
                Some(tls_server(false)),
                200,
                Duration::ZERO,
                Duration::from_millis(tls),
            )
            .await;
            let url = format!("{}/admin/v2/persistent/public/default/native-options/partitions?checkAllowAutoCreation=true",
            http.url.replace("127.0.0.1","localhost"));
            let client = component_phase_client(Duration::from_millis(dns), true);
            let started = std::time::Instant::now();
            let error = client.get(url).send().await.unwrap_err();
            assert!(error.is_timeout(), "{error:?}");
            assert!(
                started.elapsed() >= Duration::from_millis(190)
                    && started.elapsed() < Duration::from_millis(600)
            );
            assert_eq!(http.accepted.load(Ordering::SeqCst), accepted);
            assert!(http.requests.lock().await.is_empty());
        }
    }
}

#[cfg(test)]
mod native_wire_tests {
    //! An owned loopback Pulsar peer exercises actual SDK frames and receipt timers.
    use super::*;
    use ::pulsar::message::proto::{self, base_command::Type, BaseCommand};
    use prost::Message as ProstMessage;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::watch,
    };

    trait Stream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
    impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> Stream for T {}
    type Writer = Box<dyn tokio::io::AsyncWrite + Unpin + Send>;

    type AuthenticationLog = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

    pub(super) struct Peer {
        pub(super) uri: String,
        stop: watch::Sender<bool>,
        task: tokio::task::JoinHandle<()>,
        sends: Arc<AtomicUsize>,
        frames: Arc<Mutex<Vec<Vec<u8>>>>,
        pub(super) authentication: AuthenticationLog,
    }

    async fn reply(writer: &Arc<Mutex<Writer>>, command: BaseCommand) {
        let bytes = command.encode_to_vec();
        let mut frame = Vec::with_capacity(bytes.len() + 8);
        frame.extend_from_slice(&((bytes.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        frame.extend_from_slice(&bytes);
        let _ = writer.lock().await.write_all(&frame).await;
    }

    impl Peer {
        pub(super) async fn start(delay: Duration, drop_first_send: bool) -> Self {
            Self::start_tls(delay, drop_first_send, None).await
        }

        pub(super) async fn start_tls(
            delay: Duration,
            drop_first_send: bool,
            tls: Option<tokio_rustls::TlsAcceptor>,
        ) -> Self {
            Self::start_timing(delay, drop_first_send, tls, Duration::ZERO).await
        }

        pub(super) async fn start_timing(
            delay: Duration,
            drop_first_send: bool,
            tls: Option<tokio_rustls::TlsAcceptor>,
            handshake_delay: Duration,
        ) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let uri = format!(
                "{}://{}",
                if tls.is_some() {
                    "pulsar+ssl"
                } else {
                    "pulsar"
                },
                listener.local_addr().unwrap()
            );
            let (stop, mut stopped) = watch::channel(false);
            let sends = Arc::new(AtomicUsize::new(0));
            let frames = Arc::new(Mutex::new(Vec::new()));
            let authentication = Arc::new(Mutex::new(Vec::new()));
            let captured_auth = authentication.clone();
            let (url, count, captured) = (uri.clone(), sends.clone(), frames.clone());
            let task = tokio::spawn(async move {
                loop {
                    let stream = tokio::select! {
                        _ = stopped.changed() => break,
                        stream = listener.accept() => stream.unwrap().0,
                    };
                    let stream: Box<dyn Stream> = match &tls {
                        Some(tls) => match tls.accept(stream).await {
                            Ok(stream) => Box::new(stream),
                            Err(_) => continue,
                        },
                        None => Box::new(stream),
                    };
                    let (mut reader, writer) = tokio::io::split(stream);
                    let writer: Arc<Mutex<Writer>> = Arc::new(Mutex::new(Box::new(writer)));
                    let captured_auth = captured_auth.clone();
                    let (url, count, captured) = (url.clone(), count.clone(), captured.clone());
                    let mut connection_stop = stopped.clone();
                    tokio::spawn(async move {
                        loop {
                            let length = tokio::select! {
                                _ = connection_stop.changed() => break,
                                length = reader.read_u32() => match length { Ok(value) => value as usize, Err(_) => break },
                            };
                            assert!((4..=16 * 1024 * 1024).contains(&length));
                            let mut frame = vec![0; length];
                            reader.read_exact(&mut frame).await.unwrap();
                            let size = u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize;
                            assert!(size <= frame.len() - 4);
                            let command = BaseCommand::decode(&frame[4..4 + size]).unwrap();
                            let response = match Type::try_from(command.r#type).unwrap() {
                            Type::Connect => {
                                let connect = command.connect.unwrap();
                                captured_auth.lock().await.push((connect.auth_method_name.unwrap_or_default(), connect.auth_data.unwrap_or_default()));
                                tokio::time::sleep(handshake_delay).await;
                                BaseCommand { r#type: Type::Connected as i32,
                                    connected: Some(proto::CommandConnected { server_version: "owned-fixture".into(),
                                        protocol_version: Some(21), max_message_size: Some(5 * 1024 * 1024) }), ..Default::default() }
                            },
                            Type::PartitionedMetadata => BaseCommand { r#type: Type::PartitionedMetadataResponse as i32,
                                partition_metadata_response: Some(proto::CommandPartitionedTopicMetadataResponse {
                                    request_id: command.partition_metadata.unwrap().request_id, partitions: Some(0),
                                    response: Some(proto::command_partitioned_topic_metadata_response::LookupType::Success as i32), ..Default::default() }), ..Default::default() },
                            Type::Lookup => BaseCommand { r#type: Type::LookupResponse as i32,
                                lookup_topic_response: Some(proto::CommandLookupTopicResponse {
                                    request_id: command.lookup_topic.unwrap().request_id, broker_service_url: Some(url.clone()),
                                    response: Some(proto::command_lookup_topic_response::LookupType::Connect as i32), authoritative: Some(true), ..Default::default() }), ..Default::default() },
                            Type::Producer => {
                                let producer = command.producer.unwrap();
                                BaseCommand { r#type: Type::ProducerSuccess as i32,
                                    producer_success: Some(proto::CommandProducerSuccess { request_id: producer.request_id,
                                        producer_name: producer.producer_name.unwrap_or_else(|| "owned-producer".into()), producer_ready: Some(true), ..Default::default() }), ..Default::default() }
                            }
                            Type::Send => {
                                let send = command.send.unwrap();
                                captured.lock().await.push(frame[4 + size..].to_vec());
                                let index = count.fetch_add(1, Ordering::SeqCst);
                                if drop_first_send && index == 0 { break; }
                                let writer = writer.clone();
                                let mut receipt_stop = connection_stop.clone();
                                tokio::spawn(async move {
                                    tokio::select! { _ = receipt_stop.changed() => return, _ = tokio::time::sleep(delay) => {} }
                                    reply(&writer, BaseCommand { r#type: Type::SendReceipt as i32,
                                        send_receipt: Some(proto::CommandSendReceipt { producer_id: send.producer_id,
                                            sequence_id: send.sequence_id, message_id: Some(proto::MessageIdData {
                                                ledger_id: 1, entry_id: index as u64, ..Default::default() }), ..Default::default() }), ..Default::default() }).await;
                                });
                                continue;
                            }
                            Type::CloseProducer => BaseCommand { r#type: Type::Success as i32,
                                success: Some(proto::CommandSuccess { request_id: command.close_producer.unwrap().request_id, ..Default::default() }), ..Default::default() },
                            Type::Ping => BaseCommand { r#type: Type::Pong as i32, pong: Some(proto::CommandPong {}), ..Default::default() },
                            other => panic!("unexpected owned peer request {other:?}"),
                        };
                            reply(&writer, response).await;
                        }
                    });
                }
            });
            Self {
                uri,
                stop,
                task,
                sends,
                frames,
                authentication,
            }
        }

        async fn producer(
            &self,
            operation: Duration,
            options: ProducerOptions,
        ) -> Producer<TokioExecutor> {
            let client: Client<_> = Client::builder(&self.uri, TokioExecutor)
                .with_connection_retry_options(ConnectionRetryOptions {
                    max_retries: 1,
                    connection_timeout: Duration::ZERO,
                    ..Default::default()
                })
                .with_operation_retry_options(OperationRetryOptions {
                    operation_timeout: operation,
                    max_retries: Some(0),
                    retry_delay: Duration::from_millis(10),
                })
                .build()
                .await
                .unwrap();
            client
                .producer()
                .with_topic("persistent://public/default/native-options")
                .with_options(options)
                .build()
                .await
                .unwrap()
        }
    }

    impl Drop for Peer {
        fn drop(&mut self) {
            let _ = self.stop.send(true);
            self.task.abort();
        }
    }

    #[tokio::test]
    async fn native_pulsar_receipt_queue_enqueues_a_full_batch_before_confirmation() {
        let peer = Peer::start(Duration::from_millis(100), false).await;
        let mut spec = Spec::parse(&format!("{}/native-options", peer.uri), vec![]).unwrap();
        let options = native_options::Options {
            batching_max_messages: 16,
            batching_max_publish_delay_ns: 1_000_000_000,
            ..Default::default()
        };
        let mut producer = peer
            .producer(options.operation_timeout(), options.producer_options())
            .await;
        spec.native_options = Some(options);
        let acknowledged = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut queue = receipts::Queue::default();
        for index in 0..16 {
            queue.reserve(1).await.unwrap();
            let confirmed = acknowledged.clone();
            let message = crate::message::Message {
                value: vec![index],
                ..Default::default()
            }
            .with_callback(move || confirmed.lock().unwrap().push(index));
            let receipt = spec
                .enqueue(
                    &mut producer,
                    ::pulsar::producer::Message {
                        payload: message.value.clone(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            queue.push(message, "native-options", spec.confirm(receipt));
        }
        assert!(acknowledged.lock().unwrap().is_empty());
        tokio::time::timeout(Duration::from_secs(3), queue.finish())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*acknowledged.lock().unwrap(), (0..16).collect::<Vec<_>>());
        assert_eq!(peer.sends.load(Ordering::SeqCst), 1);
        producer.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_publish_accepts_receipt_after_operation_timeout() {
        let peer = Peer::start(Duration::from_millis(1500), false).await;
        let mut spec = Spec::parse(&format!("{}/native-options", peer.uri), vec![]).unwrap();
        let options = native_options::Options::from_config(
            &serde_json::json!({"operation-timeout":1,"send-timeout":3}),
        )
        .unwrap();
        let mut producer = peer
            .producer(options.operation_timeout(), options.producer_options())
            .await;
        spec.native_options = Some(options);
        tokio::time::timeout(
            Duration::from_secs(4),
            spec.publish(
                &mut producer,
                ::pulsar::producer::Message {
                    payload: b"after-operation-deadline".to_vec(),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(peer.sends.load(Ordering::SeqCst), 1);
        producer.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_send_expiry_is_shorter_than_operation_timeout() {
        let peer = Peer::start(Duration::from_millis(500), false).await;
        let mut producer = peer
            .producer(
                Duration::from_secs(2),
                ProducerOptions {
                    send_timeout: Some(Duration::from_millis(100)),
                    ..Default::default()
                },
            )
            .await;
        let start = std::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_millis(800), async {
            producer.send_non_blocking("expire").await?.await
        })
        .await
        .unwrap();
        assert!(result.is_err());
        assert!(start.elapsed() < Duration::from_millis(450));
        producer.close().await.unwrap();
    }

    #[tokio::test]
    async fn disabled_send_expiry_does_not_inherit_operation_timeout() {
        let peer = Peer::start(Duration::from_millis(250), false).await;
        let mut producer = peer
            .producer(
                Duration::from_millis(80),
                ProducerOptions {
                    send_timeout: Some(Duration::ZERO),
                    ..Default::default()
                },
            )
            .await;
        tokio::time::timeout(Duration::from_secs(2), async {
            producer.send_non_blocking("unbounded").await?.await
        })
        .await
        .unwrap()
        .unwrap();
        producer.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_batch_delay_precedes_the_message_acknowledgement_deadline() {
        let peer = Peer::start(Duration::from_millis(40), false).await;
        let mut producer = peer
            .producer(
                Duration::from_millis(20),
                ProducerOptions {
                    batching_enabled: Some(true),
                    batch_size: Some(2),
                    batch_timeout: Some(Duration::from_millis(180)),
                    send_timeout: Some(Duration::from_millis(100)),
                    ..Default::default()
                },
            )
            .await;
        let start = std::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(2), async {
            producer.send_non_blocking("batch").await?.await
        })
        .await
        .unwrap()
        .unwrap();
        assert!(start.elapsed() >= Duration::from_millis(180));
        let frames = peer.frames.lock().await;
        assert_eq!(&frames[0][..2], &[0x0e, 0x01]);
        let size = u32::from_be_bytes(frames[0][6..10].try_into().unwrap()) as usize;
        let metadata = proto::MessageMetadata::decode(&frames[0][10..10 + size]).unwrap();
        assert_eq!(metadata.num_messages_in_batch, Some(1));
        drop(frames);
        producer.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_producer_recreation_restarts_the_configured_send_deadline() {
        let peer = Peer::start(Duration::from_millis(450), true).await;
        let mut producer = peer
            .producer(
                Duration::from_millis(40),
                ProducerOptions {
                    send_timeout: Some(Duration::from_millis(500)),
                    ..Default::default()
                },
            )
            .await;
        let start = std::time::Instant::now();
        let result = tokio::time::timeout(Duration::from_secs(2), async {
            producer.send_non_blocking("resend").await?.await
        })
        .await
        .unwrap();
        result.unwrap();
        assert!(start.elapsed() > Duration::from_millis(500));
        assert!(peer.sends.load(Ordering::SeqCst) >= 2);
        producer.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_compression_encoders_emit_interoperable_wire_payloads() {
        let payload = b"native payload with repetitive repetitive repetitive text";
        for (name, code) in [("lz4", 1), ("zlib", 2), ("zstd", 3)] {
            let peer = Peer::start(Duration::ZERO, false).await;
            let options = native_options::Options::from_config(
                &serde_json::json!({"compression-type":name,"batching-max-messages":1}),
            )
            .unwrap();
            let mut sdk = options.producer_options();
            sdk.batching_enabled = Some(false);
            let mut producer = peer.producer(Duration::from_secs(1), sdk).await;
            producer
                .send_non_blocking(payload.as_slice())
                .await
                .unwrap()
                .await
                .unwrap();
            let frames = peer.frames.lock().await;
            let bytes = &frames[0];
            assert_eq!(&bytes[..2], &[0x0e, 0x01]);
            let size = u32::from_be_bytes(bytes[6..10].try_into().unwrap()) as usize;
            let metadata = proto::MessageMetadata::decode(&bytes[10..10 + size]).unwrap();
            assert_eq!(metadata.compression, Some(code));
            assert_eq!(metadata.uncompressed_size, Some(payload.len() as u32));
            let compressed = &bytes[10 + size..];
            let decoded = match name {
                "lz4" => lz4_flex::block::decompress(compressed, payload.len()).unwrap(),
                "zlib" => {
                    use std::io::Read;
                    let mut out = Vec::new();
                    flate2::read::ZlibDecoder::new(compressed)
                        .read_to_end(&mut out)
                        .unwrap();
                    out
                }
                "zstd" => zstd::stream::decode_all(compressed).unwrap(),
                _ => unreachable!(),
            };
            assert_eq!(decoded, payload);
            drop(frames);
            producer.close().await.unwrap();
        }
    }

    // Explicit differential probe: the normal suite does not require an external producer.
    #[tokio::test]
    #[ignore = "requires the reference Pulsar producer binary"]
    async fn reference_sdk_matches_message_deadline_boundaries() {
        let program = std::env::var_os("TICDC_PINNED_GO_PULSAR_PRODUCER")
            .expect("set TICDC_PINNED_GO_PULSAR_PRODUCER to the retained reference binary");
        for (name, operation, send, batch, delay, drop_first, success, minimum) in [
            (
                "receipt_after_operation",
                "1s",
                "3s",
                false,
                1500,
                false,
                true,
                1400,
            ),
            ("send_expiry", "2s", "100ms", false, 500, false, false, 80),
            (
                "expiry_disabled",
                "80ms",
                "-1s",
                false,
                250,
                false,
                true,
                200,
            ),
            (
                "batch_precedes_expiry",
                "20ms",
                "100ms",
                true,
                40,
                false,
                true,
                180,
            ),
            (
                "resend_restarts_expiry",
                "1s",
                "500ms",
                false,
                450,
                true,
                true,
                500,
            ),
        ] {
            let peer = Peer::start(Duration::from_millis(delay), drop_first).await;
            let output = tokio::time::timeout(
                Duration::from_secs(8),
                tokio::process::Command::new(&program)
                    .args([
                        "-url",
                        &peer.uri,
                        "-operation-timeout",
                        operation,
                        "-send-timeout",
                        send,
                        if batch { "-batch=true" } else { "-batch=false" },
                        "-batch-delay",
                        "180ms",
                    ])
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                output.status.success(),
                "{name}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            println!("ORIGINAL_GO_PRODUCER {name} {result}");
            assert_eq!(result["success"], success, "{name}: {result}");
            assert!(
                result["elapsed_ns"].as_u64().unwrap() >= minimum * 1_000_000,
                "{name}: {result}"
            );
            assert!(peer.sends.load(Ordering::SeqCst) >= if drop_first { 2 } else { 1 });
        }
        // Exercise the same delayed broker with the pinned SDK and the native client.
        for (name, connection, operation, connection_ns, operation_ns, handshake_ms) in [
            ("plain_zero", "0", "1s", 0, 1_000_000_000, 10),
            (
                "plain_negative",
                "-1s",
                "1s",
                -1_000_000_000,
                1_000_000_000,
                10,
            ),
            (
                "dial_budget_excludes_protocol",
                "50ms",
                "1s",
                50_000_000,
                1_000_000_000,
                250,
            ),
            (
                "rpc_budget_excludes_protocol",
                "1s",
                "50ms",
                1_000_000_000,
                50_000_000,
                250,
            ),
        ] {
            let peer = Peer::start_timing(
                Duration::ZERO,
                false,
                None,
                Duration::from_millis(handshake_ms),
            )
            .await;
            let topic = "persistent://public/default/native-options";
            let output = tokio::time::timeout(
                Duration::from_secs(8),
                tokio::process::Command::new(&program)
                    .args([
                        "-url",
                        &peer.uri,
                        "-topic",
                        topic,
                        "-partitions-only",
                        "-connection-timeout",
                        connection,
                        "-operation-timeout",
                        operation,
                    ])
                    .kill_on_drop(true)
                    .output(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(
                output.status.success(),
                "{name}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let reference: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(reference["success"], true, "{name}: {reference}");
            assert_eq!(reference["partitions"].as_array().unwrap().len(), 1);
            assert!(
                reference["elapsed_ns"].as_u64().unwrap() >= handshake_ms * 1_000_000,
                "{name}: {reference}"
            );
            let mut spec =
                Spec::parse_native(&format!("{}/{topic}", peer.uri), &serde_json::json!({}))
                    .unwrap();
            let options = spec.native_options.as_mut().unwrap();
            options.connection_timeout_ns = connection_ns;
            options.operation_timeout_ns = operation_ns;
            let started = std::time::Instant::now();
            let rust = tokio::time::timeout(Duration::from_secs(2), async {
                let client = spec.client().await?;
                spec.operation(client.lookup_partitioned_topic_number(&spec.topic))
                    .await
            })
            .await
            .unwrap()
            .unwrap();
            let elapsed = started.elapsed();
            assert_eq!(rust, 0);
            assert!(elapsed >= Duration::from_millis(handshake_ms));
            println!(
                "ORIGINAL_GO_TIMEOUT {}",
                serde_json::json!({
                    "case":name,"go":reference,"rust_partitions":rust,"rust_elapsed_ns":elapsed.as_nanos(),
                    "handshake_delay_ms":handshake_ms,"connection_timeout_ns":connection_ns,"operation_timeout_ns":operation_ns
                })
            );
        }
    }

    #[tokio::test]
    async fn native_plain_dial_and_protocol_handshake_budgets_are_independent() {
        for (connection_ns, operation_ns, handshake_ms) in [
            (-1_000_000_000, 1_000_000_000, 10),
            (50_000_000, 1_000_000_000, 250),
            (1_000_000_000, 50_000_000, 250),
        ] {
            let peer = Peer::start_timing(
                Duration::ZERO,
                false,
                None,
                Duration::from_millis(handshake_ms),
            )
            .await;
            let mut spec = Spec::parse_native(
                &format!("{}/native-options", peer.uri),
                &serde_json::json!({}),
            )
            .unwrap();
            let options = spec.native_options.as_mut().unwrap();
            options.connection_timeout_ns = connection_ns;
            options.operation_timeout_ns = operation_ns;
            let started = std::time::Instant::now();
            let client = tokio::time::timeout(Duration::from_secs(2), spec.client())
                .await
                .unwrap()
                .unwrap();
            assert!(started.elapsed() >= Duration::from_millis(handshake_ms));
            assert_eq!(
                client
                    .lookup_partitioned_topic_number(&spec.topic)
                    .await
                    .unwrap(),
                0
            );
        }
    }

    #[tokio::test]
    async fn legacy_connection_timeout_still_covers_the_complete_handshake() {
        let peer =
            Peer::start_timing(Duration::ZERO, false, None, Duration::from_millis(250)).await;
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            Client::builder(&peer.uri, TokioExecutor)
                .with_connection_retry_options(ConnectionRetryOptions {
                    max_retries: 0,
                    connection_timeout: Duration::from_millis(50),
                    ..Default::default()
                })
                .build(),
        )
        .await
        .unwrap();
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn native_protocol_handshake_has_its_own_explicit_timeout() {
        let peer =
            Peer::start_timing(Duration::ZERO, false, None, Duration::from_millis(250)).await;
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            Client::builder(&peer.uri, TokioExecutor)
                .with_connection_retry_options(ConnectionRetryOptions {
                    max_retries: 0,
                    connection_timeout: Duration::from_secs(1),
                    protocol_handshake_timeout: Some(Duration::from_millis(50)),
                    ..Default::default()
                })
                .build(),
        )
        .await
        .unwrap();
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod tests {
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
        assert_eq!(serde_json::from_value::<Spec>(persisted).unwrap(), *spec);
        let mut unselected = spec.clone();
        unselected.column_selectors = None;
        let legacy = serde_json::to_value(&unselected).unwrap();
        assert!(legacy.get("column_selectors").is_none());
        assert_eq!(serde_json::from_value::<Spec>(legacy).unwrap(), *unselected);
        assert_ne!(
            Pulsar::shared_topic_format(&spec).unwrap(),
            Pulsar::shared_topic_format(&unselected).unwrap()
        );
    }

    #[test]
    fn native_pulsar_column_selection_matches_canal_messages() {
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
    fn partition_hash_and_topic_templates_are_stable() {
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
        let point = "ticdc-rs/pulsar/PulsarSinkAsyncSendError";
        // TiCDC's injection ignores the return value, including false.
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
            registry: None,
            routes: Vec::new(),
            native_router,
            plans: Default::default(),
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
            sink.rows_window(vec![(&table, &[]), (&table, &[])])
                .await
                .unwrap_err(),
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
}
