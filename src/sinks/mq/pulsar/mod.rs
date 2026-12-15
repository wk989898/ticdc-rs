//! Pulsar receipts fence the SQL checkpoint. Topic ownership and its exact
//! partition topology are durable; producers share broker access within a feed.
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
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::sync::Mutex;

mod http_lookup;
#[cfg(test)]
mod native_http_tests;
pub(crate) mod native_options;
#[cfg(test)]
mod native_wire_tests;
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
            // Go URL.Query().Get uses the first occurrence.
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
include!("inline_tests.rs");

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

#[cfg(test)]
mod tests;
/// pulsar-client-go's default JavaStringHash hashes the UTF-8 bytes.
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
    if crate::failpoints::active(
        "ticdc-rs/pulsar/PulsarSinkAsyncSendError",
    )
    .await
    {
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
    registry: MySqlPool,
    routes: Vec<(Filter, String)>,
    native_router: Option<crate::mq_route::Router>,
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
            column_selectors,
            state: transport.map_or_else(|| Arc::new(Mutex::new(None)), |value| value.0),
        });
        let mut topics: Vec<String> = sqlx::query_scalar(
            "SELECT CAST(topic AS CHAR) FROM tidb_cdc.pulsar_topics WHERE feed=?",
        )
        .bind(feed)
        .fetch_all(&sink.registry)
        .await?;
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
        let mut down = self.registry.acquire().await?;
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
        tx.commit().await?;
        if let Some(member) = member {
            self.topic_group.get_or_init(|| member);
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
                let messages = if self.native_router.is_none() {
                    let messages = canal::row_batch::events(
                        table, rows, &self.spec.canal, self.spec.max_message_bytes, selector,
                    )?;
                    if messages.is_empty() {
                        continue;
                    }
                    messages
                } else {
                    Vec::new()
                };
                let topic = self.route(&table.db, &table.name)?;
                prepared.push((table, rows, selector, messages, topic));
            }
            if prepared.is_empty() {
                return Ok(());
            }
            let mut guard = self.state.lock().await;
            let result = async {
                let state = self.state(&mut guard).await?;
                let mut topics = BTreeMap::<String, Vec<String>>::new();
                let mut receipts = receipts::Queue::default();
                for (table, rows, selector, messages, topic) in prepared {
                    if !topics.contains_key(&topic) {
                        let names = self.ensure_topic(state, &topic).await?;
                        topics.insert(topic.clone(), names);
                    }
                    let names = &topics[&topic];
                    if let Some(router) = &self.native_router {
                        for row in rows {
                            let raw = if row.op_type == 2 { &row.old_value } else { &row.value };
                            if raw.is_empty() {
                                continue;
                            }
                            let values = table.wire_values(&row.key, raw)?;
                            let partition = router.partition(table, &values, row.commit_ts)?;
                            if let Some(message) = canal::event_selected(
                                table, row, &self.spec.canal, self.spec.max_message_bytes, selector,
                            )? {
                                let index = if partition.key.is_empty() {
                                    let p = state.next_partition % names.len();
                                    state.next_partition = state.next_partition.wrapping_add(1);
                                    p
                                } else {
                                    partition.index(names.len(), true)
                                };
                                self.enqueue_dml(state, &mut receipts, &names[index], &partition.key, message).await?;
                            }
                        }
                    } else {
                        let key = format!("{}.{}", table.db, table.name);
                        let partition = &names[table_hash(&key) as usize % names.len()];
                        for message in messages {
                            self.enqueue_dml(state, &mut receipts, partition, &key, message).await?;
                        }
                    }
                }
                receipts.finish().await.map_err(dml_error)
            }.await;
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
            if let Some(router) = &self.native_router {
                let topic = self.route(&table.db, &table.name)?;
                let mut guard = self.state.lock().await;
                let result = async {
                    let state = self.state(&mut guard).await?;
                    let names = self.ensure_topic(state, &topic).await?;
                    let mut receipts = receipts::Queue::default();
                    for values in rows {
                        let partition = router.partition(table, values.values, ts)?;
                        let message = canal::row_selected_with_key(
                            table,
                            ts,
                            Some(values.values),
                            None,
                            &self.spec.canal,
                            self.spec.max_message_bytes,
                            selector,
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
            member.offer(&self.registry, ts).await?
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
            router.active_topics(names.iter().copied(), &self.spec.topic)?
                .iter().map(|topic|topic_name(topic)).collect::<Result<Vec<_>>>()?
        } else {
            crate::mq::checkpoint::topics(names, &self.spec.topic, |db, table| self.route(db, table))?
        };
        self.broadcast(&topics, Some(&message)).await
    }
}
