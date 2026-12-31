//! TiCDC storage sink: immutable data -> contiguous dispatcher index -> metadata.
//! A failed/uncertain operation rotates the dispatcher; an old request can never
//! overwrite a later session's objects or roll its index backwards.
mod buffer;
pub(crate) use buffer::Window;
mod cleanup;
mod cron;
pub(crate) mod csv;
mod file;
pub(crate) mod group;
pub(crate) use group::Scope as ShareScope;
pub(crate) use group::StartBeforeWatermark;
mod schema;
mod scope_update;
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{canal, cdcpb::event::Row, codec::Table, ddl::Fatal};
use anyhow::{ensure, Context, Result};
use object_store::{
    client::{
        HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
        HttpService, ReqwestConnector,
    },
    path::Path,
    ClientOptions, ObjectStore, PutMode, UpdateVersion,
};
pub(crate) use scope_update::ScopeUpdate;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
#[cfg(test)]
use sqlx::mysql::MySqlPoolOptions;
use sqlx::MySqlPool;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Mutex;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Protocol {
    Csv,
    CanalJson,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub uri: String,
    pub protocol: Protocol,
    pub file_size: usize,
    pub max_message_bytes: usize,
    pub date_separator: String,
    pub partition_separator: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub use_table_id_as_path: bool,
    pub file_index_width: usize,
    pub terminator: String,
    pub output_column_id: bool,
    pub delivery_timeout_ms: u64,
    pub canal: canal::Config,
    pub csv: csv::Config,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_selectors: Option<crate::column_selector::Spec>,
    #[serde(
        default = "flush_interval",
        skip_serializing_if = "default_flush_interval"
    )]
    pub flush_interval_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup: Option<cleanup::Policy>,
}
fn flush_interval() -> u64 {
    5000
}
fn default_flush_interval(value: &u64) -> bool {
    *value == flush_interval()
}
impl Spec {
    pub fn parse(uri: &str) -> Result<Self> {
        let mut url = reqwest::Url::parse(uri)?;
        let mut spec = Self {
            uri: String::new(),
            protocol: Protocol::Csv,
            file_size: 64 << 20,
            max_message_bytes: 64 << 20,
            date_separator: "day".into(),
            partition_separator: true,
            use_table_id_as_path: false,
            file_index_width: 20,
            terminator: "\r\n".into(),
            output_column_id: false,
            delivery_timeout_ms: 30000,
            canal: canal::Config {
                enable_tidb_extension: true,
                ..Default::default()
            },
            csv: csv::Config::default(),
            column_selectors: None,
            flush_interval_ms: flush_interval(),
            cleanup: None,
        };
        let mut seen = BTreeSet::new();
        spec.canal.bind_output_row_key(uri)?;
        let mut backend = Vec::new();
        let mut csv_options = false;
        for (key, value) in url.query_pairs() {
            if key == "output-row-key" {
                continue;
            }
            ensure!(
                seen.insert(key.to_string()),
                "duplicate storage option {key}"
            );
            match key.as_ref() {
                "protocol" => {
                    spec.protocol = match value.as_ref() {
                        "csv" => Protocol::Csv,
                        "canal-json" => Protocol::CanalJson,
                        _ => anyhow::bail!("storage protocol must be csv or canal-json"),
                    }
                }
                "file-size" => spec.file_size = value.parse()?,
                "max-message-bytes" => spec.max_message_bytes = value.parse()?,
                "date-separator" => spec.date_separator = value.into_owned(),
                "use-table-id-as-path" => spec.use_table_id_as_path = value.parse()?,
                "enable-partition-separator" => spec.partition_separator = value.parse()?,
                "file-index-width" => spec.file_index_width = value.parse()?,
                "terminator" => spec.terminator = value.into_owned(),
                "output-column-id" => spec.output_column_id = value.parse()?,
                "delivery-timeout-ms" => spec.delivery_timeout_ms = value.parse()?,
                "flush-interval" => {
                    spec.flush_interval_ms = (crate::config_binding::parse_duration(&value)
                        .map_err(anyhow::Error::msg)?
                        .clamp(100_000_000, 600_000_000_000)
                        / 1_000_000) as u64
                }
                "enable-tidb-extension" => spec.canal.enable_tidb_extension = value.parse()?,
                "only-output-updated-columns" => {
                    spec.canal.only_output_updated_columns = value.parse()?
                }
                "content-compatible" => spec.canal.content_compatible = value.parse()?,
                "include-commit-ts" => {
                    spec.csv.include_commit_ts = value.parse()?;
                    csv_options = true;
                }
                "output-old-value" => {
                    spec.csv.output_old_value = value.parse()?;
                    csv_options = true;
                }
                "binary-encoding-method" => {
                    spec.csv.binary_encoding_method = value.into_owned();
                    csv_options = true;
                }
                "delimiter" => {
                    spec.csv.delimiter = value.into_owned();
                    csv_options = true;
                }
                "quote" => {
                    spec.csv.quote = value.into_owned();
                    csv_options = true;
                }
                "null" => {
                    spec.csv.null = value.into_owned();
                    csv_options = true;
                }
                "predefined-acl" if matches!(url.scheme(), "gs" | "gcs") => {
                    backend.push((key.into_owned(), value.into_owned()))
                }
                "credentials-file" | "account-name" | "account-key" | "sas-token"
                | "access-tier" | "storage-class"
                    if cloud(url.as_str()) =>
                {
                    backend.push((key.into_owned(), value.into_owned()))
                }
                "endpoint" | "region" | "allow-http" | "force-path-style" => {
                    backend.push((key.into_owned(), value.into_owned()))
                }
                k if url.scheme() == "s3" && crate::s3::native_option(k) => {
                    backend.push((key.into_owned(), value.into_owned()))
                }
                _ => anyhow::bail!("unsupported storage option {key}"),
            }
        }
        ensure!(
            !csv_options || spec.protocol == Protocol::Csv,
            "CSV options require protocol=csv"
        );
        ensure!(
            spec.protocol == Protocol::CanalJson
                || (!seen.contains("only-output-updated-columns")
                    && !seen.contains("content-compatible")),
            "Canal options require protocol=canal-json"
        );
        backend.sort();
        url.set_query(None);
        if !backend.is_empty() {
            url.query_pairs_mut().extend_pairs(backend);
        }
        spec.uri = url.to_string();
        spec.validate()?;
        Ok(spec)
    }
    pub(crate) fn native(uri: &str, replica: &Value) -> Result<Self> {
        // BR parses raw plus signs in backend credentials as literal plus signs.
        let mut url = if uri.starts_with("s3://") || cloud(uri) {
            reqwest::Url::parse(&uri.replace('+', "%2B"))?
        } else {
            reqwest::Url::parse(uri)?
        };
        // Native codec Config.Apply reads this field only from CSVConfig;
        // unknown URL parameters cannot override it (even malformed values).
        let mut parameters = url
            .query_pairs()
            .filter(|(name, _)| name != "output-field-header" && name != "output-row-key")
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect::<Vec<_>>();
        // Native local MinIO URIs usually omit allow-http. Only infer it for
        // path-style requests to a literal loopback address. Never resolve a
        // hostname or override an explicit refusal to use HTTP.
        if url.scheme() == "s3"
            && !parameters.iter().any(|(k, _)| k == "allow-http")
            && crate::s3_native::Config::parse(uri)?.path_style
        {
            if let Some((_, value)) = parameters.iter().find(|(k, _)| k == "endpoint") {
                let endpoint = reqwest::Url::parse(value)?;
                let local = endpoint
                    .host_str()
                    .and_then(|host| {
                        host.trim_matches(['[', ']'])
                            .parse::<std::net::IpAddr>()
                            .ok()
                    })
                    .is_some_and(|ip| ip.is_loopback());
                if endpoint.scheme() == "http" && local {
                    parameters.push(("allow-http".into(), "true".into()));
                }
            }
        }
        url.set_query(None);
        if !parameters.is_empty() {
            url.query_pairs_mut().extend_pairs(parameters);
        }
        let supplied = url
            .query_pairs()
            .map(|(k, _)| k.into_owned())
            .collect::<BTreeSet<_>>();
        let sink = &replica["sink"];
        let protocol = if supplied.contains("protocol") {
            url.query_pairs()
                .find(|(k, _)| k == "protocol")
                .unwrap()
                .1
                .into_owned()
        } else {
            sink["protocol"].as_str().unwrap_or("csv").to_owned()
        };
        let mut options = vec![("protocol", json!(protocol))];
        for (parameter, key) in [
            ("terminator", "terminator"),
            ("date-separator", "date_separator"),
            ("enable-partition-separator", "enable_partition_separator"),
            ("file-index-width", "file_index_width"),
        ] {
            options.push((parameter, sink[key].clone()));
        }
        if protocol == "csv" {
            for (parameter, key) in [
                ("delimiter", "delimiter"),
                ("quote", "quote"),
                ("null", "null"),
                ("include-commit-ts", "include_commit_ts"),
                ("output-old-value", "output_old_value"),
                ("binary-encoding-method", "binary_encoding_method"),
            ] {
                options.push((parameter, sink["csv"][key].clone()));
            }
        } else {
            for (parameter, key) in [
                ("only-output-updated-columns", "only_output_updated_columns"),
                ("content-compatible", "content_compatible"),
            ] {
                options.push((parameter, sink[key].clone()));
            }
        }
        for (parameter, key) in [
            ("file-size", "file_size"),
            ("output-column-id", "output_column_id"),
            ("use-table-id-as-path", "use_table_id_as_path"),
            ("flush-interval", "flush_interval"),
        ] {
            options.push((parameter, sink["cloud_storage_config"][key].clone()));
        }
        for (name, value) in options {
            if !value.is_null() && !supplied.contains(name) {
                let text = value
                    .as_str()
                    .map(str::to_owned)
                    .unwrap_or_else(|| value.to_string());
                url.query_pairs_mut().append_pair(name, &text);
            }
        }
        let mut spec = Self::parse(url.as_str())?;
        spec.column_selectors = crate::column_selector::Spec::from_replica(replica)?;
        spec.canal.bind_output_row_key(uri)?;
        if protocol == "csv" {
            spec.csv.output_field_header = sink["csv"]["output_field_header"]
                .as_bool()
                .unwrap_or(false);
        }
        let days = sink["cloud_storage_config"]["file_expiration_days"]
            .as_i64()
            .unwrap_or(0);
        let cron = sink["cloud_storage_config"]["file_cleanup_cron_spec"]
            .as_str()
            .unwrap_or(cleanup::DEFAULT_CRON);
        if days != 0 || cron != cleanup::DEFAULT_CRON {
            spec.cleanup = Some(cleanup::Policy {
                file_expiration_days: days,
                file_cleanup_cron_spec: cron.into(),
            });
        }
        spec.validate()?;
        Ok(spec)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.canal
                .large_message
                .as_ref()
                .is_none_or(|spec| spec.claim_check.is_none()),
            "claim-check execution requires Kafka"
        );
        if is_local(&self.uri) {
            file::location(&self.uri)?;
        } else if cloud(&self.uri) {
            crate::claim_check::Spec {
                storage_uri: self.uri.clone(),
                raw_value: true,
            }
            .validate()?;
        } else if !self.uri.starts_with("noop://") {
            crate::s3::validate(&self.uri)?;
            ensure!(
                !reqwest::Url::parse(&self.uri)?
                    .path()
                    .trim_matches('/')
                    .is_empty(),
                "storage sink requires a dedicated nonempty S3 prefix"
            );
        }
        ensure!(
            (1024..=512 << 20).contains(&self.file_size),
            "storage file-size must be 1 KiB..512 MiB"
        );
        ensure!(
            (256..=64 << 20).contains(&self.max_message_bytes),
            "storage max-message-bytes must be 256..64 MiB"
        );
        ensure!(
            (6..=20).contains(&self.file_index_width),
            "file-index-width must be 6..20"
        );
        ensure!(
            matches!(
                self.date_separator.as_str(),
                "none" | "year" | "month" | "day"
            ),
            "invalid storage date-separator"
        );
        ensure!(
            matches!(self.terminator.as_str(), "\n" | "\r\n"),
            "storage terminator must be LF or CRLF"
        );
        ensure!(
            self.canal.enable_tidb_extension,
            "storage Canal-JSON requires TiDB commit timestamps"
        );
        ensure!(
            (2000..=600000).contains(&self.delivery_timeout_ms),
            "invalid storage delivery-timeout-ms"
        );
        ensure!(
            (100..=600000).contains(&self.flush_interval_ms),
            "invalid storage flush-interval"
        );
        self.csv.validate()?;
        if let Some(spec) = &self.column_selectors {
            spec.compile(None)?;
        }
        if let Some(policy) = &self.cleanup {
            policy.validate()?;
        }
        Ok(())
    }
    fn timeout(&self) -> Duration {
        Duration::from_millis(self.delivery_timeout_ms)
    }
    fn extension(&self) -> &str {
        match self.protocol {
            Protocol::Csv => "csv",
            Protocol::CanalJson => "json",
        }
    }
}
pub(crate) fn is_local(uri: &str) -> bool {
    uri.starts_with("file://") || uri.starts_with("local://")
}
pub(crate) fn shares_local_path(first: &Spec, second: &Spec) -> bool {
    is_local(&first.uri)
        && is_local(&second.uri)
        && file::location(&first.uri)
            .ok()
            .zip(file::location(&second.uri).ok())
            .is_some_and(|(first, second)| first == second)
}
pub(crate) fn cloud(uri: &str) -> bool {
    ["gs://", "gcs://", "azure://", "azblob://"]
        .iter()
        .any(|p| uri.starts_with(p))
}
pub(crate) fn is_storage(uri: &str) -> bool {
    is_local(uri) || cloud(uri) || uri.starts_with("noop://") || uri.starts_with("s3://")
}
#[derive(Debug)]
struct Unavailable(String);
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "storage temporarily unavailable: {}", self.0)
    }
}
impl std::error::Error for Unavailable {}
pub fn unavailable(error: &anyhow::Error) -> bool {
    error.chain().any(|e| {
        e.is::<Unavailable>()
            || e.downcast_ref::<HttpError>().is_some_and(|e| {
                matches!(
                    e.kind(),
                    HttpErrorKind::Connect
                        | HttpErrorKind::Request
                        | HttpErrorKind::Timeout
                        | HttpErrorKind::Interrupted
                )
            })
    })
}
pub fn classify(error: anyhow::Error) -> anyhow::Error {
    if unavailable(&error) || error.is::<sqlx::Error>() || error.is::<Fatal>() {
        error
    } else {
        Fatal(format!("storage sink failed: {error:#}")).into()
    }
}
#[derive(Debug)]
struct Connector;
#[derive(Debug)]
struct Transport(HttpClient);
impl HttpConnector for Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Transport(
            ReqwestConnector::default().connect(options)?,
        )))
    }
}
#[async_trait::async_trait]
impl HttpService for Transport {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let response = self.0.execute(request).await?;
        let code = response.status();
        // Preserve a typed transient cause through the SDK's opaque RetryError.
        // 4xx/auth responses retain the SDK's permanent error classification.
        if code.is_server_error() || code.as_u16() == 429 {
            return Err(HttpError::new(
                HttpErrorKind::Request,
                Unavailable(format!("HTTP {code}")),
            ));
        }
        Ok(response)
    }
}
fn bounded<T, E: Into<anyhow::Error>>(
    timeout: Duration,
    future: impl Future<Output = std::result::Result<T, E>>,
) -> impl Future<Output = Result<T>> {
    let future = Box::pin(future);
    async move {
        tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| Unavailable("operation timed out".into()))?
            .map_err(Into::into)
    }
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn schema_identity(table: &Table) -> Result<String> {
    let mut schema: Value = serde_json::from_str(&table.fingerprint)?;
    let schema = schema
        .as_object_mut()
        .context("invalid storage table schema")?;
    // Delivery policy changes which events reach the sink, not the schema
    // version understood by a storage consumer.
    schema.remove("ticdc_rs_deferred_validation");
    schema.remove("ticdc_rs_filtered_data");
    Ok(hash(serde_json::to_string(schema)?.as_bytes()))
}
struct Session {
    pending: BTreeMap<String, Vec<u8>>,
    pending_bytes: usize,
    id: String,
    indices: BTreeMap<String, (u64, UpdateVersion)>,
    versions: BTreeMap<String, u64>,
}
impl Session {
    fn new() -> Self {
        Self {
            id: uuid::Uuid::new_v4().simple().to_string(),
            pending: BTreeMap::new(),
            pending_bytes: 0,
            indices: BTreeMap::new(),
            versions: BTreeMap::new(),
        }
    }
    fn discard(&mut self) {
        self.pending.clear();
        self.pending_bytes = 0;
        self.rotate();
    }
    fn rotate(&mut self) {
        self.id = uuid::Uuid::new_v4().simple().to_string();
        self.indices.clear();
    }
}
pub struct Storage {
    selectors: Option<crate::column_selector::Selectors>,
    spec: Spec,
    feed: String,
    prefix: String,
    attributes: object_store::Attributes,
    store: Backend,
    registry: Option<MySqlPool>,
    session: Mutex<Session>,
    published: Arc<AtomicU64>,
    group: Option<Membership>,
    _cleanup: Option<cleanup::Service>,
}
struct Membership {
    owner: group::Owner,
    token: String,
    format: String,
    delivered: AtomicU64,
}
#[derive(Clone)]
enum Backend {
    Object(Arc<dyn ObjectStore>),
    File(file::Store),
}

struct FileGroup {
    store: file::Store,
    owner: group::Owner,
    format: String,
}

impl FileGroup {
    async fn open(spec: &Spec) -> Result<Option<Self>> {
        if !is_local(&spec.uri) || spec.cleanup.is_some() {
            return Ok(None);
        }
        let timeout = spec.timeout();
        let Some(store) = bounded(timeout, file::Store::open_group(&spec.uri)).await? else {
            return Ok(None);
        };
        let (bytes, _) = bounded(timeout, store.get(Storage::OWNER, 8192))
            .await?
            .context("storage dataset owner disappeared")?;
        let owner: group::Owner = serde_json::from_slice(&bytes)?;
        ensure!(owner.version == 1, "unsupported storage dataset owner");
        Ok(Some(Self {
            store,
            owner,
            format: Storage::file_format(spec)?,
        }))
    }

    async fn update(&self, change: impl Fn(&mut group::State) -> Result<()>) -> Result<()> {
        Storage::mutate_group(&self.store, None, None, |state| {
            state.validate(&self.owner, &self.format)?;
            change(state)
        })
        .await?
        .context("storage dataset membership disappeared")
    }
}

pub(crate) struct Reservation {
    group: Option<FileGroup>,
    feed: String,
    nonce: String,
    epoch: u64,
    retain: bool,
}

impl Reservation {
    pub(crate) fn retain_on_recovery(&mut self) {
        self.retain = true;
    }

    pub(crate) fn cancel_on_drop(&mut self) {
        self.retain = false;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.retain {
            return;
        }
        let Some(group) = self.group.take() else {
            return;
        };
        let feed = std::mem::take(&mut self.feed);
        let nonce = std::mem::take(&mut self.nonce);
        let epoch = self.epoch;
        // A client can disconnect after the file update but before publication
        // in the manifest. Cancel only this request's reservation.
        tokio::spawn(async move {
            if let Err(error) = group
                .update(|state| {
                    state.cancel(&feed, &nonce, epoch);
                    Ok(())
                })
                .await
            {
                log::warn!("storage admission cleanup for {feed}: {error:#}");
            }
        });
    }
}

impl Storage {
    pub async fn connect(
        spec: Spec,
        feed: &str,
        registry: MySqlPool,
        enable_cleanup: bool,
    ) -> Result<Arc<Self>> {
        Self::connect_scoped(spec, feed, registry, enable_cleanup, None).await
    }

    fn new(
        spec: Spec,
        feed: &str,
        registry: impl Into<Option<MySqlPool>>,
        store: Backend,
        prefix: String,
    ) -> Result<Self> {
        let selectors = spec
            .column_selectors
            .as_ref()
            .map(|s| s.compile(None))
            .transpose()?;
        Ok(Self {
            selectors,
            spec,
            feed: feed.into(),
            prefix,
            attributes: Default::default(),
            store,
            registry: registry.into(),
            session: Mutex::new(Session::new()),
            published: Arc::new(AtomicU64::new(0)),
            group: None,
            _cleanup: None,
        })
    }

    fn selector(&self, table: &Table) -> Option<&crate::filter::ColumnFilter> {
        self.selectors.as_ref()?.get(table)
    }

    pub(crate) async fn connect_scoped(
        spec: Spec,
        feed: &str,
        registry: MySqlPool,
        enable_cleanup: bool,
        scope: Option<ShareScope>,
    ) -> Result<Arc<Self>> {
        Self::open(spec, feed, Some(registry), None, enable_cleanup, scope).await
    }

    pub(crate) async fn open_pd(
        spec: Spec,
        feed: &str,
        dataset: &str,
        checkpoint: u64,
        adopted: bool,
    ) -> Result<Arc<Self>> {
        Self::open(
            spec,
            feed,
            None,
            Some((dataset, checkpoint, adopted)),
            true,
            None,
        )
        .await
    }

    async fn open(
        spec: Spec,
        feed: &str,
        registry: Option<MySqlPool>,
        pd: Option<(&str, u64, bool)>,
        enable_cleanup: bool,
        scope: Option<ShareScope>,
    ) -> Result<Arc<Self>> {
        spec.validate()?;
        let mut attributes = object_store::Attributes::new();
        let (store, prefix) = if cloud(&spec.uri) {
            let (store, prefix, attrs) = crate::claim_check::cloud_store(&spec.uri).await?;
            attributes = attrs;
            (Backend::Object(store), prefix)
        } else if spec.uri.starts_with("noop://") {
            // Keep only bounded ownership and watermark state. No data files.
            (
                Backend::Object(Arc::new(object_store::memory::InMemory::new())),
                String::new(),
            )
        } else if is_local(&spec.uri) {
            (
                Backend::File(file::Store::open(&spec.uri).await?),
                String::new(),
            )
        } else {
            let (builder, prefix, attrs) = crate::s3::builder(&spec.uri).await?;
            attributes = attrs;
            (
                Backend::Object(Arc::new(builder.with_http_connector(Connector).build()?)),
                prefix,
            )
        };
        let dataset = if let Some(registry) = registry.as_ref() {
            let proposed = uuid::Uuid::new_v4().simple().to_string();
            sqlx::query("INSERT IGNORE INTO tidb_cdc.storage_feeds VALUES (?,?)")
                .bind(feed)
                .bind(&proposed)
                .execute(registry)
                .await?;
            let dataset: String = sqlx::query_scalar(
                "SELECT CAST(dataset AS CHAR) FROM tidb_cdc.storage_feeds WHERE feed=?",
            )
            .bind(feed)
            .fetch_one(registry)
            .await?;
            dataset
        } else {
            pd.context("missing storage dataset identity")?.0.to_owned()
        };
        let mut sink = Self::new(spec, feed, registry, store, prefix)?;
        sink.attributes = attributes;
        let published = sink.public_watermark().await?;
        if let (Some((_, checkpoint, adopted)), Some((watermark, _))) = (pd, &published) {
            if sink.owner().await?.is_none() {
                ensure!(
                    adopted && *watermark <= checkpoint,
                    "unowned storage metadata does not match the adopted checkpoint"
                );
            }
        }
        sink.admit(dataset, scope.as_ref(), published.clone())
            .await
            .context("storage prefix belongs to an existing dataset or is unavailable")?;
        // Refuse a backend that ignores create-if-absent/If-Match before capture.
        sink.probe().await?;
        sink.published
            .store(published.map_or(0, |(ts, _)| ts), Ordering::Release);
        if enable_cleanup {
            let service = cleanup::start(
                sink.spec.cleanup.as_ref(),
                &sink.spec.date_separator,
                sink.store.clone(),
                sink.prefix.clone(),
                sink.published.clone(),
                sink.feed.clone(),
            )?;
            sink._cleanup = service;
        }
        Ok(Arc::new(sink))
    }

    async fn public_watermark(&self) -> Result<Option<(u64, Option<String>)>> {
        self.get("metadata", 1 << 20)
            .await?
            .map(|(bytes, _)| {
                let value: Value = serde_json::from_slice(&bytes)?;
                let ts = value["checkpoint-ts"]
                    .as_u64()
                    .context("invalid storage metadata checkpoint")?;
                let token = value["_ticdc_rs_resume_token"].as_str().map(str::to_owned);
                Ok((ts, token))
            })
            .transpose()
    }

    const OWNER: &str = "_ticdc_rs/storage-owner.json";

    async fn owner(&self) -> Result<Option<group::Owner>> {
        self.get(Self::OWNER, 8192)
            .await?
            .map(|(bytes, _)| serde_json::from_slice(&bytes).map_err(Into::into))
            .transpose()
    }

    fn file_format(spec: &Spec) -> Result<String> {
        let mut spec = spec.clone();
        spec.uri.clear();
        Ok(hash(&serde_json::to_vec(&spec)?))
    }

    async fn admit(
        &mut self,
        token: String,
        scope: Option<&ShareScope>,
        published: Option<(u64, Option<String>)>,
    ) -> Result<()> {
        let proposed = group::Owner {
            version: 1,
            feed: self.feed.clone(),
            dataset: token.clone(),
        };
        let bytes =
            serde_json::to_vec(&json!({"version": 1, "feed": &self.feed, "dataset": &token}))?;
        let Backend::File(store) = &self.store else {
            return self.immutable(Self::OWNER, bytes, false).await;
        };
        let owner = match self.put(Self::OWNER, bytes, PutMode::Create).await {
            Ok(_) => proposed.clone(),
            Err(error) if conflict(&error) => self
                .owner()
                .await?
                .context("storage dataset owner disappeared")?,
            Err(error) => return Err(error),
        };
        ensure!(owner.version == 1, "unsupported storage dataset owner");
        let format = Self::file_format(&self.spec)?;
        let scope = scope.filter(|_| self.spec.cleanup.is_none());
        let initial = scope
            .filter(|_| proposed == owner)
            .map(|scope| group::State::new(&owner, &format, scope, published));
        let registered = Self::mutate_group(store, Some(self.spec.timeout()), initial, |state| {
            state.admit(&owner, &format, &self.feed, &token, scope)
        })
        .await?;
        if let Some(delivered) = registered {
            self.group = Some(Membership {
                owner,
                token,
                format,
                delivered: AtomicU64::new(delivered),
            });
        } else {
            ensure!(owner == proposed, "storage dataset owner differs");
        }
        Ok(())
    }

    async fn mutate_group<T>(
        store: &file::Store,
        timeout: Option<Duration>,
        initial: Option<group::State>,
        change: impl Fn(&mut group::State) -> Result<T>,
    ) -> Result<Option<T>> {
        for _ in 0..16 {
            let read = store.get(group::PATH, 1 << 20);
            let current = match timeout {
                Some(timeout) => bounded(timeout, read).await,
                None => read.await,
            }?;
            let (mut state, old, mode) = match current {
                Some((bytes, version)) => (
                    serde_json::from_slice(&bytes)?,
                    Some(bytes),
                    PutMode::Update(version),
                ),
                None => match initial.clone() {
                    Some(state) => (state, None, PutMode::Create),
                    None => return Ok(None),
                },
            };
            let result = change(&mut state)?;
            let encoded = serde_json::to_vec(&state)?;
            ensure!(
                encoded.len() <= 1 << 20,
                "storage dataset membership record exceeds its limit"
            );
            if old.as_ref() == Some(&encoded) {
                return Ok(Some(result));
            }
            let write = store.put(group::PATH, encoded, mode);
            let publication = match timeout {
                Some(timeout) => bounded(timeout, write).await,
                None => write.await,
            };
            match publication {
                Ok(_) => return Ok(Some(result)),
                Err(error) if conflict(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(Unavailable("storage group CAS contention".into()).into())
    }

    async fn update_group<T>(
        &self,
        membership: &Membership,
        change: impl Fn(&mut group::State) -> Result<T>,
    ) -> Result<T> {
        let Backend::File(store) = &self.store else {
            anyhow::bail!("storage group requires a local dataset");
        };
        Self::mutate_group(store, Some(self.spec.timeout()), None, |state| {
            state.validate(&membership.owner, &membership.format)?;
            change(state)
        })
        .await?
        .context("storage dataset membership disappeared")
    }

    pub(crate) async fn reserve_local(
        spec: &Spec,
        feed: &str,
        scope: &ShareScope,
        nonce: &str,
        authority: &crate::presence::Authority,
    ) -> Result<Option<Reservation>> {
        let Some(group) = FileGroup::open(spec).await? else {
            return Ok(None);
        };
        authority.check().await?;
        let reservation = Reservation {
            group: Some(group),
            feed: feed.into(),
            nonce: nonce.into(),
            epoch: authority.coordinator_epoch,
            retain: false,
        };
        let authority = authority.clone();
        let scope = scope.clone();
        // A disconnected request can drop the join handle. The owned task
        // still waits for the local CAS before it drops the cleanup ticket.
        let reservation = tokio::spawn(async move {
            let group = reservation.group.as_ref().unwrap();
            group
                .update(|state| {
                    state.reserve(
                        &group.owner,
                        &reservation.feed,
                        &scope,
                        reservation.epoch,
                        &reservation.nonce,
                    )
                })
                .await?;
            authority.check().await?;
            Ok::<_, anyhow::Error>(reservation)
        })
        .await??;
        Ok(Some(reservation))
    }

    pub(crate) async fn reconcile_admissions(
        spec: &Spec,
        feed: &str,
        authority: &crate::presence::Authority,
        preserve_current_peers: bool,
        keep: impl Fn(&str, &str, &ShareScope) -> bool,
    ) -> Result<()> {
        let Some(group) = FileGroup::open(spec).await? else {
            return Ok(());
        };
        authority.check().await?;
        group
            .update(|state| {
                state.reconcile_reservations(
                    &group.owner,
                    feed,
                    authority.coordinator_epoch,
                    preserve_current_peers,
                    &keep,
                )
            })
            .await?;
        authority.check().await
    }

    pub(crate) async fn retire_member(
        spec: &Spec,
        feed: &str,
        down: &mut sqlx::MySqlConnection,
    ) -> Result<()> {
        if let Some((store, token)) = Self::existing_member(spec, feed, down).await? {
            Self::mutate_group(&store, Some(spec.timeout()), None, |state| {
                state.leave(feed, &token)
            })
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn validate_checkpoint_reset(
        spec: &Spec,
        feed: &str,
        down: &mut sqlx::MySqlConnection,
    ) -> Result<()> {
        if let Some((store, token)) = Self::existing_member(spec, feed, down).await? {
            if let Some((bytes, _)) =
                bounded(spec.timeout(), store.get(group::PATH, 1 << 20)).await?
            {
                serde_json::from_slice::<group::State>(&bytes)?.check_reset(feed, &token)?;
            }
        }
        Ok(())
    }

    async fn existing_member(
        spec: &Spec,
        feed: &str,
        down: &mut sqlx::MySqlConnection,
    ) -> Result<Option<(file::Store, String)>> {
        if !is_local(&spec.uri) {
            return Ok(None);
        }
        let Some(store) = bounded(spec.timeout(), file::Store::open_group(&spec.uri)).await? else {
            return Ok(None);
        };
        let token: Option<String> = sqlx::query_scalar(
            "SELECT CAST(dataset AS CHAR) FROM tidb_cdc.storage_feeds WHERE feed=?",
        )
        .bind(feed)
        .fetch_optional(down)
        .await?;
        Ok(token.map(|token| (store, token)))
    }
    fn path(&self, name: &str) -> Path {
        Path::from(format!("{}/{name}", self.prefix))
    }
    async fn get(&self, name: &str, limit: usize) -> Result<Option<(Vec<u8>, UpdateVersion)>> {
        let store = match &self.store {
            Backend::File(store) => {
                return bounded(self.spec.timeout(), store.get(name, limit)).await
            }
            Backend::Object(store) => store,
        };
        let result = match bounded(self.spec.timeout(), store.get(&self.path(name))).await {
            Ok(result) => result,
            Err(error)
                if error
                    .downcast_ref::<object_store::Error>()
                    .is_some_and(|e| matches!(e, object_store::Error::NotFound { .. })) =>
            {
                return Ok(None)
            }
            Err(error) => return Err(error),
        };
        ensure!(
            result.meta.size <= limit as u64,
            "storage object exceeds expected size limit"
        );
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        ensure!(
            version.e_tag.is_some(),
            "storage endpoint must return ETags"
        );
        Ok(Some((
            bounded(self.spec.timeout(), result.bytes()).await?.to_vec(),
            version,
        )))
    }
    async fn put(&self, name: &str, bytes: Vec<u8>, mode: PutMode) -> Result<UpdateVersion> {
        let store = match &self.store {
            Backend::File(store) => {
                return bounded(self.spec.timeout(), store.put(name, bytes, mode)).await
            }
            Backend::Object(store) => store,
        };
        let result = bounded(
            self.spec.timeout(),
            store.put_opts(
                &self.path(name),
                bytes.into(),
                object_store::PutOptions {
                    mode,
                    attributes: self.attributes.clone(),
                    ..Default::default()
                },
            ),
        )
        .await?;
        ensure!(
            result.e_tag.is_some(),
            "storage endpoint must return PUT ETags"
        );
        Ok(UpdateVersion {
            e_tag: result.e_tag,
            version: result.version,
        })
    }
    async fn immutable(&self, name: &str, bytes: Vec<u8>, schema_only: bool) -> Result<()> {
        match self.put(name, bytes.clone(), PutMode::Create).await {
            Ok(_) => Ok(()),
            Err(error) if conflict(&error) => {
                let (old, _) = self
                    .get(name, bytes.len().max(4 << 20))
                    .await?
                    .context("conditional storage object disappeared")?;
                let equal = if schema_only {
                    let mut expected: Value = serde_json::from_slice(&bytes)?;
                    let mut existing: Value = serde_json::from_slice(&old)?;
                    for v in [&mut expected, &mut existing] {
                        let object = v
                            .as_object_mut()
                            .context("storage schema must be a JSON object")?;
                        object.remove("Query");
                        object.remove("Type");
                    }
                    expected == existing
                } else {
                    old == bytes
                };
                if !equal {
                    return Err(Fatal(format!(
                        "immutable storage object differs from this dataset: {name}"
                    ))
                    .into());
                }
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
    async fn probe(&self) -> Result<()> {
        let name = format!("_ticdc_rs/probe/{}", uuid::Uuid::new_v4().simple());
        self.put(&name, vec![1], PutMode::Create).await?;
        let result = self.put(&name, vec![2], PutMode::Create).await;
        ensure!(
            result.as_ref().is_err_and(conflict),
            "storage backend ignores create-if-absent"
        );
        let (_, old) = self
            .get(&name, 16)
            .await?
            .context("missing storage probe")?;
        self.put(&name, vec![3], PutMode::Update(old.clone()))
            .await?;
        let result = self.put(&name, vec![4], PutMode::Update(old)).await;
        ensure!(
            result.as_ref().is_err_and(conflict),
            "storage backend ignores If-Match"
        );
        match &self.store {
            Backend::File(store) => bounded(self.spec.timeout(), store.remove(&name)).await?,
            Backend::Object(store) => {
                bounded(
                    self.spec.timeout(),
                    crate::s3_native::remove_probe(store.as_ref(), &self.path(&name)),
                )
                .await?
            }
        }
        Ok(())
    }
    // Store DDL commit timestamps with the dataset. Conditional writes
    // prevent a stale retry from regressing the version after failover.
    async fn store_version(&self, fingerprint: &str, ts: u64) -> Result<u64> {
        if self.spec.uri.starts_with("noop://") {
            return Ok(ts);
        }
        let path = format!("_ticdc_rs/versions/{fingerprint}");
        for _ in 0..8 {
            let mode = if let Some((bytes, revision)) = self.get(&path, 64).await? {
                let known = serde_json::from_slice::<u64>(&bytes)?;
                if known >= ts {
                    return Ok(known);
                }
                PutMode::Update(revision)
            } else {
                PutMode::Create
            };
            match self.put(&path, serde_json::to_vec(&ts)?, mode).await {
                Ok(_) => return Ok(ts),
                Err(e) if conflict(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Unavailable("schema version CAS contention".into()).into())
    }
    async fn version(
        &self,
        session: &mut Session,
        table: &Table,
        forced: Option<u64>,
    ) -> Result<u64> {
        let fingerprint = schema_identity(table)?;
        if forced.is_none() {
            if let Some(version) = session.versions.get(&fingerprint) {
                return Ok(*version);
            }
        }
        let mut ts = match forced {
            Some(ts) => ts,
            None => serde_json::from_str::<Value>(&table.fingerprint)?["update_timestamp"]
                .as_u64()
                .filter(|n| *n > 0)
                .context("missing storage schema update timestamp")?,
        };
        let version = if let Some(registry) = &self.registry {
            let legacy = hash(table.fingerprint.as_bytes());
            if legacy != fingerprint {
                // Preserve a version already published by an older executable.
                // Keep legacy rows so another old session cannot regress them.
                let old: Option<u64> = sqlx::query_scalar(
                    "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
                )
                .bind(&self.feed)
                .bind(&legacy)
                .fetch_optional(registry)
                .await?;
                ts = ts.max(old.unwrap_or(0));
            }
            sqlx::query("INSERT INTO tidb_cdc.storage_schemas VALUES (?,?,?) ON DUPLICATE KEY UPDATE version=GREATEST(version,VALUES(version))").bind(&self.feed).bind(&fingerprint).bind(ts).execute(registry).await?;
            let version: u64 = sqlx::query_scalar(
                "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
            )
            .bind(&self.feed)
            .bind(&fingerprint)
            .fetch_one(registry)
            .await?;
            version
        } else {
            self.store_version(&fingerprint, ts).await?
        };
        if session.versions.len() >= 4096 {
            session.versions.clear();
        }
        session.versions.insert(fingerprint, version);
        Ok(forced.unwrap_or(version))
    }
    async fn schema(
        &self,
        table: Option<&Table>,
        db: &str,
        name: &str,
        ts: u64,
        kind: u64,
        query: &str,
    ) -> Result<()> {
        if self.spec.uri.starts_with("noop://") || self.spec.use_table_id_as_path && table.is_none()
        {
            return Ok(());
        }
        let schema =
            schema::Schema::new(table, db, name, ts, kind, query, self.spec.output_column_id)?;
        if self.spec.use_table_id_as_path {
            let table = table.context("table ID path requires a physical table")?;
            ensure!(
                !table.physical.is_empty(),
                "storage DDL missing physical table ID"
            );
            let bytes = schema::pretty(&schema)?;
            for &id in &table.physical {
                ensure!(id > 0, "storage DDL missing physical table ID");
                self.immutable(&schema.path_at(Some(id))?, bytes.clone(), query.is_empty())
                    .await?;
            }
            return Ok(());
        }
        self.immutable(&schema.path()?, schema::pretty(&schema)?, query.is_empty())
            .await
    }
    pub async fn register(&self, table: &Table) -> Result<()> {
        schema::component(table.target_db())?;
        schema::component(table.target_name())
    }
    fn directory(
        &self,
        table: &Table,
        version: u64,
        partition: Option<i64>,
        ts: u64,
    ) -> Result<String> {
        let mut dir = if self.spec.use_table_id_as_path {
            ensure!(
                table.partition.is_none() || partition.is_some(),
                "missing physical partition ID"
            );
            format!("{}/{version}", partition.unwrap_or(table.id))
        } else {
            format!("{}/{}/{version}", table.target_db(), table.target_name())
        };
        if !self.spec.use_table_id_as_path && self.spec.partition_separator {
            if let Some(id) = partition {
                dir += &format!("/{id}");
            }
        }
        let pattern = match self.spec.date_separator.as_str() {
            "year" => "%Y",
            "month" => "%Y-%m",
            "day" => "%Y-%m-%d",
            _ => return Ok(dir),
        };
        let time = chrono::DateTime::from_timestamp_millis(i64::try_from(ts >> 18)?)
            .context("storage timestamp outside date range")?;
        dir += &format!("/{}", time.format(pattern));
        Ok(dir)
    }
    async fn file(&self, session: &mut Session, dir: &str, bytes: Vec<u8>) -> Result<()> {
        if self.spec.uri.starts_with("noop://") {
            return Ok(());
        }
        if session.indices.len() >= 4096 && !session.indices.contains_key(dir) {
            session.rotate();
        }
        let previous = session.indices.get(dir).cloned();
        let next = previous
            .as_ref()
            .map(|v| v.0)
            .unwrap_or(0)
            .checked_add(1)
            .context("storage file index exhausted")?;
        let name = format!(
            "CDC_{}_{next:0width$}.{}",
            session.id,
            self.spec.extension(),
            width = self.spec.file_index_width
        );
        self.immutable(&format!("{dir}/{name}"), bytes, false)
            .await?;
        let index = format!("{dir}/meta/CDC_{}.index", session.id);
        let bytes = format!("{name}\n").into_bytes();
        let mode = previous
            .map(|v| PutMode::Update(v.1))
            .unwrap_or(PutMode::Create);
        let version = match self.put(&index, bytes.clone(), mode).await {
            Ok(version) => version,
            Err(error) if conflict(&error) => {
                // An accepted request may lose its response and be retried by
                // the SDK with the old condition. Accept only this exact index.
                let (actual, version) = self
                    .get(&index, 1024)
                    .await?
                    .context("storage index disappeared")?;
                ensure!(
                    actual == bytes,
                    "storage index changed outside this writer session"
                );
                version
            }
            Err(error) => return Err(error),
        };
        session.indices.insert(dir.into(), (next, version));
        Ok(())
    }
    async fn flush_directory(&self, session: &mut Session, dir: &str) -> Result<()> {
        if let Some(bytes) = session.pending.remove(dir) {
            session.pending_bytes -= bytes.len();
            self.file(session, dir, bytes).await?;
        }
        Ok(())
    }
    async fn flush_pending(&self, session: &mut Session) -> Result<()> {
        while let Some(dir) = session.pending.keys().next().cloned() {
            if let Err(error) = self.flush_directory(session, &dir).await {
                session.discard();
                return Err(error);
            }
        }
        Ok(())
    }
    pub(crate) fn window(&self) -> Window {
        Window::new(
            Duration::from_millis(self.spec.flush_interval_ms),
            self.spec.file_size,
        )
    }
    async fn messages(&self, table: &Table, rows: Vec<(u64, Option<i64>, Vec<u8>)>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        self.register(table).await?;
        let header = if self.spec.protocol == Protocol::Csv {
            self.spec
                .csv
                .header_selected(table, &self.spec.terminator, self.selector(table))?
        } else {
            Vec::new()
        };
        let mut session = self.session.lock().await;
        let result = async {
            let version = self.version(&mut session, table, None).await?;
            self.schema(
                Some(table),
                table.target_db(),
                table.target_name(),
                version,
                0,
                "",
            )
            .await?;
            for (ts, partition, bytes) in rows {
                if self.spec.protocol == Protocol::Csv && bytes.len() > self.spec.max_message_bytes
                {
                    return Err(Fatal("CSV row exceeds storage max-message-bytes".into()).into());
                }
                let dir = self.directory(table, version, partition, ts)?;
                let previous = session.pending.get(&dir).map_or(0, Vec::len);
                if previous > 0 && previous.saturating_add(bytes.len()) > self.spec.file_size {
                    self.flush_directory(&mut session, &dir).await?;
                }
                // Bound aggregate memory across tables/partitions. A single
                // oversized row retains the existing max-message-bytes bound.
                let added = bytes
                    .len()
                    .saturating_add(if session.pending.contains_key(&dir) {
                        0
                    } else {
                        header.len()
                    });
                if session.pending_bytes.saturating_add(added) > 64 << 20
                    || session.pending.len() == 4096 && !session.pending.contains_key(&dir)
                {
                    self.flush_pending(&mut session).await?;
                }
                if !session.pending.contains_key(&dir) {
                    session.pending.insert(dir.clone(), header.clone());
                    session.pending_bytes += header.len();
                }
                session.pending_bytes += bytes.len();
                session.pending.get_mut(&dir).unwrap().extend(bytes);
                if session.pending[&dir].len() >= self.spec.file_size {
                    self.flush_directory(&mut session, &dir).await?;
                }
            }
            Ok(())
        }
        .await;
        if result.is_err() {
            session.discard();
        }
        result
    }
    #[cfg(test)]
    fn encode(
        &self,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
    ) -> Result<Vec<u8>> {
        self.encode_with_key(table, ts, after, before, None)
    }
    fn encode_with_key(
        &self,
        table: &Table,
        ts: u64,
        after: Option<&[Value]>,
        before: Option<&[Value]>,
        row_key: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        match self.spec.protocol {
            Protocol::Csv => self.spec.csv.row_selected(
                table,
                ts,
                after,
                before,
                &self.spec.terminator,
                self.selector(table),
            ),
            Protocol::CanalJson => {
                let mut bytes = canal::row_selected_with_key(
                    table,
                    ts,
                    canal::txn::Row {
                        after,
                        before,
                        row_key,
                    },
                    &self.spec.canal,
                    self.spec.max_message_bytes,
                    self.selector(table),
                )?
                .value;
                bytes.extend(self.spec.terminator.as_bytes());
                Ok(bytes)
            }
        }
    }
    fn delivery_checkpoint(&self) -> u64 {
        match &self.group {
            Some(group) => group.delivered.load(Ordering::Acquire),
            None => self.published.load(Ordering::Acquire),
        }
    }

    pub async fn rows(&self, table: &Table, rows: &[Row]) -> Result<()> {
        let mut messages = Vec::new();
        let mut encoder = (self.spec.protocol == Protocol::CanalJson).then(|| {
            canal::txn::Encoder::new(
                &self.spec.canal,
                &self.spec.terminator,
                self.spec.max_message_bytes,
            )
        });
        let mut transaction = None;
        for row in rows {
            if row.commit_ts <= self.delivery_checkpoint() {
                continue;
            }
            let before = if row.old_value.is_empty() {
                None
            } else {
                Some(table.wire_values(&row.key, &row.old_value)?)
            };
            let after = if row.op_type == 2 {
                None
            } else {
                ensure!(row.op_type == 1, "unknown row operation");
                Some(table.wire_values(&row.key, &row.value)?)
            };
            if before == after {
                continue;
            }
            let partition = if table.partition.is_some() {
                ensure!(row.key.len() >= 9, "missing physical table ID");
                Some((u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64)
            } else {
                None
            };
            if self.spec.protocol == Protocol::CanalJson {
                let encoder = encoder.as_mut().unwrap();
                let identity = (row.commit_ts, partition);
                if transaction != Some(identity) {
                    if let Some(message) = encoder.build() {
                        let (ts, physical) = transaction.unwrap();
                        messages.push((ts, physical, message.value));
                    }
                    transaction = Some(identity);
                }
                let event = canal::txn::Row {
                    after: after.as_deref(),
                    before: before.as_deref(),
                    row_key: Some(&row.key),
                };
                encoder.append_selected_row(table, row.commit_ts, event, self.selector(table))?;
            } else {
                messages.push((
                    row.commit_ts,
                    partition,
                    self.encode_with_key(
                        table,
                        row.commit_ts,
                        after.as_deref(),
                        before.as_deref(),
                        Some(&row.key),
                    )?,
                ));
            }
        }
        if let Some(message) = encoder.as_mut().and_then(canal::txn::Encoder::build) {
            let (ts, partition) = transaction.unwrap();
            messages.push((ts, partition, message.value));
        }
        self.messages(table, messages).await
    }
    pub(crate) fn snapshot_row_keys(&self) -> bool {
        self.spec.protocol == Protocol::CanalJson
            && self.spec.canal.enable_tidb_extension
            && self.spec.canal.output_row_key
    }
    pub(crate) async fn flush_rows(&self) -> Result<()> {
        let mut session = self.session.lock().await;
        let result = self.flush_pending(&mut session).await;
        if result.is_err() {
            session.discard();
        }
        result
    }
    #[cfg(test)]
    async fn snapshot_rows(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[Vec<Value>],
    ) -> Result<()> {
        let rows = rows
            .iter()
            .map(|values| crate::mq::SnapshotRow {
                values,
                row_key: None,
            })
            .collect::<Vec<_>>();
        self.snapshot_batch(table, ts, partition, &rows).await
    }
    pub(crate) async fn snapshot_batch(
        &self,
        table: &Table,
        ts: u64,
        partition: Option<i64>,
        rows: &[crate::mq::SnapshotRow<'_>],
    ) -> Result<()> {
        if ts <= self.delivery_checkpoint() {
            return Ok(());
        }
        if self.spec.protocol == Protocol::CanalJson {
            let mut encoder = canal::txn::Encoder::new(
                &self.spec.canal,
                &self.spec.terminator,
                self.spec.max_message_bytes,
            );
            for row in rows {
                encoder.append_selected_row(
                    table,
                    ts,
                    canal::txn::Row {
                        after: Some(row.values),
                        before: None,
                        row_key: row.row_key,
                    },
                    self.selector(table),
                )?;
            }
            return self
                .messages(
                    table,
                    encoder
                        .build()
                        .map(|message| (ts, partition, message.value))
                        .into_iter()
                        .collect(),
                )
                .await;
        }
        self.messages(
            table,
            rows.iter()
                .map(|row| {
                    Ok((
                        ts,
                        partition,
                        self.encode_with_key(table, ts, Some(row.values), None, row.row_key)?,
                    ))
                })
                .collect::<Result<_>>()?,
        )
        .await
    }
    /// Track source schema barriers even when their DDL is filtered from output.
    pub(crate) async fn observe_schema(&self, table: &Table, ts: u64) -> Result<()> {
        if table.id != 0 {
            self.version(&mut *self.session.lock().await, table, Some(ts))
                .await?;
        }
        Ok(())
    }
    pub async fn ddl(
        &self,
        names: &[(String, String)],
        tables: &[&Table],
        ts: u64,
        kind: u64,
        query: &str,
    ) -> Result<()> {
        let mut session = self.session.lock().await;
        self.flush_pending(&mut session).await?;
        if ts <= self.delivery_checkpoint() {
            for table in tables.iter().filter(|t| t.id != 0) {
                self.version(&mut session, table, Some(ts)).await?;
            }
            return Ok(());
        }
        if crate::schema_ddl::is_schema_kind(kind) {
            let db = &names.first().context("database DDL has no schema")?.0;
            return self.schema(None, db, "", ts, kind, query).await;
        }
        if matches!(kind, 21 | 24) || (matches!(kind, 14 | 47) && tables.is_empty()) {
            let (db, name) = names.last().context("view DDL has no name")?;
            return self.schema(None, db, name, ts, kind, query).await;
        }
        // Atomic multi-table RENAME is executed from one schema file only.
        // Other table schemas at that barrier carry structure with no query.
        for (i, table) in tables.iter().enumerate() {
            if table.id != 0 {
                self.version(&mut session, table, Some(ts)).await?;
            }
            self.schema(
                Some(table),
                table.target_db(),
                table.target_name(),
                ts,
                if i == 0 { kind } else { 0 },
                if i == 0 { query } else { "" },
            )
            .await?;
        }
        ensure!(!tables.is_empty(), "storage DDL requires table metadata");
        Ok(())
    }
    /// Explicit checkpoint override after the old worker has stopped. The
    /// token and public watermark change in one conditional object write.
    pub(crate) async fn reset_checkpoint(&self, ts: u64, token: &str) -> Result<()> {
        if let Some(group) = &self.group {
            self.update_group(group, |state| {
                state.begin_reset(&self.feed, &group.token, ts, token)
            })
            .await?;
        }
        self.write_reset_checkpoint(ts, token).await?;
        if let Some(group) = &self.group {
            self.update_group(group, |state| state.finish_reset(token))
                .await?;
            group.delivered.store(ts, Ordering::Release);
        }
        Ok(())
    }

    async fn write_reset_checkpoint(&self, ts: u64, token: &str) -> Result<()> {
        for _ in 0..16 {
            let old = self.get("metadata", 1 << 20).await?;
            let mode = if let Some((bytes, version)) = old {
                let value: Value = serde_json::from_slice(&bytes)?;
                if value["_ticdc_rs_resume_token"].as_str() == Some(token) {
                    return Ok(());
                }
                PutMode::Update(version)
            } else {
                PutMode::Create
            };
            let value = json!({"checkpoint-ts":ts,"_ticdc_rs_resume_token":token});
            match self
                .put("metadata", serde_json::to_vec(&value)?, mode)
                .await
            {
                Ok(_) => {
                    self.published.store(ts, Ordering::Release);
                    return Ok(());
                }
                Err(error) if conflict(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(Unavailable("checkpoint reset CAS contention".into()).into())
    }
    pub async fn resolved(&self, ts: u64) -> Result<()> {
        let mut session = self.session.lock().await;
        self.flush_pending(&mut session).await?;
        let (ts, resume_token) = match &self.group {
            Some(group) => {
                let offered = self
                    .update_group(group, |state| state.offer(&self.feed, &group.token, ts))
                    .await?;
                group.delivered.fetch_max(ts, Ordering::AcqRel);
                offered
            }
            None => (ts, None),
        };
        for _ in 0..16 {
            let mut next = json!({"checkpoint-ts":ts});
            let old = self.get("metadata", 1 << 20).await?;
            let mode = if let Some((bytes, version)) = old {
                let value: Value = serde_json::from_slice(&bytes)?;
                if self.group.is_some()
                    && value["_ticdc_rs_resume_token"].as_str() != resume_token.as_deref()
                {
                    return Err(Unavailable(
                        "storage group checkpoint changed during publication".into(),
                    )
                    .into());
                }
                let published = value["checkpoint-ts"]
                    .as_u64()
                    .context("invalid storage metadata checkpoint")?;
                if published >= ts {
                    self.published.fetch_max(published, Ordering::AcqRel);
                    return Ok(());
                }
                if let Some(token) = value.get("_ticdc_rs_resume_token") {
                    next["_ticdc_rs_resume_token"] = token.clone();
                }
                PutMode::Update(version)
            } else {
                ensure!(
                    resume_token.is_none(),
                    "storage group checkpoint disappeared"
                );
                PutMode::Create
            };
            match self.put("metadata", serde_json::to_vec(&next)?, mode).await {
                Ok(_) => {
                    self.published.fetch_max(ts, Ordering::AcqRel);
                    return Ok(());
                }
                Err(error) if conflict(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(Unavailable("metadata CAS contention".into()).into())
    }
}
fn conflict(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<object_store::Error>()
        .is_some_and(|e| {
            matches!(
                e,
                object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. }
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_cloud_options_preserve_backend_credentials_and_object_acl() {
        let azure = Spec::native(
            "azblob://bucket/dir?account-name=feed&account-key=a+b%2Bc%3D",
            &json!({}),
        )
        .unwrap();
        let gcs = Spec::native(
            "gs://bucket/dir?endpoint=https://example.org/storage/v1/&predefined-acl=private",
            &json!({}),
        )
        .unwrap();
        assert!(azure.uri.contains("account-key=a%2Bb%2Bc%3D"));
        assert!(gcs.uri.contains("predefined-acl=private"));
        assert!(Spec::parse("gs://bucket/dir?predefined-acl=invalid").is_err());
    }

    #[test]
    fn native_minio_http_is_scoped_to_loopback_path_style() {
        let uri = "s3://bucket/dir?endpoint=http://127.0.0.1:9000/";
        assert!(Spec::parse(uri).is_err());
        for host in ["127.0.0.1", "[::1]"] {
            let spec = Spec::native(&uri.replace("127.0.0.1", host), &json!({})).unwrap();
            assert!(spec.uri.contains("allow-http=true"));
        }
        for invalid in [
            format!("{uri}&allow-http=false"),
            format!("{uri}&force-path-style=false"),
            uri.replace("127.0.0.1", "192.0.2.1"),
            uri.replace("127.0.0.1", "localhost.example.org"),
        ] {
            assert!(Spec::native(&invalid, &json!({})).is_err(), "{invalid}");
        }
    }
    #[tokio::test]
    async fn native_storage_uses_the_br_provider_and_storage_class() {
        let uri = "s3://bucket/log?provider=minio&access-key=id&secret-access-key=a+b%2Bc&session-token=t+1&storage-class=STANDARD&protocol=csv";
        let spec = Spec::native(uri, &json!({})).unwrap();
        let url = reqwest::Url::parse(&spec.uri).unwrap();
        let options: BTreeMap<_, _> = url.query_pairs().collect();
        assert_eq!(options["secret-access-key"], "a+b+c");
        assert_eq!(options["session-token"], "t+1");
        let (builder, prefix, attrs) = crate::s3::builder(&spec.uri).await.unwrap();
        assert_eq!(prefix, "log");
        assert_eq!(
            attrs
                .get(&object_store::Attribute::StorageClass)
                .unwrap()
                .as_ref(),
            "STANDARD"
        );
        assert!(builder.build().is_ok());
        assert!(Spec::native("s3://bucket/log?access-key=missing", &json!({})).is_err());
        assert!(Spec::native("s3://bucket/log?sse-kms-key-id=missing", &json!({})).is_err());
    }
    #[tokio::test]
    #[ignore = "requires a writable, disposable TEST_CLOUD_URI prefix"]
    async fn cloud_csv_restart_preserves_files_index_and_checkpoint() -> Result<()> {
        let base = std::env::var("TEST_CLOUD_URI")?;
        ensure!(
            base.starts_with("s3://") || cloud(&base),
            "expected S3, GCS or Azure"
        );
        let mut uri = reqwest::Url::parse(&base)?;
        ensure!(
            uri.host_str().is_some() && !uri.path().trim_matches('/').is_empty(),
            "use a dedicated test prefix, not a bucket root"
        );
        let id = uuid::Uuid::new_v4().simple().to_string();
        uri.path_segments_mut().unwrap().pop_if_empty().push(&id);
        eprintln!("Testing {} in child directory {id}", uri.scheme());
        let spec = Spec::native(uri.as_str(), &json!({}))?;
        ensure!(matches!(spec.protocol, Protocol::Csv), "requires CSV");
        let dir = "db/events/1";
        let mut history = BTreeMap::new();
        for stage in 0..2 {
            // Each open creates a new client and checks both create-if-absent
            // and stale version rejection against the configured service.
            let start = 10 + stage * 2;
            let sink = Storage::open_pd(spec.clone(), "cloud-test", &id, start, false).await?;
            assert_eq!(
                sink.public_watermark().await?.map(|v| v.0),
                (stage != 0).then_some(start)
            );
            let mut session = Session::new();
            let index = format!("{dir}/meta/CDC_{}.index", session.id);
            for ts in start + 1..=start + 2 {
                let body = format!("I,db,events,{ts}\r\n").into_bytes();
                sink.file(&mut session, dir, body.clone()).await?;
                sink.resolved(ts).await?;
                let (file, _) = sink.get(&index, 1024).await?.context("missing CSV index")?;
                let path = format!("{dir}/{}", std::str::from_utf8(&file)?.trim_end());
                assert!(history.insert(path, body).is_none());
                history.insert(index.clone(), file);
            }
            sink.resolved(start).await?;
            assert_eq!(sink.public_watermark().await?.map(|v| v.0), Some(start + 2));
            for (name, expected) in &history {
                let (bytes, _) = sink.get(name, 1024).await?.context("missing CSV history")?;
                assert_eq!(&bytes, expected);
            }
        }
        assert_eq!(history.len(), 6);
        assert!(Storage::open_pd(spec.clone(), "other", "other", 14, false)
            .await
            .is_err());
        let sink = Storage::open_pd(spec, "cloud-test", &id, 14, false).await?;
        assert_eq!(sink.public_watermark().await?.map(|v| v.0), Some(14));
        // Delete only the exact objects written by this run.
        let Backend::Object(store) = &sink.store else {
            unreachable!()
        };
        for key in history
            .keys()
            .map(String::as_str)
            .chain(["metadata", Storage::OWNER])
        {
            store.delete(&sink.path(key)).await?;
        }
        Ok(())
    }

    fn memory() -> Storage {
        Storage {
            selectors: None,
            spec: Spec::parse("s3://test/data?protocol=canal-json").unwrap(),
            feed: "test".into(),
            prefix: "data".into(),
            attributes: Default::default(),
            store: Backend::Object(Arc::new(object_store::memory::InMemory::new())),
            registry: Some(
                MySqlPoolOptions::new()
                    .connect_lazy("mysql://root@127.0.0.1:1/unused")
                    .unwrap(),
            ),
            session: Mutex::new(Session::new()),
            published: Arc::new(AtomicU64::new(0)),
            group: None,
            _cleanup: None,
        }
    }
    #[tokio::test]
    async fn storage_selectors_project_canal_data_and_csv_headers_and_values() {
        use base64::Engine;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let original = &fixture["original_wire_input"];
        let table = Table::from_value(&original["table_info"], "test", "t").unwrap();
        let decode = |v: &Value| {
            base64::engine::general_purpose::STANDARD
                .decode(v.as_str().unwrap())
                .unwrap()
        };
        let values = table
            .wire_values(
                &decode(&original["row_key"]),
                &decode(&original["after"]["row_v2"]),
            )
            .unwrap();
        let mut sink = memory();
        let config = serde_json::json!({"sink":{"column_selectors":[
            {"matcher":["*.*"],"columns":["id"]},
            {"matcher":["*.*"],"columns":["*"]}
        ]}});
        sink.spec = Spec::native("file:///tmp/test?protocol=canal-json", &config).unwrap();
        sink.selectors = Some(
            sink.spec
                .column_selectors
                .as_ref()
                .unwrap()
                .compile(None)
                .unwrap(),
        );
        let encoded = sink.encode(&table, 123, Some(&values), None).unwrap();
        let event: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(event["data"][0].as_object().unwrap().len(), 1);
        assert!(event["data"][0].get("id").is_some());

        sink.spec.protocol = Protocol::Csv;
        sink.spec.csv.output_field_header = true;
        sink.spec.csv.output_old_value = true;
        let header = sink
            .spec
            .csv
            .header_selected(&table, "\n", sink.selector(&table))
            .unwrap();
        assert!(header.ends_with(b"ticdc-meta$is-update,id\n"));
        let bytes = sink
            .encode(&table, 123, Some(&values), Some(&values))
            .unwrap();
        let csv = String::from_utf8(bytes).unwrap();
        assert_eq!(csv.lines().count(), 2);
        for row in csv.lines() {
            assert_eq!(row.split(',').count(), 5, "{row}");
        }
    }
    #[tokio::test]
    async fn canal_storage_encoder_keeps_source_rowkey_distinct_from_snapshot_absence() {
        let mut sink = memory();
        sink.spec.canal.output_row_key = true;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let original = &fixture["original_wire_input"];
        let table = Table::from_value(&original["table_info"], "test", "t").unwrap();
        use base64::Engine;
        let key = base64::engine::general_purpose::STANDARD
            .decode(original["row_key"].as_str().unwrap())
            .unwrap();
        let value = base64::engine::general_purpose::STANDARD
            .decode(original["after"]["row_v2"].as_str().unwrap())
            .unwrap();
        let values = table.wire_values(&key, &value).unwrap();
        let ts = original["commit_ts"].as_u64().unwrap();
        for (key, expected) in [
            (Some(key.as_slice()), original["row_key"].clone()),
            (None, Value::Null),
        ] {
            let encoded = sink
                .encode_with_key(&table, ts, Some(&values), None, key)
                .unwrap();
            assert!(encoded.ends_with(sink.spec.terminator.as_bytes()));
            let packet: Value = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(packet["_tidb"]["rowkey"], expected);
            assert_eq!(packet["_tidb"]["commitTs"], original["commit_ts"]);
        }
    }
    #[tokio::test]
    async fn physical_snapshot_records_keep_key_value_pairs_through_the_shared_sink() {
        let mut storage = memory();
        storage.spec.canal.output_row_key = true;
        storage.spec.date_separator = "none".into();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let input = &fixture["original_wire_input"];
        let table = Table::from_value(&input["table_info"], "test", "t").unwrap();
        let ts = input["commit_ts"].as_u64().unwrap();
        storage
            .session
            .lock()
            .await
            .versions
            .insert(schema_identity(&table).unwrap(), 1);
        use base64::Engine;
        let mut key = base64::engine::general_purpose::STANDARD
            .decode(input["row_key"].as_str().unwrap())
            .unwrap();
        let base = input["after"]["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["value"].clone())
            .collect::<Vec<_>>();
        let mut records = vec![];
        for id in [1u64, 2] {
            let offset = key.len() - 8;
            key[offset..].copy_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            let mut values = base.clone();
            values[0] = json!(id);
            records.push(crate::mq::SnapshotRecord {
                values,
                row_key: key.clone(),
            });
        }
        let storage = Arc::new(storage);
        let sink: Arc<crate::mq::Sink> = storage.clone();
        assert!(sink.snapshot_row_keys());
        sink.snapshot_records(&table, ts, None, &records)
            .await
            .unwrap();
        let session = storage.session.lock().await;
        let bytes = session
            .pending
            .values()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let packets = bytes
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(packets.len(), 2);
        for (packet, record) in packets.iter().zip(&records) {
            assert_eq!(
                packet["_tidb"]["rowkey"],
                base64::engine::general_purpose::STANDARD.encode(&record.row_key)
            );
            assert_eq!(packet["data"][0]["id"], record.values[0].to_string());
            assert_eq!(packet["_tidb"]["commitTs"], json!(ts));
        }
        drop(session);
        sink.flush_rows().await.unwrap();
        assert!(storage.session.lock().await.pending.is_empty());
        assert_eq!(storage.delivery_checkpoint(), 0);
        // Flushing a batch must not acknowledge the whole snapshot TSO: a
        // following batch at the same TSO still has to reach durable files.
        sink.snapshot_records(&table, ts, None, &records[..1])
            .await
            .unwrap();
        assert!(!storage.session.lock().await.pending.is_empty());
        sink.flush_rows().await.unwrap();
        let Backend::Object(store) = &storage.store else {
            unreachable!()
        };
        use tokio_stream::StreamExt;
        let mut objects = store.list(None);
        let mut durable = vec![];
        while let Some(object) = objects.next().await {
            let object = object.unwrap();
            if !object.location.as_ref().ends_with(".json") {
                continue;
            }
            let bytes = store
                .get(&object.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
                if let Ok(value) = serde_json::from_slice::<Value>(line) {
                    if value["data"].is_array() {
                        durable.push(value);
                    }
                }
            }
        }
        assert_eq!(durable.len(), 3);
        assert_eq!(storage.delivery_checkpoint(), 0);
    }
    #[test]
    fn storage_options_preserve_only_backend_settings_in_the_uri() {
        let spec=Spec::parse("s3://bucket/prefix?protocol=csv&include-commit-ts=true&binary-encoding-method=hex&endpoint=http%3A%2F%2F127.0.0.1%3A9000&allow-http=true&region=us-east-1").unwrap();
        assert!(spec.csv.include_commit_ts);
        assert_eq!(spec.csv.binary_encoding_method, "hex");
        assert!(!spec.uri.contains("protocol") && !spec.uri.contains("include-commit-ts"));
        assert_eq!(
            serde_json::from_str::<Spec>(&serde_json::to_string(&spec).unwrap()).unwrap(),
            spec
        );
        for uri in [
            "s3://bucket/",
            "s3://bucket/x?access-key=secret",
            "s3://bucket/x?protocol=open-protocol",
            "s3://bucket/x?file-size=1",
            "s3://bucket/x?protocol=canal-json&include-commit-ts=true",
            "s3://bucket/x?protocol=canal-json&enable-tidb-extension=false",
            "s3://bucket/x?file-size=1024&file-size=2048",
        ] {
            assert!(Spec::parse(uri).is_err(), "{uri}");
        }
    }
    #[tokio::test]
    async fn native_storage_projection_consumes_csv_config_and_preserves_uri_precedence() {
        let uri = "file:///tmp/native-storage?flush-interval=20s&delimiter=%7C";
        let request = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":"csv","terminator":"\n","date_separator":"none","csv":{"include_commit_ts":true,"delimiter":";"},"cloud_storage_config":{"flush_interval":"10s","file_size":2048}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let spec = Spec::native(uri, &prepared.replica).unwrap();
        assert_eq!(spec.protocol, Protocol::Csv);
        assert_eq!(spec.csv.delimiter, "|");
        assert!(spec.csv.include_commit_ts);
        assert_eq!(spec.terminator, "\n");
        assert_eq!(spec.date_separator, "none");
        assert_eq!(spec.file_size, 2048);
        assert_eq!(spec.flush_interval_ms, 20000);
        assert_eq!(spec.uri, "file:///tmp/native-storage");
        let old = serde_json::to_value(Spec::parse("s3://test/data").unwrap()).unwrap();
        assert!(old.get("flush_interval_ms").is_none());
        assert!(old.get("cleanup").is_none());
        let mut configured = prepared.replica.clone();
        configured["sink"]["cloud_storage_config"]["file_expiration_days"] = json!(1);
        configured["sink"]["cloud_storage_config"]["file_cleanup_cron_spec"] = json!("@every 1ms");
        crate::native_create::runtime_guard(&configured, uri)
            .await
            .unwrap();
        let policy = Spec::native(uri, &configured).unwrap().cleanup.unwrap();
        assert_eq!(policy.file_expiration_days, 1);
        assert_eq!(policy.file_cleanup_cron_spec, "@every 1ms");
        let mut unsupported = prepared.replica.clone();
        unsupported["sink"]["cloud_storage_config"]["use_table_id_as_path"] = json!(true);
        crate::native_create::runtime_guard(&unsupported, uri)
            .await
            .unwrap();
        assert!(
            Spec::native(uri, &unsupported)
                .unwrap()
                .use_table_id_as_path
        );
        unsupported = prepared.replica;
        unsupported["sink"]["csv"]["output_field_header"] = json!(true);
        crate::native_create::runtime_guard(&unsupported, uri)
            .await
            .unwrap();
        assert!(
            Spec::native(uri, &unsupported)
                .unwrap()
                .csv
                .output_field_header
        );
    }
    #[test]
    fn transient_http_causes_survive_error_wrapping_but_auth_does_not_retry() {
        let error = anyhow::Error::new(HttpError::new(
            HttpErrorKind::Timeout,
            std::io::Error::from(std::io::ErrorKind::TimedOut),
        ))
        .context("object SDK request");
        assert!(unavailable(&classify(error)));
        let error = anyhow::Error::new(object_store::Error::PermissionDenied {
            path: "x".into(),
            source: Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        });
        let error = classify(error);
        assert!(error.is::<Fatal>() && !unavailable(&error));
    }
    #[tokio::test]
    async fn metadata_cas_preserves_ahead_publication_and_rejects_stale_writes() {
        let sink = memory();
        sink.probe().await.unwrap();
        sink.resolved(10).await.unwrap();
        let (_, old) = sink.get("metadata", 1024).await.unwrap().unwrap();
        sink.resolved(20).await.unwrap();
        sink.resolved(9).await.unwrap();
        let error = sink
            .put(
                "metadata",
                br#"{"checkpoint-ts":8}"#.to_vec(),
                PutMode::Update(old),
            )
            .await
            .unwrap_err();
        assert!(conflict(&error));
        let (bytes, _) = sink.get("metadata", 1024).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["checkpoint-ts"],
            20
        );
    }
    #[tokio::test]
    async fn explicit_reset_is_token_idempotent_and_reopens_the_skipped_interval() {
        let sink = memory();
        sink.resolved(100).await.unwrap();
        sink.reset_checkpoint(10, "first").await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 10);
        let (bytes, version) = sink.get("metadata", 1024).await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["checkpoint-ts"], 10);
        assert_eq!(value["_ticdc_rs_resume_token"], "first");
        sink.reset_checkpoint(10, "first").await.unwrap();
        let (_, same) = sink.get("metadata", 1024).await.unwrap().unwrap();
        assert_eq!(version, same);
        sink.resolved(50).await.unwrap();
        sink.resolved(9).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 50);
        sink.reset_checkpoint(10, "first").await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 50);
        sink.reset_checkpoint(5, "second").await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 5);
    }
    #[tokio::test]
    async fn confirmed_publication_skips_old_rows_without_masking_new_decode_errors() {
        let sink = memory();
        sink.resolved(10).await.unwrap();
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/decimal-rows.json"))
                .unwrap();
        let table = Table::from_value(&fixture["table_info"], "db", "table").unwrap();
        // These bytes cannot decode. A confirmed replay must not encode again;
        // an unconfirmed transaction must still validate its source row.
        let mut row = Row {
            commit_ts: 9,
            op_type: 1,
            value: vec![1, 2, 3],
            ..Default::default()
        };
        sink.rows(&table, &[row.clone()]).await.unwrap();
        sink.snapshot_rows(&table, 9, None, &[vec![]])
            .await
            .unwrap();
        row.commit_ts = 11;
        assert!(sink.rows(&table, &[row]).await.is_err());
        assert_eq!(sink.published.load(Ordering::Acquire), 10);
    }
    #[tokio::test]
    async fn abandoned_dispatcher_indices_never_overwrite_a_later_session() {
        let sink = memory();
        let mut session = Session::new();
        let first = session.id.clone();
        sink.file(&mut session, "db/table/10", b"first".to_vec())
            .await
            .unwrap();
        session.rotate();
        let second = session.id.clone();
        assert_ne!(first, second);
        sink.file(&mut session, "db/table/10", b"replay".to_vec())
            .await
            .unwrap();
        for (id, expected) in [(first, b"first".to_vec()), (second, b"replay".to_vec())] {
            let path = format!("db/table/10/CDC_{id}_{:020}.json", 1);
            assert_eq!(sink.get(&path, 1024).await.unwrap().unwrap().0, expected);
            let (bytes, _) = sink
                .get(&format!("db/table/10/meta/CDC_{id}.index"), 1024)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                String::from_utf8(bytes).unwrap(),
                format!("CDC_{id}_{:020}.json\n", 1)
            );
        }
    }
    #[tokio::test]
    async fn stale_successful_retry_cannot_regress_an_index_within_one_session() {
        let sink = memory();
        let mut session = Session::new();
        sink.file(&mut session, "db/table/10", b"one".to_vec())
            .await
            .unwrap();
        let index = format!("db/table/10/meta/CDC_{}.index", session.id);
        let (_, old) = sink.get(&index, 1024).await.unwrap().unwrap();
        sink.file(&mut session, "db/table/10", b"two".to_vec())
            .await
            .unwrap();
        sink.file(&mut session, "db/table/10", b"three".to_vec())
            .await
            .unwrap();
        let late = format!("CDC_{}_{:020}.json\n", session.id, 2).into_bytes();
        assert!(conflict(
            &sink
                .put(&index, late, PutMode::Update(old))
                .await
                .unwrap_err()
        ));
        let (current, _) = sink.get(&index, 1024).await.unwrap().unwrap();
        assert!(String::from_utf8(current)
            .unwrap()
            .ends_with("00000000000000000003.json\n"));
    }
    fn buffered_table(sink: &Storage) -> Table {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/decimal-rows.json"))
                .unwrap();
        let table = Table::from_value(&fixture["table_info"], "db", "table").unwrap();
        // Isolate file publication from the SQL schema-version registry.
        sink.session
            .try_lock()
            .unwrap()
            .versions
            .insert(hash(table.fingerprint.as_bytes()), 123);
        table
    }
    async fn objects(sink: &Storage, suffix: &str) -> Vec<(String, Vec<u8>)> {
        use tokio_stream::StreamExt;
        let Backend::Object(store) = &sink.store else {
            unreachable!()
        };
        let all = store.list(None).collect::<Vec<_>>().await;
        let mut result = Vec::new();
        for item in all {
            let path = item.unwrap().location;
            if path.as_ref().ends_with(suffix) {
                result.push((
                    path.to_string(),
                    store
                        .get(&path)
                        .await
                        .unwrap()
                        .bytes()
                        .await
                        .unwrap()
                        .to_vec(),
                ));
            }
        }
        result.sort();
        result
    }
    #[tokio::test]
    async fn filtered_delivery_reuses_the_published_storage_schema_version() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        let table = buffered_table(&sink);
        let identity = schema_identity(&table).unwrap();
        for (deferred, filtered) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut delivered = table.clone();
            delivered.delivery(deferred, filtered).unwrap();
            assert_eq!(schema_identity(&delivered).unwrap(), identity);
            tokio::time::timeout(
                Duration::from_secs(1),
                sink.messages(&delivered, vec![(200, None, b"row\n".to_vec())]),
            )
            .await
            .expect("delivery policy must reuse the known schema without a registry connection")
            .unwrap();
        }
        sink.resolved(200).await.unwrap();
        let data = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(path, _)| !path.contains("/meta/"))
            .collect::<Vec<_>>();
        assert_eq!(data.len(), 1);
        assert!(data[0].0.contains("/db/table/123/"));
        assert_eq!(data[0].1, b"row\nrow\nrow\nrow\n");
        let mut changed: Value = serde_json::from_str(&table.fingerprint).unwrap();
        changed["update_timestamp"] = json!(124);
        let changed = Table::from_value(&changed, "db", "table").unwrap();
        assert_ne!(schema_identity(&changed).unwrap(), identity);
    }

    #[tokio::test]
    #[ignore = "requires disposable STORAGE_VERSION_TEST_TARGET"]
    async fn real_storage_schema_versions_preserve_legacy_policy_aliases() -> Result<()> {
        let target = std::env::var("STORAGE_VERSION_TEST_TARGET")?;
        let pool = MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&target)
            .await?;
        sqlx::query("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .execute(&pool)
            .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.storage_schemas (feed VARBINARY(512),fingerprint VARBINARY(64),version BIGINT UNSIGNED NOT NULL,PRIMARY KEY(feed,fingerprint)) ENGINE=InnoDB").execute(&pool).await?;
        let mut sink = memory();
        sink.registry = Some(pool.clone());
        sink.feed = format!("storage-version-{}", uuid::Uuid::new_v4().simple());
        let mut info: Value = serde_json::from_str(&buffered_table(&sink).fingerprint)?;
        info["update_timestamp"] = json!(10);
        let table = Table::from_value(&info, "db", "table")?;
        sink.session.lock().await.versions.clear();
        sink.ddl(
            &[("db".into(), "table".into())],
            &[&table],
            100,
            3,
            "CREATE TABLE t(id INT)",
        )
        .await?;
        let mut delivered = table.clone();
        delivered.delivery(false, true)?;
        assert_eq!(
            sink.version(&mut *sink.session.lock().await, &delivered, None)
                .await?,
            100
        );

        let legacy_feed = format!("{}-legacy", sink.feed);
        let original_feed = sink.feed.clone();
        sink.feed = legacy_feed.clone();
        sink.session.lock().await.versions.clear();
        delivered.delivery(true, true)?;
        let legacy = hash(delivered.fingerprint.as_bytes());
        sqlx::query("INSERT INTO tidb_cdc.storage_schemas VALUES (?,?,?)")
            .bind(&legacy_feed)
            .bind(&legacy)
            .bind(500_u64)
            .execute(&pool)
            .await?;
        for (deferred, filtered) in [(true, true), (false, false), (false, true), (true, false)] {
            delivered.delivery(deferred, filtered)?;
            sink.session.lock().await.versions.clear();
            assert_eq!(
                sink.version(&mut *sink.session.lock().await, &delivered, None)
                    .await?,
                500
            );
        }
        let canonical: u64 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
        )
        .bind(&legacy_feed)
        .bind(schema_identity(&table)?)
        .fetch_one(&pool)
        .await?;
        let retained: u64 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
        )
        .bind(&legacy_feed)
        .bind(&legacy)
        .fetch_one(&pool)
        .await?;
        assert_eq!((canonical, retained), (500, 500));
        info["id"] = json!(table.id + 1);
        let other = Table::from_value(&info, "db", "table")?;
        assert_eq!(
            sink.version(&mut *sink.session.lock().await, &other, None)
                .await?,
            10
        );
        let published = objects(&sink, ".json").await;
        sink.observe_schema(&other, 600).await?;
        // Reconnecting must preserve a filtered TRUNCATE's new physical ID
        // without publishing its query or changing Source TableInfo metadata.
        sink.session.lock().await.versions.clear();
        assert_eq!(
            sink.version(&mut *sink.session.lock().await, &other, None)
                .await?,
            600
        );
        assert_eq!(objects(&sink, ".json").await, published);
        assert_eq!(
            serde_json::from_str::<Value>(&other.fingerprint)?["update_timestamp"],
            json!(10)
        );
        sqlx::query("DELETE FROM tidb_cdc.storage_schemas WHERE feed=? OR feed=?")
            .bind(&original_feed)
            .bind(&legacy_feed)
            .execute(&pool)
            .await?;
        pool.close().await;
        println!("STORAGE_SCHEMA_VERSION_RECEIPT {{\"ddl_dml_version\":100,\"migrated_legacy_version\":500,\"legacy_row_retained\":true,\"cold_policy_variants\":4,\"other_table_version\":10,\"filtered_truncate_version\":600,\"filtered_ddl_unpublished\":true,\"raw_update_timestamp\":10}}");
        Ok(())
    }

    #[tokio::test]
    async fn transport_batches_join_until_the_resolved_publication_barrier() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        let table = buffered_table(&sink);
        for bytes in [
            b"first\n".to_vec(),
            b"second\n".to_vec(),
            b"third\n".to_vec(),
        ] {
            sink.messages(&table, vec![(20, None, bytes)])
                .await
                .unwrap();
        }
        assert!(objects(&sink, ".json")
            .await
            .iter()
            .all(|(path, _)| path.contains("/meta/schema_")));
        assert!(objects(&sink, ".index").await.is_empty());
        assert!(sink.get("metadata", 1024).await.unwrap().is_none());
        sink.resolved(20).await.unwrap();
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].1, b"first\nsecond\nthird\n");
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.published.load(Ordering::Acquire), 20);
    }
    fn native_transaction_rows(sink: &Storage) -> (Table, Vec<Row>, u64) {
        use base64::Engine;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-transaction-native.json"
        ))
        .unwrap();
        let input = &fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["root"] == "TestCanalJSONAppendTxnEventEncoderWithCallback"
                    && r["kind"] == "append_txn"
            })
            .unwrap()["data"]["input"];
        let table = Table::from_value(&input["table_info"], "test", "t").unwrap();
        sink.session
            .try_lock()
            .unwrap()
            .versions
            .insert(schema_identity(&table).unwrap(), 123);
        let ts = input["commit_ts"].as_u64().unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(input["rows"][0]["after"]["row_v2"].as_str().unwrap())
            .unwrap();
        let rows = (1u64..=6)
            .map(|id| {
                let mut key = vec![b't'];
                key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
                key.extend_from_slice(b"_r");
                key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
                let mut value = bytes.clone();
                *value.last_mut().unwrap() = b'a' + id as u8;
                Row {
                    key,
                    value,
                    commit_ts: ts,
                    op_type: 1,
                    ..Default::default()
                }
            })
            .collect();
        (table, rows, ts)
    }
    #[tokio::test]
    async fn canal_transaction_is_not_split_at_file_size_or_limited_as_one_row() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        sink.spec.max_message_bytes = 512;
        sink.spec.file_size = 1024;
        let (table, rows, ts) = native_transaction_rows(&sink);
        sink.rows(&table, &rows).await.unwrap();
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        assert!(files[0].1.len() > sink.spec.file_size);
        let values = serde_json::Deserializer::from_slice(&files[0].1)
            .into_iter::<Value>()
            .map(|value| value.unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values.len(), 6);
        assert_eq!(
            values
                .iter()
                .map(|v| v["data"][0]["a"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["ab", "ac", "ad", "ae", "af", "ag"]
        );
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.resolved(ts).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), ts);
        assert_eq!(objects(&sink, ".index").await.len(), 1);
    }
    #[tokio::test]
    async fn canal_snapshot_batch_uses_the_transaction_limit_and_framing() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        sink.spec.max_message_bytes = 512;
        sink.spec.file_size = 1024;
        let (table, rows, ts) = native_transaction_rows(&sink);
        let values = rows
            .iter()
            .map(|r| table.wire_values(&r.key, &r.value).unwrap())
            .collect::<Vec<_>>();
        sink.snapshot_rows(&table, ts, None, &values).await.unwrap();
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        assert_eq!(
            serde_json::Deserializer::from_slice(&files[0].1)
                .into_iter::<Value>()
                .collect::<serde_json::Result<Vec<_>>>()
                .unwrap()
                .len(),
            6
        );
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.flush_rows().await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.resolved(ts).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), ts);
    }
    #[tokio::test]
    async fn file_size_flushes_early_and_metadata_failure_cannot_acknowledge_pending_rows() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        sink.spec.file_size = 1024;
        let table = buffered_table(&sink);
        sink.messages(&table, vec![(20, None, vec![b'a'; 1024])])
            .await
            .unwrap();
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.messages(&table, vec![(21, None, b"last".to_vec())])
            .await
            .unwrap();
        sink.put("metadata", b"invalid".to_vec(), PutMode::Create)
            .await
            .unwrap();
        assert!(sink.resolved(21).await.is_err());
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        let Backend::Object(store) = &sink.store else {
            unreachable!()
        };
        store.delete(&sink.path("metadata")).await.unwrap();
        sink.resolved(21).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 21);
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 2);
        assert!(files.iter().any(|(_, b)| b == b"last"));
    }
    #[tokio::test]
    async fn dispatcher_rotation_preserves_other_buffered_directories() {
        let sink = memory();
        let mut session = Session::new();
        for i in 0..4096 {
            session.indices.insert(
                format!("old/{i}"),
                (
                    1,
                    UpdateVersion {
                        e_tag: None,
                        version: None,
                    },
                ),
            );
        }
        session
            .pending
            .insert("db/second/10".into(), b"second".to_vec());
        session.pending_bytes = 6;
        sink.file(&mut session, "db/first/10", b"first".to_vec())
            .await
            .unwrap();
        let id = session.id.clone();
        sink.flush_pending(&mut session).await.unwrap();
        for (dir, expected) in [("first", b"first".to_vec()), ("second", b"second".to_vec())] {
            assert_eq!(
                sink.get(&format!("db/{dir}/10/CDC_{id}_{:020}.json", 1), 1024)
                    .await
                    .unwrap()
                    .unwrap()
                    .0,
                expected
            );
        }
        assert!(session.pending.is_empty());
        assert_eq!(session.pending_bytes, 0);
    }
    #[tokio::test]
    async fn ddl_intent_row_barrier_preserves_same_tso_delete_across_writer_replacement() {
        let mut storage = memory();
        storage.spec.date_separator = "none".into();
        storage.spec.canal.enable_tidb_extension = true;
        let (table, mut rows, ts) = native_transaction_rows(&storage);
        let mut row = rows.pop().unwrap();
        row.op_type = 2;
        row.old_value = std::mem::take(&mut row.value);
        let storage = Arc::new(storage);
        let sink: Arc<crate::mq::Sink> = storage.clone();
        sink.rows(&table, &[row]).await.unwrap();
        assert!(storage.session.lock().await.pending_bytes > 0);
        assert!(objects(&storage, ".index").await.is_empty());
        // Same barrier used before committing the catalog intent. No DDL or
        // resolved metadata is published yet, so a successor may safely replay.
        sink.flush_rows().await.unwrap();
        assert_eq!(objects(&storage, ".index").await.len(), 1);
        assert_eq!(storage.session.lock().await.pending_bytes, 0);
        assert_eq!(storage.delivery_checkpoint(), 0);
        assert!(storage.get("metadata", 1024).await.unwrap().is_none());
        let Backend::Object(store) = &storage.store else {
            unreachable!()
        };
        let mut replacement = memory();
        replacement.spec = storage.spec.clone();
        replacement.store = Backend::Object(store.clone());
        // Discard the old writer and all its in-memory file/session state.
        drop(sink);
        drop(storage);
        replacement
            .ddl(
                &[("db".into(), "".into())],
                &[],
                ts,
                1,
                "CREATE DATABASE db",
            )
            .await
            .unwrap();
        assert_eq!(replacement.delivery_checkpoint(), 0);
        replacement.resolved(ts).await.unwrap();
        assert_eq!(replacement.delivery_checkpoint(), ts);
        let files = objects(&replacement, ".json")
            .await
            .into_iter()
            .filter(|(path, _)| !path.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        let packets = serde_json::Deserializer::from_slice(&files[0].1)
            .into_iter::<Value>()
            .map(|v| v.unwrap())
            .collect::<Vec<_>>();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0]["type"], "DELETE");
        assert_eq!(packets[0]["_tidb"]["commitTs"], ts);
        assert_eq!(objects(&replacement, ".index").await.len(), 1);
    }

    #[tokio::test]
    async fn ddl_barrier_flushes_old_rows_before_publishing_the_new_schema() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        let table = buffered_table(&sink);
        sink.messages(&table, vec![(20, None, b"old".to_vec())])
            .await
            .unwrap();
        sink.ddl(
            &[("db".into(), "".into())],
            &[],
            21,
            1,
            "CREATE DATABASE db",
        )
        .await
        .unwrap();
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.session.lock().await.pending_bytes, 0);
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.resolved(21).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 21);
    }

    mod header_file_tests {
        //! Original codec bytes through the real native file publication backend.
        //! Schema versions are preloaded; SQL registration and KV mounting are outside this test.
        use super::*;
        use base64::{engine::general_purpose::STANDARD, Engine};
        use std::path::{Path as FsPath, PathBuf};

        struct Directory(PathBuf);
        impl Directory {
            fn new() -> Self {
                Self(std::env::temp_dir().join(format!("ticdc-header-{}", uuid::Uuid::new_v4())))
            }
            fn path(&self) -> &FsPath {
                &self.0
            }
            fn remove(&self) {
                std::fs::remove_dir_all(&self.0).unwrap();
                assert!(!self.0.exists());
            }
        }
        impl Drop for Directory {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        fn batch_cases() -> Vec<Value> {
            let observations: Value = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/original-csv-header.json"
            ))
            .unwrap();
            let cases = observations
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row["kind"] == "batch")
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(cases.len(), 3);
            cases
        }

        async fn native_file_sink(row: &Value, uri: &str) -> (Storage, Table) {
            let cfg = &row["config"];
            let request = json!({"sink_uri":uri,"replica_config":{"sink":{
        "protocol":"csv","terminator":cfg["terminator"],"date_separator":"none",
        "csv":{"delimiter":cfg["delimiter"],"quote":cfg["quote"],
            "include_commit_ts":cfg["include_commit_ts"],"output_old_value":cfg["output_old_value"],
            "output_field_header":cfg["output_field_header"]},
        "cloud_storage_config":{"file_size":1024}}}});
            let bound =
                crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            let mut sink = memory();
            sink.spec = Spec::native(uri, &prepared.replica).unwrap();
            sink.store = Backend::File(file::Store::open(&sink.spec.uri).await.unwrap());
            let table = Table::from_value(
                &row["table_info"],
                row["source_schema"].as_str().unwrap(),
                row["source_table"].as_str().unwrap(),
            )
            .unwrap();
            // TiCDC's converter omits UpdateTS. Use its separately observed getter only
            // for the registry cache; leave every original table metadata byte intact.
            sink.session.lock().await.versions.insert(
                schema_identity(&table).unwrap(),
                row["table_update_ts"].as_u64().unwrap(),
            );
            (sink, table)
        }

        fn files(root: &FsPath, suffix: &str) -> Vec<(String, Vec<u8>)> {
            let mut pending = vec![PathBuf::from(root)];
            let mut out = Vec::new();
            let mut visited = 0;
            while let Some(directory) = pending.pop() {
                for item in std::fs::read_dir(directory).unwrap() {
                    let item = item.unwrap();
                    visited += 1;
                    assert!(visited < 256, "owned fixture tree must remain bounded");
                    let kind = item.file_type().unwrap();
                    if kind.is_dir() {
                        pending.push(item.path());
                        continue;
                    }
                    assert!(kind.is_file(), "fixture must not contain symlinks");
                    let path = item.path();
                    let name = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_str()
                        .unwrap()
                        .to_owned();
                    assert!(!name.ends_with(".pending"));
                    if name.ends_with(suffix) {
                        assert!(item.metadata().unwrap().len() < 64 << 10);
                        out.push((name, std::fs::read(path).unwrap()));
                    }
                }
            }
            out.sort();
            out
        }

        async fn reopened_files(uri: &str, root: &FsPath) -> Vec<(String, Vec<u8>)> {
            let reopened = file::Store::open(uri).await.unwrap();
            let actual = files(root, ".csv");
            for (path, bytes) in &actual {
                assert_eq!(
                    reopened.get(path, 64 << 10).await.unwrap().unwrap().0,
                    *bytes
                );
            }
            actual
        }

        #[tokio::test]
        async fn original_batch_header_bytes_match_after_native_file_reopen() {
            for row in batch_cases() {
                let directory = Directory::new();
                let uri = reqwest::Url::from_directory_path(directory.path())
                    .unwrap()
                    .to_string();
                let (sink, table) = native_file_sink(&row, &uri).await;
                let ts = row["commit_ts"].as_u64().unwrap();
                let mut encoded = Vec::new();
                if !row["row_types_empty"].as_bool().unwrap() {
                    for values in row["input_rows"].as_array().unwrap() {
                        encoded.push((
                            ts,
                            None,
                            sink.encode(&table, ts, Some(values.as_array().unwrap()), None)
                                .unwrap(),
                        ));
                    }
                }
                let rows_count = encoded.len();
                sink.messages(&table, encoded).await.unwrap();
                sink.resolved(ts).await.unwrap();
                let metadata = sink.get("metadata", 4096).await.unwrap().unwrap().0;
                assert_eq!(
                    serde_json::from_slice::<Value>(&metadata).unwrap()["checkpoint-ts"],
                    ts
                );
                drop(sink);
                let actual = reopened_files(&uri, directory.path()).await;
                let messages = row["messages"].as_array().unwrap();
                assert_eq!(actual.len(), messages.len());
                for ((_, bytes), message) in actual.iter().zip(messages) {
                    let mut expected = if message["header"].is_null() {
                        Vec::new()
                    } else {
                        STANDARD
                            .decode(message["header"].as_str().unwrap())
                            .unwrap()
                    };
                    expected.extend(STANDARD.decode(message["value"].as_str().unwrap()).unwrap());
                    assert_eq!(*bytes, expected);
                    assert_eq!(rows_count as u64, message["row_count"].as_u64().unwrap());
                }
                assert_eq!(files(directory.path(), ".index").len(), actual.len());
                directory.remove();
                println!(
                    "CSV_HEADER_NATIVE_FILE {}",
                    json!({"case":row["case"],
            "rows":rows_count,"reopened":true,"checkpoint":ts,"directory_removed":true,
            "files":actual.iter().map(|(path,bytes)| json!({"path":path,"bytes":STANDARD.encode(bytes)})).collect::<Vec<_>>()})
                );
            }
        }

        #[tokio::test]
        async fn rolled_native_files_retain_exactly_one_header_and_a_persisted_final_index() {
            let row = batch_cases().remove(0);
            let directory = Directory::new();
            let uri = reqwest::Url::from_directory_path(directory.path())
                .unwrap()
                .to_string();
            let (sink, table) = native_file_sink(&row, &uri).await;
            let ts = row["commit_ts"].as_u64().unwrap();
            let rows = (1..=80)
                .map(|value| {
                    (
                        ts,
                        None,
                        sink.encode(&table, ts, Some(&[json!(value)]), None)
                            .unwrap(),
                    )
                })
                .collect();
            sink.messages(&table, rows).await.unwrap();
            sink.resolved(ts).await.unwrap();
            drop(sink);
            let actual = reopened_files(&uri, directory.path()).await;
            assert!(actual.len() > 1);
            let header = STANDARD
                .decode(row["messages"][0]["header"].as_str().unwrap())
                .unwrap();
            let mut body = Vec::new();
            for (_, bytes) in &actual {
                assert!(bytes.starts_with(&header));
                assert_eq!(
                    bytes
                        .windows(header.len())
                        .filter(|part| *part == header)
                        .count(),
                    1
                );
                body.extend_from_slice(&bytes[header.len()..]);
            }
            let expected = (1..=80)
                .map(|value| format!("\"I\",\"table1\",\"test\",{ts},{value}\n"))
                .collect::<String>();
            assert_eq!(body, expected.as_bytes());
            let index = files(directory.path(), ".index");
            assert_eq!(index.len(), 1);
            let last = FsPath::new(&actual.last().unwrap().0)
                .file_name()
                .unwrap()
                .to_str()
                .unwrap();
            assert_eq!(index[0].1, format!("{last}\n").as_bytes());
            directory.remove();
            println!(
                "CSV_HEADER_NATIVE_ROLLOVER {}",
                json!({"rows":80,"reopened":true,"commit_ts":ts,
        "directory_removed":true,
        "files":actual.iter().map(|(path,bytes)| json!({"path":path,"bytes":STANDARD.encode(bytes)})).collect::<Vec<_>>(),
        "index":String::from_utf8(index[0].1.clone()).unwrap()})
            );
        }
    }

    mod header_tests {
        use super::*;

        fn csv_memory() -> (Storage, Table) {
            let mut sink = memory();
            sink.spec.protocol = Protocol::Csv;
            sink.spec.csv.output_field_header = true;
            sink.spec.csv.include_commit_ts = true;
            sink.spec.date_separator = "none".into();
            sink.spec.terminator = "\n".into();
            let table = buffered_table(&sink);
            (sink, table)
        }

        fn values(table: &Table) -> Vec<Value> {
            table
                .columns
                .iter()
                .map(|column| if column.tp == 8 { json!(1) } else { json!("1") })
                .collect()
        }

        #[tokio::test]
        async fn native_header_config_and_default_storage_identity_are_preserved() {
            let uri = "file:///tmp/csv-header?protocol=csv";
            let request = json!({"sink_uri":uri,"replica_config":{"sink":{
        "protocol":"csv","csv":{"output_field_header":true}}}});
            let bound =
                crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            assert!(
                Spec::native(uri, &prepared.replica)
                    .unwrap()
                    .csv
                    .output_field_header
            );
            let disabled = Spec::native(
                &format!("{uri}&output-field-header=false"),
                &prepared.replica,
            )
            .unwrap();
            assert!(disabled.csv.output_field_header);
            let mut unconfigured = prepared.replica.clone();
            unconfigured["sink"]["csv"]["output_field_header"] = json!(false);
            assert!(
                !Spec::native(&format!("{uri}&output-field-header=true"), &unconfigured)
                    .unwrap()
                    .csv
                    .output_field_header
            );
            assert!(
                Spec::native(
                    &format!("{uri}&output-field-header=invalid"),
                    &prepared.replica
                )
                .unwrap()
                .csv
                .output_field_header
            );
            let original = Spec::parse(uri).unwrap();
            let encoded = serde_json::to_value(&original).unwrap();
            assert!(encoded["csv"].get("output_field_header").is_none());
            assert_eq!(serde_json::from_value::<Spec>(encoded).unwrap(), original);
            let enabled = Spec::native(uri, &prepared.replica).unwrap();
            assert!(
                enabled.csv.output_field_header && !enabled.uri.contains("output-field-header")
            );
            assert_ne!(
                Storage::file_format(&original).unwrap(),
                Storage::file_format(&enabled).unwrap()
            );
            assert_eq!(
                serde_json::from_str::<Spec>(&serde_json::to_string(&enabled).unwrap()).unwrap(),
                enabled
            );
            assert!(
                Spec::parse("file:///tmp/csv-header?protocol=csv&output-field-header=true")
                    .is_err()
            );
        }

        #[tokio::test]
        async fn headers_are_once_per_rolled_partition_file_and_empty_batches_emit_nothing() {
            let (mut sink, table) = csv_memory();
            sink.spec.file_size = 1024;
            sink.messages(&table, Vec::new()).await.unwrap();
            assert!(objects(&sink, ".csv").await.is_empty());
            assert!(objects(&sink, ".index").await.is_empty());
            let mut expected = BTreeMap::<i64, Vec<u8>>::new();
            for part in [1, 2] {
                let rows = (20..60)
                    .map(|ts| {
                        let bytes = sink
                            .encode(&table, ts, Some(&values(&table)), None)
                            .unwrap();
                        expected.entry(part).or_default().extend_from_slice(&bytes);
                        (ts, Some(part), bytes)
                    })
                    .collect();
                sink.messages(&table, rows).await.unwrap();
            }
            {
                let session = sink.session.lock().await;
                assert_eq!(
                    session.pending_bytes,
                    session.pending.values().map(Vec::len).sum::<usize>()
                );
            }
            sink.resolved(60).await.unwrap();
            let header = sink.spec.csv.header(&table, "\n").unwrap();
            let files = objects(&sink, ".csv").await;
            for part in [1, 2] {
                let selected = files
                    .iter()
                    .filter(|(path, _)| path.contains(&format!("/123/{part}/")))
                    .collect::<Vec<_>>();
                assert!(
                    selected.len() >= 2,
                    "the size threshold must roll each partition's files"
                );
                let mut actual = Vec::new();
                for (_, bytes) in selected {
                    assert!(bytes.starts_with(&header));
                    assert_eq!(
                        bytes
                            .windows(header.len())
                            .filter(|chunk| *chunk == header)
                            .count(),
                        1
                    );
                    actual.extend_from_slice(&bytes[header.len()..]);
                }
                assert_eq!(actual, expected[&part]);
            }
            let session = sink.session.lock().await;
            assert_eq!(session.pending_bytes, 0);
            assert!(session.pending.is_empty());
        }

        #[tokio::test]
        async fn flush_and_schema_boundaries_publish_their_own_header() {
            let (sink, table) = csv_memory();
            let row = sink
                .encode(&table, 20, Some(&values(&table)), None)
                .unwrap();
            for ts in [20, 21] {
                sink.messages(&table, vec![(ts, None, row.clone())])
                    .await
                    .unwrap();
                sink.resolved(ts).await.unwrap();
            }
            let mut info: Value = serde_json::from_str(&table.fingerprint).unwrap();
            info["update_timestamp"] = json!(124);
            info["cols"].as_array_mut().unwrap().last_mut().unwrap()["name"] =
                json!({"O":"next","L":"next"});
            let changed = Table::from_value(&info, "db", "table").unwrap();
            sink.session
                .lock()
                .await
                .versions
                .insert(hash(changed.fingerprint.as_bytes()), 124);
            let next = sink
                .encode(&changed, 22, Some(&values(&changed)), None)
                .unwrap();
            sink.messages(&changed, vec![(22, None, next.clone())])
                .await
                .unwrap();
            sink.resolved(22).await.unwrap();
            let old_header = sink.spec.csv.header(&table, "\n").unwrap();
            let new_header = sink.spec.csv.header(&changed, "\n").unwrap();
            assert_ne!(old_header, new_header);
            let files = objects(&sink, ".csv").await;
            assert_eq!(files.len(), 3);
            for (path, bytes) in files {
                let (header, body) = if path.contains("/124/") {
                    (&new_header, &next)
                } else {
                    (&old_header, &row)
                };
                assert_eq!(bytes, [header.as_slice(), body.as_slice()].concat());
            }
        }
    }
}
