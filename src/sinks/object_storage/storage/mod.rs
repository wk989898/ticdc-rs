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
include!("inline_tests.rs");
use sqlx::MySqlPool;
use std::{
    collections::{BTreeMap, BTreeSet},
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
                "protocol"=>spec.protocol=match value.as_ref() {"csv"=>Protocol::Csv,"canal-json"=>Protocol::CanalJson,_=>anyhow::bail!("storage protocol must be csv or canal-json")},
                "file-size"=>spec.file_size=value.parse()?,
                "max-message-bytes"=>spec.max_message_bytes=value.parse()?,
                "date-separator"=>spec.date_separator=value.into_owned(),
                "enable-partition-separator"=>spec.partition_separator=value.parse()?,
                "file-index-width"=>spec.file_index_width=value.parse()?,
                "terminator"=>spec.terminator=value.into_owned(),
                "output-column-id"=>spec.output_column_id=value.parse()?,
                "delivery-timeout-ms"=>spec.delivery_timeout_ms=value.parse()?,
                "flush-interval"=>spec.flush_interval_ms=(crate::config_binding::parse_duration(&value).map_err(anyhow::Error::msg)?.clamp(100_000_000,600_000_000_000)/1_000_000) as u64,
                "enable-tidb-extension"=>spec.canal.enable_tidb_extension=value.parse()?,
                "only-output-updated-columns"=>spec.canal.only_output_updated_columns=value.parse()?,
                "content-compatible"=>spec.canal.content_compatible=value.parse()?,
                "include-commit-ts"=>{spec.csv.include_commit_ts=value.parse()?;csv_options=true;},
                "output-old-value"=>{spec.csv.output_old_value=value.parse()?;csv_options=true;},
                "binary-encoding-method"=>{spec.csv.binary_encoding_method=value.into_owned();csv_options=true;},
                "delimiter"=>{spec.csv.delimiter=value.into_owned();csv_options=true;},
                "quote"=>{spec.csv.quote=value.into_owned();csv_options=true;},
                "null"=>{spec.csv.null=value.into_owned();csv_options=true;},
                "endpoint"|"region"|"allow-http"|"force-path-style"=>backend.push((key.into_owned(),value.into_owned())),
                _=>anyhow::bail!("unsupported storage option {key}; credentials use the AWS environment/provider chain"),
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
        let mut url = reqwest::Url::parse(uri)?;
        // Native codec Config.Apply reads this field only from CSVConfig;
        // unknown URL parameters cannot override it (even malformed values).
        let parameters = url
            .query_pairs()
            .filter(|(name, _)| name != "output-field-header" && name != "output-row-key")
            .map(|(name, value)| (name.into_owned(), value.into_owned()))
            .collect::<Vec<_>>();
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
        } else {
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
pub(crate) fn is_storage(uri: &str) -> bool {
    is_local(uri) || uri.starts_with("s3://")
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
    store: Backend,
    registry: MySqlPool,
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
        registry: MySqlPool,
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
            store,
            registry,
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
        spec.validate()?;
        let (store, prefix) = if is_local(&spec.uri) {
            (
                Backend::File(file::Store::open(&spec.uri).await?),
                String::new(),
            )
        } else {
            let (builder, prefix) = crate::s3::builder(&spec.uri)?;
            (
                Backend::Object(Arc::new(builder.with_http_connector(Connector).build()?)),
                prefix,
            )
        };
        let proposed = uuid::Uuid::new_v4().simple().to_string();
        sqlx::query("INSERT IGNORE INTO tidb_cdc.storage_feeds VALUES (?,?)")
            .bind(feed)
            .bind(&proposed)
            .execute(&registry)
            .await?;
        let dataset: String = sqlx::query_scalar(
            "SELECT CAST(dataset AS CHAR) FROM tidb_cdc.storage_feeds WHERE feed=?",
        )
        .bind(feed)
        .fetch_one(&registry)
        .await?;
        let mut sink = Self::new(spec, feed, registry, store, prefix)?;
        let published = sink.public_watermark().await?;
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
            .update(|state| state.reconcile_reservations(
                &group.owner, feed, authority.coordinator_epoch, preserve_current_peers, &keep,
            ))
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
            store.put_opts(&self.path(name), bytes.into(), mode.into()),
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
        let legacy = hash(table.fingerprint.as_bytes());
        if legacy != fingerprint {
            // Preserve a version already published by an older executable.
            // Keep legacy rows so another old session cannot regress them.
            let old: Option<u64> = sqlx::query_scalar(
                "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
            )
            .bind(&self.feed)
            .bind(&legacy)
            .fetch_optional(&self.registry)
            .await?;
            ts = ts.max(old.unwrap_or(0));
        }
        sqlx::query("INSERT INTO tidb_cdc.storage_schemas VALUES (?,?,?) ON DUPLICATE KEY UPDATE version=GREATEST(version,VALUES(version))").bind(&self.feed).bind(&fingerprint).bind(ts).execute(&self.registry).await?;
        let version: u64 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
        )
        .bind(&self.feed)
        .bind(&fingerprint)
        .fetch_one(&self.registry)
        .await?;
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
        let schema =
            schema::Schema::new(table, db, name, ts, kind, query, self.spec.output_column_id)?;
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
        let mut dir = format!("{}/{}/{version}", table.target_db(), table.target_name());
        if self.spec.partition_separator {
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
                    after,
                    before,
                    &self.spec.canal,
                    self.spec.max_message_bytes,
                    self.selector(table),
                    row_key,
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
mod tests;
