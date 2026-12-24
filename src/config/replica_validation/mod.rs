//! Native preflight config rules over the Go-bound API object. Storage checking
//! is supplied by the caller and awaited at its native position, before later
//! sync-point/scheduler/integrity rules. The CLI explicitly skips redo storage
//! I/O during local validation; API validation keeps the default check enabled.
use crate::{config_binding, go_uri::Uri};
use serde_json::{json, Value};
use std::{fmt, future::Future};

#[path = "go_quote.rs"]
pub(crate) mod go_quote;

#[path = "sink_uri_parameters.rs"]
mod sink_uri_parameters;

#[derive(Debug)]
pub(crate) struct Error {
    pub stage: &'static str,
    pub code: Option<&'static str>,
    message: String,
}
impl Error {
    pub(crate) fn new(
        stage: &'static str,
        code: Option<&'static str>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            stage,
            code,
            message: message.into(),
        }
    }
    fn rule(code: &'static str, message: impl Into<String>) -> Self {
        Self::new("validate", Some(code), message)
    }
    fn invalid(message: impl Into<String>) -> Self {
        Self::rule("CDC:ErrInvalidReplicaConfig", message)
    }
}
impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(code) = self.code {
            write!(formatter, "[{code}]")?;
        }
        formatter.write_str(&self.message)
    }
}
impl std::error::Error for Error {}
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub(crate) struct StorageCheck {
    #[cfg_attr(not(test), allow(dead_code))] // Retained for the storage callback contract tests.
    pub raw_uri: String,
    pub uri: Uri,
}
/// Internal ReplicaConfig option, deliberately outside its JSON/TOML value.
/// The upstream nil pointer falls back to enabled, including after cloning.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RedoIoCheck(pub Option<bool>);
impl Default for RedoIoCheck {
    fn default() -> Self {
        Self(Some(true))
    }
}
impl RedoIoCheck {
    pub(crate) const CLI: Self = Self(Some(false));

    pub(crate) fn enabled(self) -> bool {
        self.0.unwrap_or(true)
    }
}
#[derive(Debug)]
pub(crate) struct Prepared {
    pub replica: Value,
    pub uri: Uri,
    pub protocol: String,
}

fn text(v: &Value) -> &str {
    v.as_str().unwrap_or_default()
}
fn int(v: &Value) -> i64 {
    v.as_i64().unwrap_or_default()
}
fn boolean(v: &Value) -> bool {
    v.as_bool().unwrap_or_default()
}
fn array(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or_default()
}
fn sql(scheme: &str) -> bool {
    matches!(scheme, "mysql" | "mysql+ssl" | "tidb" | "tidb+ssl")
}
fn mq(scheme: &str) -> bool {
    matches!(
        scheme,
        "kafka" | "kafka+ssl" | "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
    )
}
fn storage(scheme: &str) -> bool {
    matches!(
        scheme,
        "file" | "s3" | "gcs" | "gs" | "azblob" | "azure" | "noop"
    )
}
fn set(v: &mut Value, key: &str, value: impl Into<Value>) {
    v[key] = value.into();
}

pub(crate) fn normalize(bound: &Value) -> Result<Value> {
    let requested = bound["replica_config"]
        .as_object()
        .ok_or_else(|| Error::new("bind", None, "replica_config must be an object"))?;
    let mut result = config_binding::replica_defaults();
    for (key, value) in requested {
        // The native v2 converter deliberately ignores SQLMode. Sink and filter
        // are replaced, whereas the other nested config structs retain defaults
        // for nil members. JSON binding has already handled duplicate objects.
        if value.is_null() || key == "sql_mode" {
            continue;
        }
        if matches!(key.as_str(), "sink" | "filter") {
            result[key] = value.clone();
            continue;
        }
        if let (Some(previous), Some(fields)) = (result[key].as_object_mut(), value.as_object()) {
            for (name, value) in fields {
                if !value.is_null() {
                    previous.insert(name.clone(), value.clone());
                }
            }
        } else {
            result[key] = value.clone();
        }
    }
    Ok(result)
}

pub(crate) fn protocol(name: &str) -> Option<&'static str> {
    Some(match crate::filter::go_lowercase(name).as_ref() {
        "default" | "open-protocol" => "open-protocol",
        "flat-avro" | "avro" => "avro",
        "canal" => "canal",
        "canal-json" => "canal-json",
        "maxwell" => "maxwell",
        "craft" => "craft",
        "csv" => "csv",
        "debezium" => "debezium",
        "debezium-avro" => "debezium-avro",
        "simple" => "simple",
        _ => return None,
    })
}
fn go_bool(bytes: &[u8]) -> Result<bool> {
    match bytes {
        b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => Ok(true),
        b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => Ok(false),
        _ => Err(Error::new("validate", None, "invalid boolean parameter")),
    }
}

fn csv(value: &Value) -> Result<()> {
    if value.is_null() {
        return Ok(());
    }
    let quote = text(&value["quote"]);
    let delimiter = text(&value["delimiter"]);
    let reason = if quote.len() > 1 {
        Some("csv config quote contains more than one character")
    } else if quote.contains(['\r', '\n']) {
        Some("csv config quote cannot be line break character")
    } else if delimiter.is_empty() {
        Some("csv config delimiter cannot be empty")
    } else if delimiter.len() > 3 {
        Some("csv config delimiter contains more than three characters, note that escape sequences can only be used in double quotes in toml configuration items.")
    } else if delimiter.contains(['\r', '\n']) {
        Some("csv config delimiter contains line break characters")
    } else if !quote.is_empty() && delimiter.chars().any(|c| quote.contains(c)) {
        Some("csv config quote and delimiter has common characters which is not allowed")
    } else if !matches!(text(&value["binary_encoding_method"]), "hex" | "base64") {
        Some("csv config binary-encoding-method can only be hex or base64")
    } else {
        None
    };
    if let Some(reason) = reason {
        return Err(Error::rule(
            "CDC:ErrSinkInvalidConfig",
            format!("sink config invalid: {reason}"),
        ));
    }
    Ok(())
}

pub(crate) fn large_message_disabled(config: &Value) -> bool {
    config["large_message_handle_option"] == "none"
}

fn large_message(config: &mut Value, protocol: &str, uri: &Uri) -> Result<()> {
    if config.is_null() {
        return Ok(());
    }
    let enabled = if uri.get("enable-tidb-extension").is_empty() {
        false
    } else {
        go_bool(uri.get("enable-tidb-extension"))?
    };
    if text(&config["large_message_handle_compression"]).is_empty() {
        set(config, "large_message_handle_compression", "none");
    }
    if text(&config["large_message_handle_option"]).is_empty() {
        set(config, "large_message_handle_option", "none");
    }
    let compression = text(&config["large_message_handle_compression"]);
    if !matches!(compression, "" | "none" | "snappy" | "lz4") {
        return Err(Error::invalid(format!(
            "large message handle compression is not supported, got {compression}"
        )));
    }
    let option = text(&config["large_message_handle_option"]);
    if large_message_disabled(config) {
        return Ok(());
    }
    if !matches!(option, "claim-check" | "handle-key-only") {
        return Err(Error::invalid(format!(
            "unknown large-message-handle-option {option}"
        )));
    }
    if protocol == "canal-json" && !enabled {
        return Err(Error::invalid(format!(
            "large message handle is set to {option}, protocol is {protocol}, but enable-tidb-extension is false"
        )));
    }
    if !matches!(protocol, "open-protocol" | "simple" | "canal-json") {
        return Err(Error::invalid(format!(
            "large message handle is set to {option}, protocol is {protocol}, it's not supported"
        )));
    }
    if option == "claim-check" {
        if text(&config["claim_check_storage_uri"]).is_empty() {
            return Err(Error::invalid("large message handle is set to claim-check, but the claim-check-storage-uri is empty"));
        }
        if boolean(&config["claim_check_raw_value"]) && protocol == "open-protocol" {
            return Err(Error::invalid("large message handle is set to claim-check, raw value is not supported for the open protocol"));
        }
    }
    Ok(())
}

struct AtomicityLevel<'a>(&'a str);

pub(crate) const ORDERED: &str = "ordered";

pub(crate) fn ordered_transactions(replica: &Value) -> bool {
    replica["sink"]["transaction_atomicity"] == ORDERED
}

impl AtomicityLevel<'_> {
    fn should_split_txn(&self) -> bool {
        matches!(self.0, "" | "none")
    }

    fn validate(&self, scheme: &str) -> Result<()> {
        if self.0 == ORDERED && sql(scheme) {
            return Ok(());
        }
        if !self.should_split_txn() && (self.0 != "table" || mq(scheme)) {
            return Err(Error::rule(
                "CDC:ErrSinkURIInvalid",
                format!(
                    "sink uri invalid '{} level atomicity is not supported by {scheme} scheme'",
                    self.0
                ),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum DdlDispatchRule {
    PartitionZero,
    PartitionAll,
}

impl DdlDispatchRule {
    pub(crate) fn parse(value: &str, scheme: &str, protocol: &str) -> Result<Self> {
        let invalid = |message| Error::rule("CDC:ErrSinkInvalidConfig", message);
        let rule = match value {
            "partition-zero" => Self::PartitionZero,
            "partition-all" => Self::PartitionAll,
            _ => return Err(invalid(format!(
                "invalid ddl-dispatch-rule {value:?}, expected \"partition-zero\" or \"partition-all\""
            ))),
        };
        if !matches!(scheme, "kafka" | "kafka+ssl") {
            return Err(invalid(
                "ddl-dispatch-rule is only supported for Kafka sink".into(),
            ));
        }
        if !matches!(protocol, "canal" | "canal-json") {
            return Err(invalid(format!(
                "ddl-dispatch-rule is only supported for canal and canal-json, got {protocol:?}"
            )));
        }
        Ok(rule)
    }
}

fn sink_uri(value: &mut Value, uri: &Uri) -> Result<Option<&'static str>> {
    // Creation retains the native precedence rule: URI values are applied even
    // when they conflict with the file, then validation uses the adjusted sink.
    let _ = sink_uri_parameters::apply(value, Some(uri));
    AtomicityLevel(text(&value["transaction_atomicity"])).validate(&uri.scheme)?;
    if sql(&uri.scheme) && !value["protocol"].is_null() {
        return Err(Error::rule(
            "CDC:ErrSinkURIInvalid",
            format!(
                "sink uri invalid 'protocol {} is incompatible with {} scheme'",
                text(&value["protocol"]),
                uri.scheme
            ),
        ));
    }
    let parsed = protocol(text(&value["protocol"]));
    if (mq(&uri.scheme) || storage(&uri.scheme)) && parsed.is_none() {
        return Err(Error::rule(
            "CDC:ErrSinkUnknownProtocol",
            format!(
                "unknown '{}' message protocol for sink",
                text(&value["protocol"])
            ),
        ));
    }
    if let Some(rule) = value["ddl_dispatch_rule"].as_str() {
        DdlDispatchRule::parse(rule, &uri.scheme, parsed.unwrap_or_default())?;
    }
    Ok(parsed)
}

fn validate_routing_expression(field: &str, expression: &str) -> Result<()> {
    let mut remaining = expression;
    while let Some(position) = remaining.find(['{', '}']) {
        remaining = &remaining[position..];
        let Some(next) = remaining
            .strip_prefix("{schema}")
            .or_else(|| remaining.strip_prefix("{table}"))
        else {
            return Err(Error::rule(
                "CDC:ErrInvalidTableRoutingRule",
                format!(
                    "{field} {} must contain only literal text, {{schema}}, and {{table}}",
                    go_quote::quote(expression)
                ),
            ));
        };
        remaining = next;
    }
    Ok(())
}

fn validate_table_route(value: &Value) -> Result<()> {
    for rule in array(&value["dispatchers"]) {
        for field in ["target-schema", "target-table"] {
            validate_routing_expression(field, text(&rule[field]))?;
        }
    }
    Ok(())
}

fn sink(value: &mut Value, uri: &Uri) -> Result<String> {
    let parsed = sink_uri(value, uri)?;
    validate_table_route(value)?;
    let parsed = parsed.unwrap_or_default().to_string();
    if sql(&uri.scheme) {
        return Ok(parsed);
    }
    if !value["kafka_config"]["large_message_handle"].is_null() {
        large_message(
            &mut value["kafka_config"]["large_message_handle"],
            &parsed,
            uri,
        )?;
    }
    if matches!(
        uri.scheme.as_str(),
        "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
    ) && value["pulsar_config"].is_null()
    {
        set(value, "pulsar_config", json!({}));
    }
    let kafka = &value["kafka_config"];
    let glue = &kafka["glue_schema_registry_config"];
    if !value["schema_registry"].is_null() && !glue.is_null() {
        return Err(Error::invalid(
            "schema-registry and glue-schema-registry-config cannot be set together",
        ));
    }
    if !glue.is_null()
        && (text(&glue["registry_name"]).is_empty()
            || text(&glue["region"]).is_empty()
            || (!text(&glue["access_key"]).is_empty()
                && text(&glue["secret_access_key"]).is_empty()))
    {
        return Err(Error::rule(
            "CDC:ErrInvalidGlueSchemaRegistryConfig",
            "invalid Glue registry configuration",
        ));
    }
    let oauth = &value["pulsar_config"]["oauth2"];
    if !oauth.is_null()
        && [
            "oauth2-issuer-url",
            "oauth2-audience",
            "oauth2-private-key",
            "oauth2-client-id",
        ]
        .iter()
        .any(|key| text(&oauth[*key]).is_empty())
    {
        return Err(Error::new(
            "validate",
            None,
            "incomplete Pulsar OAuth2 configuration",
        ));
    }
    if int(&value["encoder_concurrency"]) < 0 {
        return Err(Error::rule(
            "CDC:ErrSinkInvalidConfig",
            "negative encoder concurrency",
        ));
    }
    if value["terminator"].is_null() {
        set(value, "terminator", "\r\n");
    }
    if parsed == "csv" && boolean(&value["delete_only_output_handle_key_columns"]) {
        return Err(Error::rule(
            "CDC:ErrSinkInvalidConfig",
            "CSV always outputs complete delete columns",
        ));
    }
    if storage(&uri.scheme) {
        if !matches!(
            text(&value["date_separator"]).to_ascii_lowercase().as_str(),
            "" | "none" | "year" | "month" | "day"
        ) {
            return Err(Error::rule(
                "CDC:ErrSinkInvalidConfig",
                "invalid date separator",
            ));
        }
        if !(6..=20).contains(&int(&value["file_index_width"])) {
            set(value, "file_index_width", 20);
        }
        csv(&value["csv"])?;
    }
    if value["advance_timeout"].as_u64().unwrap_or_default() == 0 {
        set(value, "advance_timeout", 150);
    }
    Ok(parsed)
}

fn consistent(value: &mut Value) -> Result<Option<StorageCheck>> {
    if text(&value["level"]) != "eventual" {
        return Ok(None);
    }
    if int(&value["max_log_size"]) == 0 {
        set(value, "max_log_size", 64);
    }
    for (key, default) in [("flush_interval", 2000), ("meta_flush_interval", 200)] {
        if int(&value[key]) == 0 {
            set(value, key, default);
        }
        if int(&value[key]) < 50 {
            return Err(Error::invalid("consistent flush interval is below 50 ms"));
        }
    }
    let batch = int(&value["event_collector_batch_count"]);
    if !(0..=8192).contains(&batch) {
        return Err(Error::invalid(
            "invalid consistent event collector batch count",
        ));
    }
    if text(&value["compression"]).is_empty() {
        set(value, "compression", "none");
    }
    if !matches!(text(&value["compression"]), "none" | "lz4") {
        return Err(Error::invalid(
            "consistent.compression must be 'none' or 'lz4'",
        ));
    }
    for (key, default) in [("encoding_worker_num", 16), ("flush_worker_num", 8)] {
        if int(&value[key]) == 0 {
            set(value, key, default);
        }
    }
    let raw = text(&value["storage"]).to_string();
    // TiDB storage.ParseRawURL replaces '+' before calling net/url.Parse.
    let uri = Uri::parse(&raw.replace('+', "%2B"))
        .map_err(|_| Error::invalid("invalid consistent storage URI"))?;
    Ok(Some(StorageCheck { raw_uri: raw, uri }))
}

pub(crate) async fn validate_redo_storage<F, Fut>(
    check: StorageCheck,
    enable_io_check: bool,
    storage_check: F,
) -> Result<()>
where
    F: FnOnce(StorageCheck) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    if check.uri.scheme.starts_with("blackhole") {
        return Ok(());
    }
    if !storage(&check.uri.scheme) && !matches!(check.uri.scheme.as_str(), "local" | "nfs") {
        return Err(Error::rule(
            "CDC:ErrConsistentStorage",
            "unsupported consistent storage",
        ));
    }
    if enable_io_check {
        storage_check(check).await?;
    }
    Ok(())
}

fn scheduler(value: &mut Value, uri: &Uri) -> Result<()> {
    if !boolean(&value["enable_table_across_nodes"]) {
        return Ok(());
    }
    let invalid = || Error::new("validate", None, "invalid scheduler configuration");
    for key in [
        "region_threshold",
        "write_key_threshold",
        "scheduling_task_count_per_node",
    ] {
        if int(&value[key]) < 0 {
            return Err(invalid());
        }
    }
    let writes = int(&value["write_key_threshold"]);
    if writes > 0 && writes < 10_485_760 {
        set(value, "write_key_threshold", 10_485_760);
    }
    if int(&value["region_count_per_span"]) <= 0 {
        return Err(invalid());
    }
    let threshold = int(&value["region_threshold"]);
    if threshold > 0 && int(&value["region_count_per_span"]) > threshold {
        set(value, "region_count_per_span", threshold);
    }
    if int(&value["region_count_refresh_interval"]) <= 0
        || int(&value["balance_score_threshold"]) <= 0
    {
        return Err(invalid());
    }
    let min = value["min_traffic_percentage"].as_f64().unwrap_or_default();
    let max = value["max_traffic_percentage"].as_f64().unwrap_or_default();
    if min <= 0.0 || min >= 1.0 || max <= 1.0 {
        return Err(invalid());
    }
    if boolean(&value["force_split"]) {
        set(value, "enable_splittable_check", false);
    } else if sql(&uri.scheme) {
        set(value, "enable_splittable_check", true);
    }
    Ok(())
}

pub(crate) async fn prepare<F, Fut>(bound: &Value, storage_check: F) -> Result<Prepared>
where
    F: FnOnce(StorageCheck) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let replica = normalize(bound)?;
    let uri =
        Uri::parse(text(&bound["sink_uri"])).map_err(|e| Error::new("uri", None, e.to_string()))?;
    validate_and_adjust(replica, uri, storage_check).await
}

/// Validate an internal config without filling absent pointer fields. API
/// requests use prepare first, which applies their existing converter defaults.
pub(crate) async fn validate_and_adjust<F, Fut>(
    replica: Value,
    uri: Uri,
    storage_check: F,
) -> Result<Prepared>
where
    F: FnOnce(StorageCheck) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    validate_and_adjust_with_options(replica, uri, RedoIoCheck::default(), storage_check).await
}

pub(crate) async fn validate_and_adjust_with_options<F, Fut>(
    mut replica: Value,
    uri: Uri,
    redo_io_check: RedoIoCheck,
    storage_check: F,
) -> Result<Prepared>
where
    F: FnOnce(StorageCheck) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    if !replica.is_object() {
        return Err(Error::new("bind", None, "replica_config must be an object"));
    }
    let protocol = if replica["sink"].is_null() {
        String::new()
    } else {
        sink(&mut replica["sink"], &uri)?
    };
    if !replica["consistent"].is_null() {
        if let Some(check) = consistent(&mut replica["consistent"])? {
            validate_redo_storage(check, redo_io_check.enabled(), storage_check).await?;
        }
    }
    if boolean(&replica["enable_sync_point"])
        && (!sql(&uri.scheme)
            || (!replica["sync_point_interval"].is_null()
                && int(&replica["sync_point_interval"]) < 30_000_000_000)
            || (!replica["sync_point_retention"].is_null()
                && int(&replica["sync_point_retention"]) < 3_600_000_000_000))
    {
        return Err(Error::invalid("invalid SyncPoint configuration"));
    }
    if replica["memory_quota"].as_u64().unwrap_or_default() == 0 {
        set(&mut replica, "memory_quota", 1_073_741_824u64);
    }
    if replica["scheduler"].is_null() {
        replica["scheduler"] = config_binding::replica_defaults()["scheduler"].clone();
    } else {
        scheduler(&mut replica["scheduler"], &uri)?;
    }
    if !replica["integrity"].is_null() {
        let integrity = &mut replica["integrity"];
        if !matches!(uri.scheme.as_str(), "kafka" | "kafka+ssl")
            && text(&integrity["integrity_check_level"]) == "correctness"
        {
            set(integrity, "integrity_check_level", "none");
        }
        if !matches!(
            text(&integrity["integrity_check_level"]),
            "none" | "correctness"
        ) || !matches!(
            text(&integrity["corruption_handle_level"]),
            "warn" | "error"
        ) {
            return Err(Error::invalid("invalid integrity settings"));
        }
        if text(&integrity["integrity_check_level"]) == "correctness"
            && !array(&replica["sink"]["column_selectors"]).is_empty()
        {
            return Err(Error::invalid(
                "integrity cannot be combined with column selectors",
            ));
        }
    }
    if !replica["changefeed_error_stuck_duration"].is_null()
        && int(&replica["changefeed_error_stuck_duration"]) < 1_800_000_000_000
    {
        return Err(Error::invalid(
            "changefeed error stuck duration is below 30 minutes",
        ));
    }
    let count = int(&replica["event_collector_batch_count"]);
    if count < 0 {
        return Err(Error::invalid(
            "invalid replica config, event-collector-batch-count must be set not smaller than 0",
        ));
    }
    if count > 8192 {
        // Preserve the pinned Go FastGenByArgs formatting, including its
        // unexpanded nested placeholder and extra argument suffix.
        return Err(Error::invalid(
            "invalid replica config, event-collector-batch-count must be set not larger than %d%!(EXTRA int=8192)",
        ));
    }
    if int(&replica["event_collector_batch_bytes"]) < 0 {
        return Err(Error::invalid(
            "invalid replica config, event-collector-batch-bytes must be set not smaller than 0",
        ));
    }
    Ok(Prepared {
        replica,
        uri,
        protocol,
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod pinned_batch_config_tests;

#[cfg(test)]
mod pinned_sink_config_tests;

#[cfg(test)]
mod pinned_sink_uri_tests;

#[cfg(test)]
mod pinned_sink_compatibility_tests;

#[cfg(test)]
mod pinned_storage_scheduler_tests;

#[cfg(test)]
mod pinned_routing_config_tests;

#[cfg(test)]
mod pinned_partial_config_tests;

#[cfg(test)]
mod pinned_redo_io_tests;
