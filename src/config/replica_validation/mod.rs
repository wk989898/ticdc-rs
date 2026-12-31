//! Native preflight config rules over the decoded API object. Storage checking
//! is supplied by the caller and awaited at its native position, before later
//! sync-point/scheduler/integrity rules. The CLI explicitly skips redo storage
//! I/O during local validation; API validation keeps the default check enabled.
use crate::{
    compat::{escape, uri::Uri},
    config_binding,
};
use serde_json::{json, Value};
use std::{fmt, future::Future};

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
    Some(match crate::filter::simple_lowercase(name).as_ref() {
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
fn parse_bool(bytes: &[u8]) -> Result<bool> {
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
        parse_bool(uri.get("enable-tidb-extension"))?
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
            return Err(Error::rule(
                "CDC:ErrSinkURIInvalid",
                "transaction-atomicity=ordered is unsupported. Build with --features sorter-txn for ordered SQL commits".to_owned(),
            ));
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
    if !value["ddl_dispatch_rule"].is_null() {
        DdlDispatchRule::parse(
            text(&value["ddl_dispatch_rule"]),
            &uri.scheme,
            parsed.unwrap_or_default(),
        )?;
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
                    escape::quote(expression)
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
    if !value["spool_disk_quota"].is_null() && int(&value["spool_disk_quota"]) <= 0 {
        return Err(Error::invalid(
            "consistent.spool-disk-quota must be positive",
        ));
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
    match replica["performance_mode"].as_str() {
        Some("") => replica["performance_mode"] = json!("throughput"),
        Some("throughput" | "low-latency") | None => {}
        Some(_) => return Err(Error::invalid("unknown performance mode")),
    }
    if replica["enable_active_active"] == true {
        return Err(Error::invalid("enable_active_active is unsupported"));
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
        // Preserve the reference FastGenByArgs formatting, including its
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
    crate::table_route::Isolation::from_replica(&replica)
        .map_err(|error| Error::invalid(error.to_string()))?;
    Ok(Prepared {
        replica,
        uri,
        protocol,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn region_per_span_adjustment_preserves_exact_original_inputs() {
        for (per_span, expected) in [(200, 100), (80, 80)] {
            let bound = config_binding::bind(json!({
                "sink_uri":"kafka://localhost:9092/test",
                "replica_config":{"sink":{"protocol":"open-protocol"},"scheduler":{
                    "enable_table_across_nodes":true,"region_threshold":100,
                    "region_count_per_span":per_span,"region_count_refresh_interval":300_000_000_000_u64,
                    "write_key_threshold":10_485_760,"scheduling_task_count_per_node":20,
                    "balance_score_threshold":20,"min_traffic_percentage":0.8,
                    "max_traffic_percentage":1.25,"enable_splittable_check":false
                }}
            }).to_string().as_bytes()).unwrap();
            let prepared = prepare(&bound, |_| async {
                Err(Error::invalid("unexpected storage callback"))
            })
            .await
            .unwrap();
            assert_eq!(
                prepared.replica["scheduler"]["region_count_per_span"],
                expected
            );
            assert_eq!(prepared.uri.scheme, "kafka");
        }
    }

    #[tokio::test]
    async fn native_replica_validation_without_storage_io() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/replica-validation-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 791);
        let mut failures = Vec::new();
        for case in cases.as_array().unwrap() {
            let bound = config_binding::bind(case["request"].to_string().as_bytes());
            if case["stage"] == "bind" {
                assert!(bound.is_err(), "{}", case["name"]);
                continue;
            }
            let result = prepare(&bound.unwrap(), |check| async move {
                assert!(!check.raw_uri.is_empty());
                assert!(!check.uri.scheme.is_empty());
                Ok(()) // Reference explicitly disables only this I/O boundary.
            })
            .await;
            let stage = result.as_ref().map(|_| "valid").unwrap_or_else(|e| e.stage);
            if case["stage"] != stage {
                failures.push(format!(
                    "{}: expected {}, got {:?}",
                    case["name"], case["stage"], result
                ));
                continue;
            }
            match result {
                Err(e) if e.stage == "validate" => {
                    if case["code"].as_str() != e.code {
                        failures.push(format!(
                            "{}: code {:?} vs {}",
                            case["name"], e.code, case["code"]
                        ));
                    }
                }
                Ok(config) => {
                    for (path, native) in case["adjustments"].as_object().unwrap() {
                        let actual = config.replica.pointer(path).unwrap_or(&Value::Null);
                        if actual != native {
                            failures.push(format!("{} {path}: {actual} vs {native}", case["name"]));
                        }
                    }
                    assert_eq!(case["protocol"], config.protocol);
                    assert_eq!(case["scheme"], config.uri.scheme);
                }
                _ => {}
            }
        }
        assert!(
            failures.is_empty(),
            "{} pure-config mismatches:\n{}",
            failures.len(),
            failures
                .iter()
                .take(20)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n")
        );
        println!(
            "matched {} native replica validation outcomes with storage I/O explicitly disabled",
            cases.as_array().unwrap().len()
        );
    }

    #[tokio::test]
    async fn storage_failure_precedes_later_sync_point_errors() {
        let raw = json!({"sink_uri":"mysql://localhost/","replica_config":{"consistent":{"level":"eventual","storage":"local:///owned-fixture"},"enable_sync_point":true,"sync_point_interval":"1s"}});
        let bound = config_binding::bind(raw.to_string().as_bytes()).unwrap();
        let error = prepare(&bound, |_| async {
            Err(Error::new(
                "storage",
                Some("fixture-storage-error"),
                "fixture unavailable",
            ))
        })
        .await
        .unwrap_err();
        assert_eq!(error.stage, "storage");
        let error = prepare(&bound, |_| async { Ok(()) }).await.unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrInvalidReplicaConfig"));
    }
}

#[cfg(test)]
mod pinned_batch_config_tests {
    // Replica configuration cases from TiCDC v8.5.8.
    use crate::{config_binding, replica_validation};
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-replica-batch-config-cases.json"
        ))
        .unwrap()
    }

    async fn validate(input: &Value, case: &Value) -> Result<(), replica_validation::Error> {
        let request = json!({"sink_uri":input["sink_uri"],"replica_config":{
        "event_collector_batch_count":case["count"],"event_collector_batch_bytes":case["bytes"]}});
        let bound = config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
        replica_validation::prepare(&bound, |_| async {
            panic!("unexpected storage callback for disabled consistency")
        })
        .await
        .map(|_| ())
    }

    #[tokio::test]
    async fn replica_batch_configuration_preserves_all_original_assertions() {
        let input = fixture();
        assert_eq!(input["maximum_count"], 8192);
        let originals = input["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["original"] == true)
            .collect::<Vec<_>>();
        assert_eq!(originals.len(), 7);
        for case in originals {
            let result = validate(&input, case).await;
            let contains = case["contains"].as_str().unwrap();
            if contains.is_empty() {
                result.unwrap();
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains(contains), "{}: {error}", case["name"]);
            }
        }
    }

    #[tokio::test]
    async fn replica_batch_diagnostics_preserve_native_messages_and_precedence() {
        let input = fixture();
        let cases = input["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 10);
        for case in cases {
            let actual = validate(&input, case)
                .await
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default();
            assert_eq!(actual, case["error"].as_str().unwrap(), "{}", case["name"]);
        }
    }
}

#[cfg(test)]
mod pinned_sink_config_tests {
    //! Original test calls observed from pinned TiCDC v8.5.8 without changing assertions.
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-sink-config-diagnostics.json"
        ))
        .unwrap()
    }

    fn assert_native_error(result: Result<()>, row: &Value) {
        match result {
            Ok(()) => assert_eq!(row["error"], "", "{}", row["test"]),
            Err(error) => {
                assert_eq!(error.to_string(), row["error"], "{}", row["test"]);
                let expected = if row["invalid_replica_config"] == true {
                    Some("CDC:ErrInvalidReplicaConfig")
                } else {
                    assert_eq!(row["invalid_sink_config"], true);
                    Some("CDC:ErrSinkInvalidConfig")
                };
                assert_eq!(error.code, expected, "{}", row["test"]);
            }
        }
    }

    #[test]
    fn csv_configuration_preserves_original_cases_and_errors() {
        let data = fixture();
        assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
        let rows: Vec<_> = data["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "csv")
            .collect();
        assert_eq!(rows.len(), 12);
        for row in rows {
            assert_eq!(row["root"], "TestValidateAndAdjustCSVConfig");
            let value = row["input"].clone();
            assert_native_error(csv(&value), row);
            assert_eq!(value, row["output"], "{}", row["test"]);
        }
    }

    #[test]
    fn large_message_configuration_preserves_original_calls_and_states() {
        let data = fixture();
        let mut validations = 0;
        let mut getters = 0;
        let mut roots = crate::compat::collections::BTreeSet::new();
        for row in data["observations"].as_array().unwrap() {
            if row["kind"] == "csv" {
                continue;
            }
            roots.insert(row["root"].as_str().unwrap());
            let mut value = row["input"].clone();
            if row["kind"] == "disabled" {
                assert_eq!(
                    large_message_disabled(&value),
                    row["disabled"].as_bool().unwrap(),
                    "{}",
                    row["test"]
                );
                getters += 1;
            } else {
                assert_eq!(row["kind"], "large");
                let uri = Uri::parse(row["request"]["sink_uri"].as_str().unwrap()).unwrap();
                assert_native_error(
                    large_message(&mut value, row["protocol"].as_str().unwrap(), &uri),
                    row,
                );
                assert_eq!(value, row["output"], "{}", row["test"]);
                validations += 1;
            }
        }
        assert_eq!((roots.len(), validations, getters), (9, 29, 7));
    }

    #[tokio::test]
    async fn sink_config_errors_survive_native_binding_and_prepare() {
        let data = fixture();
        let mut validations = 0;
        for row in data["observations"].as_array().unwrap() {
            if row["kind"] == "disabled" {
                continue;
            }
            let bound =
                config_binding::bind(&serde_json::to_vec(&row["request"]).unwrap()).unwrap();
            let result = prepare(&bound, |_| async {
                panic!("consistency is disabled in original sink configuration cases")
            })
            .await;
            match result {
                Ok(prepared) => {
                    assert_eq!(row["error"], "", "{}", row["test"]);
                    let actual = if row["kind"] == "csv" {
                        &prepared.replica["sink"]["csv"]
                    } else {
                        &prepared.replica["sink"]["kafka_config"]["large_message_handle"]
                    };
                    assert_eq!(actual, &row["output"], "{}", row["test"]);
                }
                Err(error) => {
                    assert_eq!(error.stage, "validate", "{}", row["test"]);
                    assert_native_error(Err(error), row);
                }
            }
            validations += 1;
        }
        assert_eq!(validations, 41);
    }
}

#[cfg(test)]
mod pinned_sink_uri_tests {
    //! Preserve observed native calls and URI precedence from the original tests.
    //! The transaction root includes validation and its following split getter.
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-sink-uri-cases.json"
        ))
        .unwrap()
    }

    fn assert_outcome<T>(result: Result<T>, value: &Value, row: &Value) {
        match result {
            Ok(_) => assert_eq!(row["error"], "", "{}", row["sink_uri"]),
            Err(error) => {
                assert_eq!(error.to_string(), row["error"], "{}", row["sink_uri"]);
                assert_eq!(error.code, row["code"].as_str(), "{}", row["sink_uri"]);
            }
        }
        assert_eq!(
            json!({"protocol": value["protocol"], "transaction_atomicity": value["transaction_atomicity"]}),
            row["output"],
            "{}",
            row["sink_uri"]
        );
    }

    #[test]
    fn sink_uri_preserves_protocol_precedence_and_native_errors() {
        let data = fixture();
        assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
        let mut count = 0;
        for row in data["observations"].as_array().unwrap() {
            if row["kind"] != "uri" {
                continue;
            }
            assert_eq!(row["root"], "TestValidateProtocol");
            let mut value = row["input"].clone();
            let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
            let result = sink_uri(&mut value, &uri);
            assert_outcome(result, &value, row);
            count += 1;
        }
        assert_eq!(count, 5);
    }

    #[test]
    fn transaction_validation_preserves_native_errors_and_state() {
        let data = fixture();
        let (mut adjustments, mut getters) = (0, 0);
        let mut previous_atomicity: Option<String> = None;
        for row in data["observations"].as_array().unwrap() {
            if row["root"] != "TestValidateTxnAtomicity" {
                continue;
            }
            if row["kind"] == "split" {
                let level = previous_atomicity
                    .take()
                    .expect("getter follows successful validation");
                assert_eq!(row["atomicity"], level);
                let split = AtomicityLevel(&level).should_split_txn();
                assert_eq!(row["split"], split);
                println!(
                    "SINK_CONFIG_ORIGINAL_WITNESS {}",
                    json!({
                        "root": row["root"], "sequence": row["sequence"], "kind": "split",
                        "atomicity": level, "split": split,
                    })
                );
                getters += 1;
                continue;
            }
            assert_eq!(row["kind"], "adjust");
            let mut value = row["input"].clone();
            let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
            let result = sink(&mut value, &uri);
            previous_atomicity = result
                .is_ok()
                .then(|| text(&value["transaction_atomicity"]).to_owned());
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            let code = result.as_ref().err().and_then(|error| error.code);
            assert_outcome(result, &value, row);
            println!(
                "SINK_CONFIG_ORIGINAL_WITNESS {}",
                json!({
                    "root": row["root"], "sequence": row["sequence"], "kind": "adjust",
                    "input": row["input"], "sink_uri": row["sink_uri"], "error": error, "code": code,
                    "output": {"protocol": value["protocol"], "transaction_atomicity": value["transaction_atomicity"]},
                })
            );
            adjustments += 1;
        }
        assert_eq!((adjustments, getters), (15, 7));
    }

    #[tokio::test]
    async fn sink_uri_diagnostics_survive_complete_native_binding() {
        let data = fixture();
        let mut count = 0;
        for row in data["observations"].as_array().unwrap() {
            if row["kind"] == "split" {
                continue;
            }
            let request = json!({
                "sink_uri": row["sink_uri"],
                "replica_config": {"sink": row["input"]},
            });
            let bound = config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let result = prepare(&bound, |_| async {
                panic!("original sink-URI cases disable consistency storage checks")
            })
            .await;
            match result {
                Ok(prepared) => assert_outcome(Ok(()), &prepared.replica["sink"], row),
                Err(error) => {
                    assert_eq!(error.stage, "validate");
                    // Original URI parsing mutates the sink before reporting errors.
                    // The public prepare call returns only the error in this case.
                    assert_eq!(error.to_string(), row["error"], "{}", row["sink_uri"]);
                    assert_eq!(error.code, row["code"].as_str(), "{}", row["sink_uri"]);
                }
            }
            count += 1;
        }
        assert_eq!(count, 20);
    }
}

#[cfg(test)]
mod pinned_sink_compatibility_tests {
    //! Original config-method observations, plus pointer and storage check ordering.
    use super::*;
    use sink_uri_parameters::check_compatibility;

    #[test]
    fn sink_update_compatibility_preserves_all_four_original_cases() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-sink-update-bootstrap-cases.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        let mut count = 0;
        for row in fixture["observations"].as_array().unwrap() {
            if row["root"] != "TestCheckCompatibilityWithSinkURI" {
                continue;
            }
            assert_eq!(row["kind"], "compatibility");
            let mut value = row["input"].clone();
            let previous = row["previous_input"].clone();
            let result =
                check_compatibility(&mut value, &previous, row["sink_uri"].as_str().unwrap());
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            let code = result.as_ref().err().and_then(|error| error.code);
            assert_eq!(error, row["error"]);
            assert_eq!(code, row["code"].as_str());
            assert_eq!(value, row["output"]);
            assert_eq!(previous, row["previous_output"]);
            println!(
                "SINK_CONFIG_ORIGINAL_WITNESS {}",
                json!({
                    "root": row["root"], "sequence": row["sequence"], "kind": "compatibility",
                    "input": row["input"], "previous_input": row["previous_input"], "sink_uri": row["sink_uri"],
                    "error": error, "code": code, "output": value, "previous_output": previous,
                })
            );
            count += 1;
        }
        assert_eq!(count, 4);
    }

    fn conflict_parameters(error: &str) -> (Vec<&str>, Vec<&str>) {
        let message = error
            .strip_prefix("[CDC:ErrIncompatibleSinkConfig]incompatible configuration in sink uri(")
            .unwrap();
        let message = message
            .strip_suffix("), please try to update the configuration only through sink uri")
            .unwrap();
        let (uri, file) = message.split_once(") and config file(").unwrap();
        let mut uri: Vec<_> = uri.split(", ").collect();
        let mut file: Vec<_> = file.split(", ").collect();
        uri.sort_unstable();
        file.sort_unstable();
        (uri, file)
    }

    #[test]
    fn scalar_pointer_and_storage_path_edges_match_all_2466_cases() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/sink-compatibility-edge-native.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        assert_eq!(fixture["original_root_credit"], 0);
        let rows = fixture["observations"].as_array().unwrap();
        assert_eq!(rows.len(), 2466);
        let (mut conflicts, mut invalid) = (0, 0);
        for row in rows {
            let mut value = row["input"].clone();
            let previous = row["previous_input"].clone();
            let result =
                check_compatibility(&mut value, &previous, row["sink_uri"].as_str().unwrap());
            let error = result
                .as_ref()
                .err()
                .map(ToString::to_string)
                .unwrap_or_default();
            let code = result.as_ref().err().and_then(|error| error.code);
            assert_eq!(code, row["code"].as_str(), "{}", row["name"]);
            if code == Some("CDC:ErrIncompatibleSinkConfig") {
                // TiCDC renders these two parameter maps in nondeterministic order.
                assert_eq!(
                    conflict_parameters(&error),
                    conflict_parameters(row["error"].as_str().unwrap()),
                    "{}",
                    row["name"]
                );
                conflicts += 1;
            } else {
                assert_eq!(error, row["error"], "{}", row["name"]);
                invalid += usize::from(code.is_some());
            }
            assert_eq!(value, row["output"], "{}", row["name"]);
            assert_eq!(previous, row["previous_output"], "{}", row["name"]);
        }
        println!(
            "SINK_CONFIG_EDGE_WITNESS {}",
            json!({"cases": rows.len(), "conflicts": conflicts, "invalid_uri": invalid})
        );
    }

    #[tokio::test]
    async fn creation_keeps_uri_precedence_while_config_compatibility_reports_conflict() {
        let request = json!({"sink_uri": "kafka://host/events?protocol=canal-json", "replica_config": {"sink": {"protocol": "simple"}}});
        let prepared = prepare(&request, |_| async {
            panic!("no consistency check expected")
        })
        .await
        .unwrap();
        assert_eq!(prepared.protocol, "canal-json");
        let mut value = request["replica_config"]["sink"].clone();
        let error = check_compatibility(
            &mut value,
            &prepared.replica["sink"],
            request["sink_uri"].as_str().unwrap(),
        )
        .unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrIncompatibleSinkConfig"));
        assert_eq!(value["protocol"], "canal-json");
    }
}

#[cfg(test)]
mod pinned_storage_scheduler_tests {
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-storage-scheduler-cases.json"
        ))
        .unwrap()
    }

    fn observations<'a>(native: &'a Value, root: &str) -> Vec<&'a Value> {
        native["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == root)
            .collect()
    }

    // This is a field-name projection using the existing generated TiCDC contract.
    // Validation and every adjustment still run in the production functions.
    fn project(value: &Value, schema: &Value) -> Value {
        if value.is_null() {
            return Value::Null;
        }
        match schema["kind"].as_str().unwrap() {
            "struct" => Value::Object(
                value
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(name, value)| {
                        let field = &schema["fields"][name];
                        assert!(
                            !field.is_null(),
                            "unmapped TiCDC configuration field {name}"
                        );
                        (
                            field["json"].as_str().unwrap().to_owned(),
                            project(value, field),
                        )
                    })
                    .collect(),
            ),
            "slice" => Value::Array(
                value
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| project(value, &schema["element"]))
                    .collect(),
            ),
            _ => value.clone(),
        }
    }

    #[tokio::test]
    async fn storage_index_width_repeats_full_validation() {
        let native = fixture();
        let rows = observations(&native, "TestValidateAndAdjustStorageConfig");
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0]["kind"], "default");
        let uri = rows[1]["sink_uri"].as_str().unwrap();
        assert_eq!(uri, "s3://bucket?protocol=csv");
        let mut replica = config_binding::replica_defaults();
        assert!(replica["sink"]["file_index_width"].is_null());
        for (index, row) in rows[1..].iter().enumerate() {
            assert_eq!(row["kind"], "adjust");
            assert_eq!(row["sequence"], index + 2);
            assert_eq!(row["sink_uri"], uri);
            if index == 2 {
                // Preserve the original test's explicit pointer assignment.
                replica["sink"]["file_index_width"] = json!(16);
            }
            assert_eq!(
                replica["sink"]["file_index_width"].as_i64(),
                row["input"]["sink"]["file-index-digit"].as_i64()
            );
            let bound = config_binding::bind(
                &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica})).unwrap(),
            )
            .unwrap();
            let prepared = prepare(&bound, |_| async {
                panic!("disabled consistency must not open a storage check")
            })
            .await;
            assert_eq!(
                prepared
                    .as_ref()
                    .err()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                row["error"].as_str().unwrap()
            );
            replica = prepared.unwrap().replica;
            assert_eq!(
                replica["sink"]["file_index_width"],
                row["output"]["sink"]["file-index-digit"]
            );
        }
        assert_eq!(replica["sink"]["file_index_width"], 16);
    }

    #[test]
    fn scheduler_default_preserves_present_false_value() {
        let native = fixture();
        let rows = observations(
            &native,
            "TestReplicaConfig_EnableSplittableCheck_DefaultValue",
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["kind"], "default");
        let config = config_binding::replica_defaults();
        assert!(config["scheduler"].is_object());
        assert!(rows[0]["output"]["scheduler"].is_object());
        assert_eq!(config["scheduler"]["enable_splittable_check"], false);
        assert_eq!(
            config["scheduler"]["enable_splittable_check"],
            rows[0]["output"]["scheduler"]["enable-splittable-check"]
        );
    }

    #[test]
    fn scheduler_adjustment_stage_preserves_all_original_calls() {
        let native = fixture();
        let schema: Value =
            serde_json::from_str(include_str!("../native_toml/native_toml_schema.json")).unwrap();
        let schema = &schema["schema"]["fields"]["scheduler"];
        let rows = observations(
            &native,
            "TestReplicaConfig_EnableSplittableCheck_AutoAdjust",
        );
        assert_eq!(rows.len(), 8);
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row["kind"], "adjust");
            assert_eq!(row["sequence"], index + 1);
            let mut value = project(&row["input"]["scheduler"], schema);
            let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
            let actual = scheduler(&mut value, &uri);
            assert_eq!(
                actual
                    .err()
                    .map(|error| error.to_string())
                    .unwrap_or_default(),
                row["error"].as_str().unwrap(),
                "{}",
                row["test"]
            );
            assert_eq!(value, project(&row["output"]["scheduler"], schema));
            if index == 5 {
                // The raw nil pointer survives; GetOrZero in the upstream assertion is false.
                assert!(value["enable_splittable_check"].is_null());
            }
        }
    }
}

#[cfg(test)]
mod pinned_routing_config_tests {
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-routing-config-cases.json"
        ))
        .unwrap()
    }

    fn rows(root: &str) -> Vec<Value> {
        fixture()["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == root)
            .cloned()
            .collect()
    }

    fn outcome(result: Result<()>, row: &Value) {
        match result {
            Ok(()) => {
                assert_eq!(row["error"], "");
                assert!(row["code"].is_null());
            }
            Err(error) => {
                assert_eq!(
                    error.to_string(),
                    row["error"].as_str().unwrap(),
                    "{}",
                    row["test"]
                );
                assert_eq!(error.code, row["code"].as_str());
            }
        }
    }

    #[test]
    fn table_route_preserves_every_original_result_and_field() {
        let cases = rows("TestValidateTableRoute");
        assert_eq!(cases.len(), 3);
        for row in cases {
            let sink = json!({"dispatchers":row["rules_before"]});
            outcome(validate_table_route(&sink), &row);
            assert_eq!(sink["dispatchers"], row["rules_after"]);
        }
    }

    #[test]
    fn routing_expression_accepts_every_original_literal_and_placeholder() {
        let cases = rows("TestValidateRoutingExpression");
        assert_eq!(cases.len(), 14);
        for row in cases {
            outcome(
                validate_routing_expression(
                    row["field"].as_str().unwrap(),
                    row["expression"].as_str().unwrap(),
                ),
                &row,
            );
        }
    }

    #[test]
    fn routing_expression_rejects_every_original_invalid_expression_with_native_code() {
        let cases = rows("TestValidateRoutingExpressionRejectsInvalidExpressions");
        assert_eq!(cases.len(), 11);
        for row in cases {
            let error = validate_routing_expression(
                row["field"].as_str().unwrap(),
                row["expression"].as_str().unwrap(),
            )
            .unwrap_err();
            assert_eq!(error.code, Some("CDC:ErrInvalidTableRoutingRule"));
            outcome(Err(error), &row);
        }
    }

    #[test]
    fn routing_error_arguments_preserve_reference_unicode_and_control_diagnostics() {
        let cases = rows("TestCodexRoutingQuotationSupplement");
        assert_eq!(cases.len(), 18);
        for row in cases {
            outcome(
                validate_routing_expression(
                    row["field"].as_str().unwrap(),
                    row["expression"].as_str().unwrap(),
                ),
                &row,
            );
        }
    }

    #[test]
    fn routing_quoted_bytes_preserve_controls_unicode_and_invalid_utf8() {
        use base64::Engine;
        let quotation: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/routing-string-quotation.json"
        ))
        .unwrap();
        let cases = quotation["quote_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 7);
        for row in cases {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(row["bytes"].as_str().unwrap())
                .unwrap();
            assert_eq!(escape::quote_bytes(&bytes), row["quoted"].as_str().unwrap());
        }
    }

    #[tokio::test]
    async fn routing_field_errors_survive_complete_native_request_validation() {
        let cases = rows("TestValidateTableRoute");
        assert_eq!(cases.len(), 3);
        for row in cases {
            let request = json!({"sink_uri":"mysql://localhost:3306/test", "replica_config":{"sink":{"dispatchers":row["rules_before"]}}});
            let bound = config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let result = prepare(&bound, |_| async {
                panic!("routing validation must not open storage")
            })
            .await;
            outcome(result.map(|_| ()), &row);
        }
    }
}

#[cfg(test)]
mod pinned_partial_config_tests {
    //! Exact partial ReplicaConfig inputs from the original full validation root.
    use super::*;

    fn project_scheduler(value: &Value, schema: &Value) -> Value {
        if value.is_null() {
            return Value::Null;
        }
        Value::Object(
            value
                .as_object()
                .unwrap()
                .iter()
                .map(|(name, value)| {
                    let field = &schema["fields"][name];
                    assert!(!field.is_null(), "unknown scheduler field {name}");
                    (field["json"].as_str().unwrap().to_owned(), value.clone())
                })
                .collect(),
        )
    }

    fn project(value: &Value) -> Value {
        let schema: Value =
            serde_json::from_str(include_str!("../native_toml/native_toml_schema.json")).unwrap();
        Value::Object(
            value
                .as_object()
                .unwrap()
                .iter()
                .map(|(name, value)| {
                    let (name, value) = match name.as_str() {
                        "scheduler" => (
                            "scheduler",
                            project_scheduler(value, &schema["schema"]["fields"]["scheduler"]),
                        ),
                        "memory-quota" => ("memory_quota", value.clone()),
                        "enable-table-monitor" => ("enable_table_monitor", value.clone()),
                        "integrity" => {
                            assert!(value.is_null());
                            ("integrity", Value::Null)
                        }
                        "sql-mode" => ("sql_mode", value.clone()),
                        other => panic!("unmapped original partial-config field {other}"),
                    };
                    (name.to_owned(), value)
                })
                .collect(),
        )
    }

    #[tokio::test]
    async fn original_splittable_adjustment_validates_complete_partial_configs() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-storage-scheduler-cases.json"
        ))
        .unwrap();
        let rows = fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["root"] == "TestReplicaConfig_EnableSplittableCheck_AutoAdjust")
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), 8);
        for row in rows {
            assert_eq!(row["error"], "");
            let input = project(&row["input"]);
            assert!(input["sink"].is_null() && input["consistent"].is_null());
            let uri = Uri::parse(row["sink_uri"].as_str().unwrap()).unwrap();
            let prepared = validate_and_adjust(input, uri, |_| async {
                panic!("the original partial config has no consistency storage")
            })
            .await
            .unwrap();
            assert_eq!(prepared.replica, project(&row["output"]), "{}", row["test"]);
            assert!(prepared.protocol.is_empty());
            assert!(!prepared.replica.as_object().unwrap().contains_key("sink"));
            assert!(!prepared
                .replica
                .as_object()
                .unwrap()
                .contains_key("consistent"));
            println!(
                "PINNED_PARTIAL_REPLICA {}",
                json!({"test":row["test"],
            "sequence":row["sequence"],"output":prepared.replica,"completed":true})
            );
        }
        // API requests still populate their own defaults before validation.
        let request = config_binding::bind(
            br#"{"sink_uri":"kafka://localhost:9092/test","replica_config":{}}"#,
        )
        .unwrap();
        let api = prepare(&request, |_| async {
            panic!("default consistency is disabled")
        })
        .await
        .unwrap_err();
        assert_eq!(api.code, Some("CDC:ErrSinkUnknownProtocol"));
        // Native FixScheduler fills a nil scheduler without applying the separate
        // explicit-scheduler SQL adjustment to that freshly supplied default.
        let empty = validate_and_adjust(
            json!({}),
            Uri::parse("mysql://localhost/").unwrap(),
            |_| async { panic!("nil consistency must not call storage") },
        )
        .await
        .unwrap();
        assert_eq!(empty.replica["memory_quota"], 1_073_741_824_u64);
        assert_eq!(
            empty.replica["scheduler"],
            config_binding::replica_defaults()["scheduler"]
        );
        assert_eq!(empty.replica["scheduler"]["enable_splittable_check"], false);
        assert!(!empty.replica.as_object().unwrap().contains_key("integrity"));
        let sync = validate_and_adjust(
            json!({"enable_sync_point":true}),
            Uri::parse("mysql://localhost/").unwrap(),
            |_| async { panic!("nil consistency must not call storage") },
        )
        .await
        .unwrap();
        assert!(!sync
            .replica
            .as_object()
            .unwrap()
            .contains_key("sync_point_interval"));
        assert!(!sync
            .replica
            .as_object()
            .unwrap()
            .contains_key("sync_point_retention"));
        for (uri, config) in [
            ("kafka://localhost/test", json!({"enable_sync_point":true})),
            (
                "mysql://localhost/",
                json!({"enable_sync_point":true,"sync_point_interval":1}),
            ),
            (
                "mysql://localhost/",
                json!({"enable_sync_point":true,"sync_point_retention":1}),
            ),
        ] {
            let error = validate_and_adjust(config, Uri::parse(uri).unwrap(), |_| async {
                panic!("nil consistency must not call storage")
            })
            .await
            .unwrap_err();
            assert_eq!(error.code, Some("CDC:ErrInvalidReplicaConfig"));
        }
    }
}

#[cfg(test)]
mod pinned_redo_io_tests {
    //! The reference ReplicaConfig and redo storage-option assertions.
    use super::*;

    fn reference(name: &str) -> Value {
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/redo-io-options-native.json"
        ))
        .unwrap();
        rows.into_iter().find(|row| row["name"] == name).unwrap()
    }

    fn witness(name: &str, result: &Result<()>, fields: Value) {
        let mut row = json!({
            "name":name, "success":result.is_ok(),
            "code":result.as_ref().err().and_then(|error| error.code),
        });
        for (key, value) in fields.as_object().unwrap() {
            row[key] = value.clone();
        }
        let expected = reference(name);
        for (key, value) in row.as_object().unwrap() {
            assert_eq!(expected[key], *value, "{name}.{key}");
        }
        println!("REDO_IO_WITNESS {}", row);
    }

    fn config(storage: &str) -> Value {
        let mut replica = config_binding::replica_defaults();
        replica["consistent"]["level"] = json!("eventual");
        replica["consistent"]["storage"] = json!(storage);
        replica
    }

    #[test]
    fn original_replica_redo_io_check_defaults_to_enabled() {
        let option = RedoIoCheck::default();
        assert!(option.enabled());
        witness(
            "default-value",
            &Ok(()),
            json!({"enabled":option.enabled()}),
        );
    }

    #[tokio::test]
    async fn original_replica_redo_io_default_checks_missing_s3_bucket() {
        let uri = Uri::parse("blackhole://");
        assert!(uri.is_ok());
        let result = validate_and_adjust(
            config("s3:///redo-test-no-bucket"),
            uri.unwrap(),
            crate::preflight_storage::check,
        )
        .await;
        assert!(result.is_err());
        witness(
            "config-default",
            &result.map(|_| ()),
            json!({"level":"eventual","storage":"s3:///redo-test-no-bucket"}),
        );
    }

    #[tokio::test]
    async fn original_replica_redo_io_check_can_be_disabled_for_cli() {
        let uri = Uri::parse("blackhole://");
        assert!(uri.is_ok());
        let result = validate_and_adjust_with_options(
            config("s3:///redo-test-no-bucket"),
            uri.unwrap(),
            RedoIoCheck::CLI,
            crate::preflight_storage::check,
        )
        .await;
        assert!(result.is_ok());
        let adjusted = result.as_ref().unwrap();
        witness(
            "config-disabled",
            &Ok(()),
            json!({"level":adjusted.replica["consistent"]["level"],
               "storage":adjusted.replica["consistent"]["storage"]}),
        );
    }

    #[tokio::test]
    async fn original_redo_storage_options_skip_only_io_check() {
        let raw = "s3:///redo-test-no-bucket";
        let parsed = Uri::parse(raw);
        assert!(parsed.is_ok());
        let uri = parsed.unwrap();
        let result = validate_redo_storage(
            StorageCheck {
                raw_uri: raw.into(),
                uri,
            },
            false,
            crate::preflight_storage::check,
        )
        .await;
        assert!(result.is_ok());
        witness("redo-disabled", &result, json!({}));
        let result = validate_redo_storage(
            StorageCheck {
                raw_uri: raw.into(),
                uri: Uri::parse(raw).unwrap(),
            },
            true,
            crate::preflight_storage::check,
        )
        .await;
        assert!(result.is_err());
        witness("redo-enabled", &result, json!({}));
    }

    #[tokio::test]
    async fn native_redo_io_nil_and_disabled_options_preserve_structural_checks() {
        for key in [
            "EnableRedoIOCheck",
            "enable_redo_io_check",
            "enable-redo-io-check",
        ] {
            let mut replica = config("s3:///redo-test-no-bucket");
            replica[key] = json!(false);
            let bound = config_binding::bind(
                json!({"sink_uri":"blackhole://","replica_config":replica})
                    .to_string()
                    .as_bytes(),
            )
            .unwrap();
            let result = prepare(&bound, crate::preflight_storage::check).await;
            assert_eq!(
                result.unwrap_err().code,
                Some("CDC:ErrStorageInitialize"),
                "the public API must not accept internal option {key}"
            );
        }
        let option = RedoIoCheck(None);
        assert!(option.enabled());
        let result = validate_and_adjust_with_options(
            config("s3:///redo-test-no-bucket"),
            Uri::parse("blackhole://").unwrap(),
            option,
            crate::preflight_storage::check,
        )
        .await;
        witness(
            "config-nil",
            &result.map(|_| ()),
            json!({"level":"eventual","storage":"s3:///redo-test-no-bucket"}),
        );
        for (flag, option) in [
            ("default", RedoIoCheck::default()),
            ("disabled", RedoIoCheck::CLI),
            ("nil", RedoIoCheck(None)),
        ] {
            for kind in ["unsupported", "malformed", "compression", "blackhole"] {
                let raw = match kind {
                    "unsupported" => "unsupported:///redo",
                    "malformed" => "s3://bucket/%zz",
                    _ => "blackhole://",
                };
                let mut replica = config(raw);
                if kind == "compression" {
                    replica["consistent"]["compression"] = json!("snappy");
                }
                let result = validate_and_adjust_with_options(
                    replica,
                    Uri::parse("blackhole://").unwrap(),
                    option,
                    |_| async { Err(Error::invalid("unexpected external I/O")) },
                )
                .await;
                witness(
                    &format!("edge-{flag}-{kind}"),
                    &result.map(|_| ()),
                    json!({}),
                );
            }
        }
    }
}
