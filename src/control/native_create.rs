//! Persisted native create configuration and its projection into current workers.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub(crate) const VERSION: &str = concat!("v", env!("CARGO_PKG_VERSION"), "+ticdc-rs");

pub(crate) fn is_project_version(version: &str) -> bool {
    version.ends_with("+ticdc-rs") || version.contains("-rust.")
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Feed {
    // Read the old per-feed marker only for recovery and upgrade validation.
    // New feeds inherit the build feature and omit this field.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ordered_transactions: bool,
    pub sink_uri: String,
    pub downstream: Option<String>,
    pub replica: Value,
    pub created_at: String,
    pub gid: Gid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epoch: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub creator_version: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Gid {
    pub low: u64,
    pub high: u64,
}
impl Gid {
    pub fn new() -> Self {
        let id = uuid::Uuid::new_v4();
        let bytes = id.as_bytes();
        Self {
            low: u64::from_le_bytes(bytes[..8].try_into().unwrap()),
            high: u64::from_le_bytes(bytes[8..].try_into().unwrap()),
        }
    }
    pub fn name(&self) -> String {
        format!("{}{}", self.low, self.high)
    }

    pub(crate) fn admission_key(&self) -> String {
        format!("{:016x}{:016x}", self.high, self.low)
    }
}

pub(crate) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .split('-')
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric()))
}

pub(crate) fn filter(replica: &Value) -> Result<crate::filter::Spec> {
    let rules = replica["filter"]["rules"]
        .as_array()
        .filter(|a| !a.is_empty())
        .map(|a| {
            a.iter()
                .map(|s| s.as_str().context("invalid filter rule").map(str::to_owned))
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?
        .unwrap_or_else(|| vec!["*.*".into()]);
    let spec = crate::filter::Spec {
        rules,
        case_sensitive: replica["case_sensitive"].as_bool().unwrap_or(false),
    };
    spec.compile()?;
    Ok(spec)
}

// New-architecture dispatcher_manager selects the flag for Kafka and storage.
// Pulsar does not select a raw-change flag in the pinned version.
fn raw_config_key(uri: &str) -> Option<&'static str> {
    if crate::kafka::is_kafka(uri) {
        Some("kafka_config")
    } else if crate::storage::is_storage(uri) {
        Some("cloud_storage_config")
    } else {
        None
    }
}
pub(crate) fn raw_change_event(replica: &Value, uri: &str) -> bool {
    raw_config_key(uri).is_some_and(|key| {
        replica["sink"][key]["output_raw_change_event"]
            .as_bool()
            .unwrap_or(false)
    })
}
fn raw_config_only(value: &Value, baseline: &Value) -> bool {
    let Some(fields) = value.as_object() else {
        return false;
    };
    let supplied = fields;
    fields.iter().all(|(key, value)| {
        if key == "output_raw_change_event" {
            value.is_null() || value.is_boolean()
        } else {
            value.is_null() || baseline.get(key) == Some(value)
        }
    }) && baseline.as_object().is_none_or(|fields| {
        fields.iter().all(|(key, value)| {
            key == "output_raw_change_event" || value.is_null() || Some(value) == supplied.get(key)
        })
    })
}

impl Feed {
    pub(crate) fn validate_ordering(&self, redo: bool) -> Result<()> {
        ensure!(
            self.ordered_transactions
                == crate::replica_validation::ordered_transactions(&self.replica),
            "ordered transaction marker differs from replica configuration"
        );
        validate_ordered(&self.replica, &self.sink_uri, redo)
    }
}

pub(crate) fn txn_order_tables(replica: &Value) -> Result<Option<crate::filter::Filter>> {
    let Some(rules) = replica["sink"]["mysql_config"]["txn_order_tables"]
        .as_array()
        .filter(|r| !r.is_empty())
    else {
        return Ok(None);
    };
    let spec = crate::filter::Spec {
        rules: serde_json::from_value(Value::Array(rules.clone()))?,
        case_sensitive: replica["case_sensitive"] == true,
    };
    Ok(Some(spec.compile_catalog()?))
}

fn validate_ordered(replica: &Value, uri: &str, redo: bool) -> Result<()> {
    if txn_order_tables(replica)?.is_some() {
        ensure!(
            crate::sql_sink::is_sql(uri),
            "txn-order-tables requires a SQL sink"
        );
        ensure!(
            replica["scheduler"]["enable_table_across_nodes"] != true,
            "txn-order-tables cannot be used with scheduler.enable-table-across-nodes=true"
        );
    }
    if crate::replica_validation::ordered_transactions(replica)
        || crate::sorter::SORTER_TXN && crate::sql_sink::is_sql(uri)
    {
        ensure!(
            crate::sql_sink::is_sql(uri) && !redo,
            "ordered transactions require a MySQL or TiDB sink without redo"
        );
        ensure!(
            replica["scheduler"]["enable_table_across_nodes"] != true,
            "ordered transactions require scheduler.enable-table-across-nodes=false"
        );
    }
    Ok(())
}

// Preserve validated settings in their native representation. Do not accept a
// semantic option whose execution the current worker cannot yet provide.
pub(crate) async fn runtime_guard(replica: &Value, uri: &str) -> Result<()> {
    if crate::kafka::is_kafka(uri) {
        let parsed = crate::compat::uri::Uri::parse(uri)?;
        crate::kafka::retry::configured(&parsed)?;
        crate::kafka::acks::Bound::bind(&parsed)?;
        crate::kafka::sasl::bind(&parsed)?;
        crate::kafka::topic_dimensions::Bound::bind(&parsed)?
            .configured(Some(&replica["sink"]["kafka_config"]))?;
    }
    let blackhole = uri.starts_with("blackhole://");
    let mut defaults = crate::config_binding::replica_defaults();
    if crate::kafka::is_kafka(uri) || crate::storage::is_storage(uri) {
        // The execution baseline uses the effective protocol even when it was
        // supplied only by the file/API config rather than the URI.
        defaults["sink"]["protocol"] = replica["sink"]["protocol"].clone();
    }
    let redo = redo(replica, uri)?;
    validate_ordered(replica, uri, redo.is_some())?;
    if let Some(redo) = &redo {
        defaults["consistent"]["level"] = json!("eventual");
        defaults["consistent"]["storage"] = json!(redo.storage);
        defaults["consistent"]["compression"] = json!(redo.compression);
        defaults["consistent"]["flush_concurrency"] = json!(redo.flush_concurrency);
        if let Some(quota) = replica["consistent"].get("spool_disk_quota") {
            defaults["consistent"]["spool_disk_quota"] = quota.clone();
        }
        defaults["consistent"]["flush_interval"] = replica["consistent"]["flush_interval"].clone();
    }
    if blackhole
        || crate::sql_sink::is_sql(uri)
        || crate::kafka::is_kafka(uri)
        || crate::pulsar::is_pulsar(uri)
        || crate::storage::is_storage(uri)
    {
        defaults["scheduler"]["enable_table_across_nodes"] =
            replica["scheduler"]["enable_table_across_nodes"].clone();
        // Preserve the normalized eligibility policy as well as the supported
        // limits. SQL validation can force the check on; MQ retains an explicit
        // value. Maintainer projection still gates execution on across-node.
        for key in [
            "enable_splittable_check",
            "region_threshold",
            "region_count_per_span",
            "force_split",
            "write_key_threshold",
            "balance_score_threshold",
            "min_traffic_percentage",
            "max_traffic_percentage",
            "region_count_refresh_interval",
            "scheduling_task_count_per_node",
        ] {
            defaults["scheduler"][key] = replica["scheduler"][key].clone();
        }
    }
    let baseline = crate::replica_validation::prepare(
        &json!({"sink_uri":uri,"replica_config":defaults}),
        |_| async { Ok(()) },
    )
    .await?
    .replica;
    if crate::syncpoint::Spec::from_replica(replica)?.is_some() {
        ensure!(
            crate::sql_sink::is_sql(uri),
            "syncpoint execution requires a SQL sink"
        );
    }
    // The pinned new architecture retains enable_table_monitor without an
    // execution consumer. Its legacy check_gc_safe_point flag is also retained;
    // Native create/resume always perform Source GC safety checks.
    crate::source::collector_batch::Spec::from_replica(replica)?;
    for key in ["mounter", "scheduler"] {
        if key == "mounter"
            || blackhole
                && key == "scheduler"
                && replica["scheduler"]["enable_table_across_nodes"] != true
        {
            // Pinned new-architecture mounters use global concurrency. The
            // per-feed scheduler tuning is inactive when across-node is off.
            continue;
        }
        ensure!(
            replica[key] == baseline[key],
            "execution of customized replica_config.{key} is not yet implemented"
        );
    }
    let filter = crate::event_filter::Spec::from_replica(replica)?;
    if !crate::kafka::is_kafka(uri)
        && filter
            .event_filters
            .iter()
            .any(|r| !r.ignore_update_only_columns.is_empty())
    {
        log::warn!("ignore-update-only-columns only takes effect for Kafka sinks");
    }
    filter.compile()?;
    // ignore_ineligible_table controls API admission only. Source baselines and
    // subsequent discovery use force_replicate for table eligibility.
    for (key, value) in replica["sink"].as_object().context("missing sink config")? {
        if blackhole {
            // Blackhole.New consumes callbacks without constructing any sink
            // encoder, dispatcher router, column selector, or SQL connection.
            continue;
        }
        // A shared configuration can contain options for several sinks.
        // SQL delivery never constructs either message broker client.
        if crate::sql_sink::is_sql(uri) && matches!(key.as_str(), "kafka_config" | "pulsar_config")
        {
            continue;
        }
        if crate::storage::is_storage(uri) {
            let supported = match key.as_str() {
                "protocol"
                | "terminator"
                | "date_separator"
                | "enable_partition_separator"
                | "file_index_width"
                | "only_output_updated_columns"
                | "content_compatible" => true,
                "csv" => {
                    replica["sink"]["protocol"] != "csv"
                        || value.as_object().is_some_and(|fields| {
                            fields.iter().all(|(name, value)| {
                                matches!(
                                    name.as_str(),
                                    "delimiter"
                                        | "quote"
                                        | "null"
                                        | "include_commit_ts"
                                        | "output_old_value"
                                        | "output_field_header"
                                        | "binary_encoding_method"
                                ) || value.is_null()
                                    || baseline["sink"]["csv"][name] == *value
                            })
                        })
                }
                "cloud_storage_config" => {
                    let mut remaining = value.clone();
                    if let Some(fields) = remaining.as_object_mut() {
                        for name in [
                            "file_size",
                            "output_column_id",
                            "use_table_id_as_path",
                            "flush_interval",
                            "file_expiration_days",
                            "file_cleanup_cron_spec",
                        ] {
                            fields.remove(name);
                        }
                    }
                    raw_config_only(&remaining, &baseline["sink"][key])
                }
                _ => false,
            };
            if supported {
                crate::storage::Spec::native(uri, replica)?;
                continue;
            }
        }
        if key == "advance_timeout" {
            // Retained by the native v2 API even for sinks that do not use it.
            continue;
        }
        if key == "ddl_dispatch_rule" && crate::kafka::is_kafka(uri) && !value.is_null() {
            crate::kafka::Spec::parse_native(uri, replica)?;
            continue;
        }
        if key == "dispatchers" && (crate::kafka::is_kafka(uri) || crate::pulsar::is_pulsar(uri)) {
            if let Some(spec) = crate::mq_route::Spec::from_replica(replica)? {
                spec.compile(crate::pulsar::is_pulsar(uri))?;
            }
            continue;
        }
        if matches!(
            key.as_str(),
            "delete_only_output_handle_key_columns"
                | "only_output_updated_columns"
                | "content_compatible"
        ) && (crate::kafka::is_kafka(uri) || crate::pulsar::is_pulsar(uri))
            && replica["sink"]["protocol"] == "canal-json"
        {
            crate::mq::Spec::native(uri, replica)?;
            continue;
        }
        if key == "dispatchers" && crate::storage::is_storage(uri) {
            crate::table_route::Spec::from_replica(replica)?;
            continue;
        }
        if key == "dispatchers" && crate::sql_sink::is_sql(uri) {
            // SQL delivery projects names while retaining Source keys/jobs.
            // Broker routing options are separate semantics, even when they
            // share the same native dispatcher structure.
            ensure!(
                value.is_null()
                    || value.as_array().is_some_and(|rules| rules.iter().all(|rule| {
                        rule.as_object().is_some_and(|fields| fields.iter().all(|(name, value)| {
                            match name.as_str() {
                                "matcher" | "target-schema" | "target-table" => true,
                                "topic" | "partition" | "index" => value.is_null() || value.as_str() == Some(""),
                                "columns" => value.is_null() || value.as_array().is_some_and(Vec::is_empty),
                                _ => false,
                            }
                        }))
                    })),
                "execution of non-table-routing replica_config.sink.dispatchers is not yet implemented"
            );
            crate::table_route::Spec::from_replica(replica)?;
            continue;
        }
        if crate::sql_sink::is_sql(uri)
            && (key == "safe_mode" || key == "transaction_atomicity" && value == "none")
        {
            crate::sql_batch::project(uri, replica)?;
            continue;
        }
        if key == "mysql_config"
            && crate::sql_sink::is_sql(uri)
            && value.as_object().is_some_and(|fields| {
                fields.iter().all(|(name, value)| {
                    name == "txn_order_tables"
                        || crate::sql_batch::native_key(name)
                        || value.is_null()
                        || baseline["sink"][key][name] == *value
                })
            })
        {
            crate::sql_batch::project(uri, replica)?;
            continue;
        }
        // SQL and broker sinks retain CSV config without using its encoder.
        if key == "csv"
            && (crate::sql_sink::is_sql(uri)
                || crate::kafka::is_kafka(uri)
                || crate::pulsar::is_pulsar(uri))
        {
            continue;
        }
        if key == "schema_registry"
            && crate::kafka::is_kafka(uri)
            && matches!(
                replica["sink"]["protocol"].as_str(),
                Some("avro" | "debezium-avro")
            )
        {
            crate::mq::Spec::native(uri, replica)?;
            continue;
        }
        if key == "column_selectors" && crate::storage::is_storage(uri) {
            crate::storage::Spec::native(uri, replica)?;
            continue;
        }
        if key == "column_selectors"
            && (crate::kafka::is_kafka(uri) || crate::pulsar::is_pulsar(uri))
        {
            if let Some(spec) = crate::column_selector::Spec::from_replica(replica)? {
                spec.compile(crate::mq_route::Spec::from_replica(replica)?.as_ref())?;
            }
            continue;
        }
        if crate::kafka::is_kafka(uri)
            && replica["sink"]["protocol"] == "simple"
            && matches!(
                key.as_str(),
                "send_bootstrap_interval_in_sec"
                    | "simple"
                    | "send_bootstrap_in_msg_count"
                    | "send_bootstrap_to_all_partition"
                    | "send-all-bootstrap-at-start"
            )
        {
            crate::simple::Config::default().apply_replica(replica)?;
            continue;
        }
        if crate::kafka::is_kafka(uri)
            && matches!(
                replica["sink"]["protocol"].as_str(),
                Some("debezium" | "debezium-avro")
            )
            && matches!(key.as_str(), "debezium" | "debezium_disable_schema")
        {
            crate::debezium::Config::default().apply_replica(replica, uri)?;
            continue;
        }
        if key == "kafka_config" && crate::kafka::is_kafka(uri) {
            let mut remaining = value.clone();
            if let Some(fields) = remaining.as_object_mut() {
                if fields
                    .remove("glue_schema_registry_config")
                    .is_some_and(|config| !config.is_null())
                {
                    // The typed backend validates registry fields without
                    // opening AWS clients. Other Kafka protocols retain this
                    // validated configuration without constructing Avro.
                    crate::avro::Config::default().apply_registry(replica)?;
                }
                fields.remove("large_message_handle");
                fields.remove("compression");
                fields.remove("kafka_version");
                fields.remove("max_message_bytes");
                fields.remove("required_acks");
                fields.remove("auto_create_topic");
                fields.remove("partition_num");
                fields.remove("replication_factor");
                for key in ["dial_timeout", "read_timeout", "write_timeout"] {
                    fields.remove(key);
                }
                crate::kafka::timeouts::Spec::configured(
                    &crate::compat::uri::Uri::parse(uri)?,
                    Some(value),
                )?;
                let acknowledgements =
                    crate::kafka::acks::Bound::bind(&crate::compat::uri::Uri::parse(uri)?)?;
                acknowledgements.auto_create(Some(value))?;
                acknowledgements.configured(Some(value))?;
                if let Some(codec) = fields
                    .get_mut("codec_config")
                    .and_then(Value::as_object_mut)
                {
                    codec.remove("max_batch_size");
                    if replica["sink"]["protocol"] == "avro" {
                        codec.remove("avro_include_before_value");
                        codec.remove("avro_enable_watermark");
                        codec.remove("enable_tidb_extension");
                    }
                    if matches!(
                        replica["sink"]["protocol"].as_str(),
                        Some("avro" | "debezium-avro")
                    ) {
                        codec.remove("avro_decimal_handling_mode");
                        codec.remove("avro_bigint_unsigned_handling_mode");
                    }
                    if codec.values().all(Value::is_null) {
                        fields.remove("codec_config");
                    }
                }
                let mut limits = crate::codec_config::Limits::default();
                limits.apply(&crate::compat::uri::Uri::parse(uri)?, Some(value))?;
                limits.validate()?;
                fields.remove("kafka_client_id");
                crate::kafka::client_id::configured(uri, Some(value))?;
                crate::kafka::sasl::Options::configured(
                    &crate::compat::uri::Uri::parse(uri)?,
                    Some(value),
                )?
                .runtime()?;
                for name in crate::kafka::sasl::KEYS {
                    fields.remove(&name.replace('-', "_"));
                }
                for name in crate::kafka::sasl::OAUTH_FIELDS {
                    fields.remove(name);
                }
                for key in crate::kafka::security::KEYS {
                    fields.remove(&key.replace('-', "_"));
                }
                if raw_config_only(&remaining, &baseline["sink"][key]) {
                    if matches!(
                        replica["sink"]["protocol"].as_str(),
                        Some("debezium" | "debezium-avro")
                    ) {
                        crate::debezium::Config::default().apply_replica(replica, uri)?;
                    } else {
                        crate::large_message::Spec::from_replica(replica)?;
                    }
                    continue;
                }
            }
        }
        if key == "pulsar_config" && crate::pulsar::is_pulsar(uri) {
            let mut remaining = value.clone();
            if let Some(fields) = remaining.as_object_mut() {
                for key in crate::pulsar::security::KEYS
                    .into_iter()
                    .chain(crate::pulsar::native_options::KEYS)
                {
                    fields.remove(key);
                    fields.remove(&key.replace('_', "-"));
                }
                fields.remove("oauth2");
                if raw_config_only(&remaining, &baseline["sink"][key]) {
                    crate::mq::Spec::native(uri, replica)?;
                    continue;
                }
            }
        }
        if raw_config_key(uri) == Some(key.as_str())
            && raw_config_only(value, &baseline["sink"][key])
        {
            continue;
        }
        ensure!(
            baseline["sink"].get(key) == Some(value) || value.is_null(),
            "execution of customized replica_config.sink.{key} is not yet implemented"
        );
    }
    if redo.is_some() {
        for (key, value) in replica["consistent"]
            .as_object()
            .context("missing consistent config")?
        {
            if key == "event_collector_batch_count" {
                crate::source::collector_batch::Spec::from_consistent(replica)?;
                continue;
            }
            ensure!(
                baseline["consistent"].get(key) == Some(value) || value.is_null(),
                "unsupported redo setting consistent.{}={value} (default {}). Supported writer settings are flush-interval, flush-concurrency and compression", key.replace('_', "-"), baseline["consistent"][key]
            );
        }
    }
    Ok(())
}

pub(crate) fn redo(replica: &Value, uri: &str) -> Result<Option<crate::redo::managed::Consistent>> {
    let config = &replica["consistent"];
    let level = config["level"].as_str().unwrap_or("none");
    ensure!(
        matches!(level, "none" | "eventual"),
        "unsupported consistent level {level}"
    );
    if level == "none" {
        return Ok(None);
    }
    ensure!(crate::sql_sink::is_sql(uri), "redo requires a SQL sink");
    // The v2 converter retains a nil FlushConcurrency when it is omitted.
    // Native util.GetOrZero selects WriteFile for nil, zero and negative values.
    let flush_concurrency = config["flush_concurrency"].as_i64().unwrap_or_default();
    let settings = json!({"level":level,"storage":config["storage"],"compression":config["compression"],"flush-concurrency":flush_concurrency});
    let spec: crate::redo::managed::Consistent = serde_json::from_value(settings)?;
    spec.enabled()?;
    Ok(Some(spec))
}

// API and metadata use different spellings for the same credential fields.
const PRIVATE: &[(&str, &[&str])] = &[
    ("/consistent", &["storage"]),
    ("/sink", &["schema_registry"]),
    ("/sink/mysql_config", &["ssl_key"]),
    (
        "/sink/kafka_config",
        &[
            "sasl_password",
            "sasl_gssapi_password",
            "sasl_oauth_client_secret",
            "sasl_oauth_token_url",
            "key",
        ],
    ),
    (
        "/sink/kafka_config/large_message_handle",
        &["claim_check_storage_uri"],
    ),
    (
        "/sink/kafka_config/glue_schema_registry_config",
        &["access_key", "secret_access_key", "token"],
    ),
    (
        "/sink/pulsar_config",
        &["authentication-token", "basic-password"],
    ),
    (
        "/sink/pulsar_config/oauth2",
        &["oauth2-private-key", "oauth2-issuer-url"],
    ),
];

pub(crate) fn redact_config(replica: &mut Value, metadata: bool) {
    for &(path, keys) in PRIVATE {
        let path = if metadata {
            path.replace('_', "-")
        } else {
            path.into()
        };
        if let Some(fields) = replica.pointer_mut(&path).and_then(Value::as_object_mut) {
            for &key in keys {
                if metadata {
                    if let Some(value) = fields.get_mut(&key.replace('_', "-")) {
                        if value.is_string() && value != "" {
                            *value = json!("******");
                        }
                    }
                } else {
                    fields.remove(key);
                }
            }
        }
    }
}

fn checkpoint_fields(info: &Value, start: u64) -> (u64, String) {
    let checkpoint =
        crate::synced_status::published(info, info["checkpoint_tso"].as_u64().unwrap_or(start));
    let time = chrono::DateTime::from_timestamp_millis((checkpoint >> 18) as i64)
        .map(|t| t.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
        .unwrap_or_default();
    (checkpoint, time)
}

pub(crate) fn model(feed: &Feed, id: &str, upstream: u64, start: u64, info: &Value) -> Value {
    let (checkpoint, time) = checkpoint_fields(info, start);
    let mut replica = feed.replica.clone();
    redact_config(&mut replica, false);
    if let Some(sink) = replica.get_mut("sink").and_then(Value::as_object_mut) {
        for (stored, api) in [
            ("advance_timeout", "advance_timeout_in_sec"),
            ("send-all-bootstrap-at-start", "send_all_bootstrap_at_start"),
        ] {
            if let Some(value) = sink.remove(stored) {
                sink.insert(api.into(), value);
            }
        }
    }
    let mut result = json!({
        "upstream_id":upstream,"id":id,"keyspace":info["keyspace"].as_str().unwrap_or("default"),
        "sink_uri":mask(&feed.sink_uri),"create_time":feed.created_at,
        "start_ts":start,"target_ts":info["target_ts"].as_u64().unwrap_or(0),
        "config":replica,"state":info["state"],
        "creator_version":feed.creator_version.as_deref().unwrap_or(VERSION),"resolved_ts":checkpoint,"checkpoint_ts":checkpoint,
        "checkpoint_time":time,
        "gid":feed.gid
    });
    if let Some(address) = info["maintainer_addr"].as_str() {
        result["maintainer_addr"] = json!(address);
    }
    if info["state"] == "warning" && !info["last_warning"].is_null() {
        result["warning"] = info["last_warning"].clone();
    }
    if info["state"] == "failed" && !info["last_error"].is_null() {
        let error = &info["last_error"];
        result["error"] = json!({"time":"0001-01-01T00:00:00Z",
            "addr":error["addr"],"code":error["code"],"message":error["message"]});
    }
    result
}

pub(crate) fn state_needed(state: &str, requested: &str) -> bool {
    requested == "all"
        || requested == state
        || (requested.is_empty()
            && matches!(
                state,
                "normal" | "stopped" | "failed" | "warning" | "pending"
            ))
}

pub(crate) fn list_model(id: &str, upstream: u64, start: u64, info: &Value) -> Value {
    let (checkpoint, time) = checkpoint_fields(info, start);
    json!({
        "upstream_id": upstream,
        "id": id,
        "keyspace": info["keyspace"].as_str().unwrap_or("default"),
        "state": info["state"],
        "checkpoint_tso": checkpoint,
        "checkpoint_time": time,
        "error": if info["last_error"].is_null() { &info["last_warning"] } else { &info["last_error"] },
    })
}

/// The Classic compatibility profile exposes status and numeric settings.
/// Full sink configuration and diagnostic messages require authentication.
pub(crate) fn metadata_query(mut response: Value) -> Value {
    fn options(config: &Value, names: &[&str]) -> serde_json::Map<String, Value> {
        names
            .iter()
            .filter_map(|&name| {
                config
                    .get(name)
                    .filter(|v| v.is_boolean() || v.is_number())
                    .map(|v| (name.to_owned(), v.clone()))
            })
            .collect()
    }
    let Some(fields) = response.as_object_mut() else {
        return Value::Null;
    };
    fields.retain(|key, _| {
        matches!(
            key.as_str(),
            "id" | "keyspace"
                | "upstream_id"
                | "state"
                | "start_ts"
                | "target_ts"
                | "create_time"
                | "creator_version"
                | "resolved_ts"
                | "checkpoint_ts"
                | "checkpoint_tso"
                | "checkpoint_time"
                | "gid"
                | "config"
                | "warning"
                | "error"
        )
    });
    if let Some(config) = fields.get_mut("config") {
        let mut settings = options(
            config,
            &[
                "memory_quota",
                "event_collector_batch_count",
                "event_collector_batch_bytes",
                "case_sensitive",
                "force_replicate",
                "ignore_ineligible_table",
                "check_gc_safe_point",
                "enable_sync_point",
                "enable_table_monitor",
                "bdr_mode",
                "sync_point_interval",
                "sync_point_retention",
            ],
        );
        for (section, names) in [
            (
                "scheduler",
                &[
                    "enable_table_across_nodes",
                    "region_threshold",
                    "region_count_per_span",
                    "region_count_refresh_interval",
                    "write_key_threshold",
                    "scheduling_task_count_per_node",
                    "enable_splittable_check",
                    "force_split",
                    "balance_score_threshold",
                    "min_traffic_percentage",
                    "max_traffic_percentage",
                ][..],
            ),
            ("mounter", &["worker_num"][..]),
            (
                "synced_status",
                &["synced_check_interval", "checkpoint_interval"][..],
            ),
        ] {
            if let Some(value) = config.get(section) {
                settings.insert(section.to_owned(), Value::Object(options(value, names)));
            }
        }
        *config = Value::Object(settings);
    }
    for field in ["error", "warning"] {
        if let Some(value) = fields.get_mut(field) {
            *value = value
                .get("code")
                .and_then(Value::as_str)
                .filter(|v| {
                    v.strip_prefix("CDC:Err").is_some_and(|suffix| {
                        !suffix.is_empty()
                            && suffix.len() <= 128
                            && suffix.bytes().all(|c| c.is_ascii_alphanumeric())
                    })
                })
                .map_or(Value::Null, |code| json!({"code":code}));
        }
    }
    response
}

pub(crate) fn mask(raw: &str) -> String {
    crate::compat::uri::mask_public_sink(raw).unwrap_or_default()
}

#[cfg(test)]
pub(crate) use tests::assert_layout_admission;

#[cfg(test)]
mod tests {
    use super::*;

    // Exercise native option normalization even for layouts that cannot run
    // SQL redo or split one table across captures.
    pub(crate) async fn assert_layout_admission(replica: &Value, uri: &str) {
        let result = runtime_guard(replica, uri).await;
        if cfg!(feature = "sorter-txn") && crate::sql_sink::is_sql(uri) {
            if replica["consistent"]["level"] == "eventual" {
                assert!(result.unwrap_err().to_string().contains("without redo"));
                return;
            }
            if replica["scheduler"]["enable_table_across_nodes"] == true {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("enable-table-across-nodes"));
                return;
            }
        }
        result.unwrap();
    }

    #[test]
    fn ordered_feed_requires_an_explicit_marker_in_manifests_and_assignments() {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyFeed {
            sink_uri: String,
            downstream: Option<String>,
            replica: Value,
            created_at: String,
            gid: Gid,
        }
        let mut feed: Feed = serde_json::from_value(json!({
            "sink_uri":"mysql://sink", "downstream":null, "replica":{},
            "created_at":"test", "gid":{"high":1,"low":1}
        }))
        .unwrap();
        feed.validate_ordering(false).unwrap();
        let legacy: LegacyFeed =
            serde_json::from_value(serde_json::to_value(&feed).unwrap()).unwrap();
        assert_eq!(legacy.sink_uri, feed.sink_uri);
        assert_eq!(legacy.downstream, feed.downstream);
        assert_eq!(legacy.replica, feed.replica);
        assert_eq!(legacy.created_at, feed.created_at);
        assert_eq!(legacy.gid.low, feed.gid.low);

        feed.replica["sink"] = json!({"transaction_atomicity":"ordered"});
        assert!(feed.validate_ordering(false).is_err());
        feed.ordered_transactions = true;
        feed.validate_ordering(false).unwrap();
        let saved = serde_json::to_value(&feed).unwrap();
        assert!(serde_json::from_value::<LegacyFeed>(saved.clone()).is_err());
        let mut restored: Feed = serde_json::from_value(saved).unwrap();
        restored.validate_ordering(false).unwrap();
        assert!(restored.validate_ordering(true).is_err());
        restored.replica["scheduler"] = json!({"enable_table_across_nodes":true});
        assert!(restored.validate_ordering(false).is_err());
        restored.replica = json!({});
        assert!(restored.validate_ordering(false).is_err());
    }

    #[test]
    fn classic_metadata_reads_keep_status_without_returning_sink_configuration_or_messages() {
        let full = json!({
            "id":"data-feed","keyspace":"default","checkpoint_ts":456,"state":"warning",
            "sink_uri":"kafka://broker/topic?token=private",
            "config":{
                "case_sensitive":true,"force_replicate":"private","memory_quota":1024,
                "scheduler":{"enable_table_across_nodes":true,"region_threshold":10,"unknown":55},
                "sink":{"kafka_config":{"sasl_password":"private"}},
                "consistent":{"storage":"s3://bucket/?secret-access-key=private"},
                "filter":{"event_filters":[{"ignore_sql":["private"]}]}
            },
            "warning":{"code":"CDC:ErrOwnerUnknown","message":"private"},
            "error":{"code":"invalid","message":"private"},
            "maintainer_addr":"private"
        });
        assert_eq!(
            metadata_query(full),
            json!({
                "id":"data-feed","keyspace":"default","checkpoint_ts":456,"state":"warning",
                "config":{
                    "case_sensitive":true,"memory_quota":1024,
                    "scheduler":{"enable_table_across_nodes":true,"region_threshold":10}
                },
                "warning":{"code":"CDC:ErrOwnerUnknown"},"error":null
            })
        );
    }

    #[test]
    fn native_list_carries_warning_in_running_error_and_preserves_terminal_error_priority() {
        let feed = Feed {
            ordered_transactions: false,
            sink_uri: "blackhole://".into(),
            downstream: None,
            replica: json!({}),
            created_at: "2026-11-05T00:00:00Z".into(),
            gid: Gid::new(),
            epoch: None,
            creator_version: None,
        };
        let warning = json!({"code":"CDC:ErrOwnerUnknown","message":"initialization unavailable"});
        let mut info = json!({"state":"warning","last_warning":warning});
        assert_eq!(list_model("example", 42, 10, &info)["error"], warning);
        assert_eq!(model(&feed, "example", 42, 10, &info)["warning"], warning);
        let terminal =
            json!({"code":"CDC:ErrSnapshotLostByGC","message":"snapshot no longer retained"});
        info["last_error"] = terminal.clone();
        assert_eq!(list_model("example", 42, 10, &info)["error"], terminal);
        info["last_error"] = Value::Null;
        info["last_warning"] = Value::Null;
        assert!(list_model("example", 42, 10, &info)["error"].is_null());
    }

    #[tokio::test]
    async fn kafka_protocol_from_config_survives_preflight_and_execution_guard() {
        for protocol in ["open-protocol", "canal-json", "simple", "debezium", "avro"] {
            let uri = "kafka://broker/events";
            let bound = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":protocol,"schema_registry":if protocol=="avro" {json!("http://registry.invalid")}else {Value::Null}}}});
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert_eq!(prepared.protocol, protocol);
            runtime_guard(&prepared.replica, uri)
                .await
                .unwrap_or_else(|error| panic!("{protocol}: {error:#}"));
            assert!(
                crate::mq::Spec::native(uri, &prepared.replica).is_ok(),
                "{protocol}"
            );
        }
    }
    #[tokio::test]
    async fn native_storage_and_pulsar_preserve_validated_across_node_scheduler_settings() {
        for uri in [
            "file:///tmp/native-scheduler?protocol=canal-json",
            "pulsar://localhost/events?protocol=canal-json",
        ] {
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":{
                "scheduler":{"enable_table_across_nodes":true,"region_threshold":2}}}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            assert_eq!(
                prepared.replica["scheduler"]["enable_table_across_nodes"],
                true
            );
            assert_eq!(prepared.replica["scheduler"]["region_count_per_span"], 2);
            runtime_guard(&prepared.replica, uri).await.unwrap();
        }
    }

    #[tokio::test]
    async fn native_mq_and_sql_split_checks_keep_normalized_execution_policy() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/sql-batch-native.json"))
                .unwrap();
        let mut table =
            crate::codec::Table::from_value(&fixture["tables"]["pk"], "src", "t").unwrap();
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        schema["index_info"] = json!([{"is_unique":true,"is_primary":false}]);
        table.fingerprint = serde_json::to_string(&schema).unwrap();
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/events?protocol=canal-json",
            "pulsar://localhost/events?protocol=canal-json",
            "file:///tmp/native-explicit-split-check?protocol=canal-json",
        ] {
            for requested in [false, true] {
                for force in [false, true] {
                    let prepared = crate::replica_validation::prepare(
                        &json!({"sink_uri":uri,"replica_config":{"scheduler":{
                            "enable_table_across_nodes":true,"region_threshold":2,
                            "enable_splittable_check":requested,"force_split":force}}}),
                        |_| async { Ok(()) },
                    )
                    .await
                    .unwrap();
                    assert_layout_admission(&prepared.replica, uri).await;
                    let expected = !force && (crate::sql_sink::is_sql(uri) || requested);
                    assert_eq!(
                        prepared.replica["scheduler"]["enable_splittable_check"], expected,
                        "{uri}, requested={requested}, force={force}"
                    );
                    let split = crate::source::regions::Split::from_replica(&prepared.replica);
                    assert_eq!(split.check_splittable, expected);
                    assert_eq!(
                        crate::source::regions::splittable(&table, Some(&split)).unwrap(),
                        !expected,
                        "secondary unique key eligibility: {uri}, requested={requested}, force={force}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn native_bdr_is_accepted_without_disabling_other_execution_guards() {
        let uri = "mysql://localhost/";
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"bdr_mode":true}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        runtime_guard(&prepared.replica, uri).await.unwrap();
        assert_eq!(prepared.replica["bdr_mode"], true);
        let mut unsupported = prepared.replica;
        unsupported["scheduler"]["balance_score_threshold"] = json!(21);
        runtime_guard(&unsupported, uri).await.unwrap();
        unsupported["sink"]["terminator"] = json!("custom");
        assert!(runtime_guard(&unsupported, uri).await.is_err());
    }

    #[tokio::test]
    async fn native_ignore_ineligible_admission_preserves_force_replication_policy() {
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/topic?protocol=canal-json",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/native-eligibility?protocol=canal-json",
        ] {
            for force in [false, true] {
                let prepared = crate::replica_validation::prepare(
                    &json!({"sink_uri":uri,"replica_config":{
                        "ignore_ineligible_table":true,"force_replicate":force}}),
                    |_| async { Ok(()) },
                )
                .await
                .unwrap();
                runtime_guard(&prepared.replica, uri).await.unwrap();
                assert_eq!(prepared.replica["ignore_ineligible_table"], true);
                assert_eq!(prepared.replica["force_replicate"], force);
            }
        }
    }

    #[tokio::test]
    async fn native_glue_registry_configuration_reaches_execution_guard() {
        for protocol in ["avro", "open-protocol", "canal-json", "simple", "debezium"] {
            for credentials in [false, true] {
                let uri = format!("kafka://localhost/topic?protocol={protocol}");
                let mut glue = json!({"registry_name":"fixture","region":"us-west-1"});
                if credentials {
                    glue["access_key"] = json!("fixture-access");
                    glue["secret_access_key"] = json!("fixture-secret");
                    glue["token"] = json!("fixture-token");
                }
                let input = json!({"sink_uri":uri,"replica_config":{"sink":{
                    "kafka_config":{"glue_schema_registry_config":glue}}}});
                let bound =
                    crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
                let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                    .await
                    .unwrap();
                runtime_guard(&prepared.replica, &uri).await.unwrap();
                let spec = crate::mq::Spec::native(&uri, &prepared.replica).unwrap();
                let crate::mq::Spec::Kafka(spec) = spec else {
                    panic!("wrong sink")
                };
                assert_eq!(spec.avro.is_some(), protocol == "avro");
                if let Some(avro) = spec.avro {
                    assert_eq!(avro.glue.unwrap().registry_name, "fixture");
                }
                let mut unsupported = prepared.replica.clone();
                unsupported["sink"]["kafka_config"]["worker_count"] = json!(64);
                assert!(runtime_guard(&unsupported, &uri).await.is_err());
                let mut invalid = prepared.replica;
                invalid["sink"]["kafka_config"]["glue_schema_registry_config"]["token"] = json!(42);
                assert!(runtime_guard(&invalid, &uri).await.is_err());
            }
        }
        let uri = "kafka://localhost/topic?protocol=avro";
        let replica = crate::native_toml::replica(
            "[sink.kafka-config.glue-schema-registry-config]\nregistry-name='fixture'\nregion='us-west-1'\n",
        ).unwrap();
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        runtime_guard(&prepared.replica, uri).await.unwrap();
        let mut conflict = prepared.replica;
        conflict["sink"]["schema_registry"] = json!("http://registry:8081");
        assert!(runtime_guard(&conflict, uri).await.is_err());
    }

    #[tokio::test]
    async fn native_redo_collector_count_binds_independently_and_retains_disabled_values() {
        let uri = "mysql://localhost/";
        for count in [0, 1, 3, 8192] {
            for replica in [json!({"event_collector_batch_count":7,"event_collector_batch_bytes":11,
                "consistent":{"level":"eventual","storage":"file:///tmp/native-redo-count",
                "event_collector_batch_count":count}}),
                crate::native_toml::replica(&format!(
                    "event-collector-batch-count=7\nevent-collector-batch-bytes=11\n[consistent]\nlevel='eventual'\nstorage='file:///tmp/native-redo-count'\nevent-collector-batch-count={count}\n")).unwrap()] {
                let bound = crate::config_binding::bind(&serde_json::to_vec(
                    &json!({"sink_uri":uri,"replica_config":replica})).unwrap()).unwrap();
                let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) }).await.unwrap();
                let before = prepared.replica.clone();
                assert_layout_admission(&prepared.replica, uri).await;
                assert_eq!(prepared.replica, before);
                assert_eq!(crate::source::collector_batch::Spec::from_consistent(&prepared.replica).unwrap(), Some(count));
            }
        }
        for count in [-1, 8193] {
            let prepared = crate::replica_validation::prepare(&json!({"sink_uri":uri,
                "replica_config":{"consistent":{"level":"none","event_collector_batch_count":count}}}),
                |_| async { Ok(()) }).await.unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(
                prepared.replica["consistent"]["event_collector_batch_count"],
                count
            );
            assert_eq!(
                crate::source::collector_batch::Spec::from_consistent(&prepared.replica).unwrap(),
                None
            );
            assert!(crate::replica_validation::prepare(&json!({"sink_uri":uri,
                "replica_config":{"consistent":{"level":"eventual","storage":"file:///tmp/native-redo-count",
                "event_collector_batch_count":count}}}), |_| async { Ok(()) }).await.is_err());
        }
    }
    #[tokio::test]
    async fn native_collector_limits_bind_all_sinks_without_relaxing_redo_guards() {
        for uri in [
            "mysql://localhost/",
            "tidb://localhost/",
            "blackhole://",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/native-batches?protocol=csv",
            "s3://bucket/native-batches?protocol=canal-json",
        ] {
            for (count, bytes) in [(0, 0), (3, 0), (1, 2048), (8192, 1)] {
                for replica in [json!({"event_collector_batch_count":count,"event_collector_batch_bytes":bytes}),
                    crate::native_toml::replica(&format!(
                        "event-collector-batch-count={count}\nevent-collector-batch-bytes={bytes}\n")).unwrap()] {
                    let bound = crate::config_binding::bind(&serde_json::to_vec(
                        &json!({"sink_uri":uri,"replica_config":replica})).unwrap()).unwrap();
                    let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) }).await.unwrap();
                    let before = prepared.replica.clone();
                    runtime_guard(&prepared.replica, uri).await.unwrap();
                    assert_eq!(prepared.replica, before);
                    let spec = crate::source::collector_batch::Spec::from_replica(&prepared.replica).unwrap().unwrap();
                    assert_eq!(spec.count, Some(count as u32));
                    assert_eq!(spec.bytes, Some(bytes));
                }
            }
        }
        let uri = "mysql://localhost/";
        let mut prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,
            "replica_config":{"event_collector_batch_count":3,"event_collector_batch_bytes":0,
            "consistent":{"level":"eventual","storage":"file:///tmp/collector-redo"}}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        assert_layout_admission(&prepared.replica, uri).await;
        prepared.replica["consistent"]["max_log_size"] = json!(128);
        assert!(runtime_guard(&prepared.replica, uri).await.is_err());
    }
    #[tokio::test]
    async fn inactive_monitor_and_legacy_gc_settings_preserve_native_values_for_all_sinks() {
        for uri in [
            "mysql://localhost/",
            "tidb://localhost/",
            "blackhole://",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "file:///tmp/retained-flags?protocol=csv",
            "s3://bucket/retained-flags?protocol=canal-json",
        ] {
            for monitor in [false, true] {
                for gc in [false, true] {
                    for replica in [
                        json!({"enable_table_monitor":monitor,"check_gc_safe_point":gc}),
                        crate::native_toml::replica(&format!(
                            "enable-table-monitor={monitor}\ncheck-gc-safe-point={gc}\n"
                        ))
                        .unwrap(),
                    ] {
                        let bound = crate::config_binding::bind(
                            &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica}))
                                .unwrap(),
                        )
                        .unwrap();
                        let prepared =
                            crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                                .await
                                .unwrap();
                        let before = prepared.replica.clone();
                        runtime_guard(&prepared.replica, uri).await.unwrap();
                        assert_eq!(prepared.replica, before);
                        assert_eq!(prepared.replica["enable_table_monitor"], monitor);
                        assert_eq!(prepared.replica["check_gc_safe_point"], gc);
                    }
                }
            }
        }
        for key in ["enable_table_monitor", "check_gc_safe_point"] {
            let invalid = json!({"sink_uri":"mysql://localhost/","replica_config":{key:"true"}});
            assert!(crate::config_binding::bind(&serde_json::to_vec(&invalid).unwrap()).is_err());
        }
    }

    #[tokio::test]
    async fn inactive_sql_scheduler_preserves_native_limits_and_keeps_other_execution_guards() {
        for uri in ["mysql://localhost/", "tidb://localhost/"] {
            let prepared = crate::replica_validation::prepare(&json!({"sink_uri":uri,"replica_config":{"scheduler":{"enable_table_across_nodes":false,"region_threshold":20,"region_count_per_span":100,"write_key_threshold":10*1024*1024}}}), |_|async{Ok(())}).await.unwrap();
            let before = prepared.replica.clone();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(prepared.replica, before);
            assert_eq!(
                prepared.replica["scheduler"]["enable_table_across_nodes"],
                false
            );
            assert_eq!(prepared.replica["scheduler"]["region_threshold"], 20);
            assert_eq!(prepared.replica["scheduler"]["region_count_per_span"], 100);
            assert_eq!(
                prepared.replica["scheduler"]["write_key_threshold"],
                10 * 1024 * 1024
            );
            let mut unsupported = prepared.replica;
            unsupported["scheduler"]["balance_score_threshold"] = json!(21);
            runtime_guard(&unsupported, uri).await.unwrap();
            unsupported["sink"]["terminator"] = json!("custom");
            assert!(runtime_guard(&unsupported, uri).await.is_err());
        }
    }

    #[tokio::test]
    async fn blackhole_preserves_inactive_sink_mounter_and_gc_fields_without_relaxing_sql() {
        let input = json!({"sink_uri":"blackhole://", "replica_config":{
            "mounter":{"worker_num":17},"check_gc_safe_point":false,"ignore_ineligible_table":true,
            "scheduler":{"enable_table_across_nodes":false,"region_threshold":13},
            "sink":{"protocol":"simple","dispatchers":[{"matcher":["*.*"],"partition":"columns","columns":["id"]}],"column_selectors":[{"matcher":["a.b"],"columns":["c"]}],"terminator":"a"}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        runtime_guard(&prepared.replica, "blackhole://")
            .await
            .unwrap();
        assert_eq!(prepared.replica["mounter"]["worker_num"], 17);
        assert_eq!(prepared.replica["check_gc_safe_point"], false);
        assert!(runtime_guard(&prepared.replica, "mysql://localhost")
            .await
            .is_err());
        let mut active = prepared.replica;
        active["scheduler"]["enable_table_across_nodes"] = json!(true);
        // The manually toggled scheduler still has an unnormalized span size.
        assert!(runtime_guard(&active, "blackhole://").await.is_err());
        let mut active = crate::replica_validation::prepare(
            &json!({"sink_uri":"blackhole://","replica_config":active}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap()
        .replica;
        runtime_guard(&active, "blackhole://").await.unwrap();
        active["enable_sync_point"] = json!(true);
        assert!(runtime_guard(&active, "blackhole://").await.is_err());
    }

    #[tokio::test]
    async fn native_sql_target_routing_accepts_prepared_rules_and_redo() {
        let replica = crate::native_toml::replica(
            "case-sensitive=true\n[sink]\n[[sink.dispatchers]]\nmatcher=['Source.*']\ntarget-schema='Target'\ntarget-table='{table}_routed'\n",
        ).unwrap();
        for uri in [
            "mysql://localhost/",
            "mysql+ssl://localhost/",
            "tidb://localhost/",
            "tidb+ssl://localhost/",
        ] {
            for consistent in [false, true] {
                let mut replica = replica.clone();
                if consistent {
                    replica["consistent"]["level"] = json!("eventual");
                    replica["consistent"]["storage"] = json!("file:///tmp/rust-native-routing");
                }
                let bound = crate::config_binding::bind(
                    &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":replica})).unwrap(),
                )
                .unwrap();
                let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                    .await
                    .unwrap();
                assert_layout_admission(&prepared.replica, uri).await;
                assert_eq!(redo(&prepared.replica, uri).unwrap().is_some(), consistent);
                let spec = crate::table_route::Spec::from_replica(&prepared.replica).unwrap();
                assert_eq!(
                    spec.compile().unwrap().route("Source", "orders").unwrap(),
                    crate::table_route::Name::new("Target", "orders_routed")
                );
                assert_eq!(
                    spec.compile().unwrap().route("source", "orders").unwrap(),
                    crate::table_route::Name::new("source", "orders")
                );
                assert_eq!(
                    prepared.replica["sink"]["dispatchers"][0]["matcher"],
                    json!(["Source.*"])
                );
            }
        }
    }

    #[tokio::test]
    async fn native_target_routing_retains_other_dispatcher_and_sink_guards() {
        let rules =
            json!([{"matcher":["src.*"],"target-schema":"dst","target-table":"{table}_routed"}]);
        let uri = "mysql://localhost/";
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":{"sink":{"dispatchers":rules}}}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        for (key, value) in [
            ("topic", json!("events")),
            ("partition", json!("index-value")),
            ("index", json!("PRIMARY")),
            ("columns", json!(["id"])),
        ] {
            let mut replica = prepared.replica.clone();
            replica["sink"]["dispatchers"][0][key] = value.clone();
            assert!(runtime_guard(&replica, uri).await.is_err(), "{key}");
            replica["sink"]["dispatchers"][0]
                .as_object_mut()
                .unwrap()
                .remove(key);
            replica["sink"]["dispatchers"]
                .as_array_mut()
                .unwrap()
                .push(json!({"matcher":["other.*"],key:value}));
            assert!(runtime_guard(&replica, uri).await.is_err(), "mixed {key}");
        }
        for uri in [
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
            "s3://bucket/logs?protocol=csv",
        ] {
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":{"sink":{"dispatchers":rules}}}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            let mut invalid = prepared.replica.clone();
            invalid["sink"]["dispatchers"][0]["matcher"] = json!(["invalid"]);
            let error = runtime_guard(&invalid, uri).await.unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<crate::table_route::Error>()
                    .unwrap()
                    .native_code(),
                "CDC:ErrInvalidTableRoutingRule",
                "{uri}"
            );
        }
        let mut invalid = prepared.replica.clone();
        invalid["sink"]["dispatchers"][0]["matcher"] = json!(["invalid"]);
        let error = runtime_guard(&invalid, uri).await.unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<crate::table_route::Error>()
                .unwrap()
                .native_code(),
            "CDC:ErrInvalidTableRoutingRule"
        );
    }

    #[tokio::test]
    async fn sql_redo_retains_a_validated_syncpoint_spec_for_online_delivery() {
        let uri = "mysql://root@127.0.0.1:4000";
        let input = crate::config_binding::bind(
            &serde_json::to_vec(&json!({"sink_uri":uri,"replica_config":{
            "enable_sync_point":true,"sync_point_interval":30_500_000_000u64,
            "consistent":{"level":"eventual","storage":"file:///tmp/rust-redo-syncpoint"}}}))
            .unwrap(),
        )
        .unwrap();
        let prepared = crate::replica_validation::prepare(&input, |_| async { Ok(()) })
            .await
            .unwrap();
        assert_layout_admission(&prepared.replica, uri).await;
        assert!(redo(&prepared.replica, uri).unwrap().is_some());
        assert_eq!(
            crate::syncpoint::Spec::from_replica(&prepared.replica)
                .unwrap()
                .unwrap()
                .interval_ns,
            30_500_000_000
        );
    }
    #[tokio::test]
    async fn span_activation_uses_native_scheduler_normalization() {
        for uri in [
            "mysql://root@127.0.0.1:4000",
            "kafka://127.0.0.1:9092/t?protocol=open-protocol",
            "kafka+ssl://127.0.0.1:9093/t?protocol=open-protocol",
        ] {
            let bound = crate::config_binding::bind(
                &serde_json::to_vec(&json!({
                    "sink_uri":uri,"replica_config":{"scheduler":{"enable_table_across_nodes":true}}
                }))
                .unwrap(),
            )
            .unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert_eq!(
                prepared.replica["scheduler"]["enable_splittable_check"],
                crate::sql_sink::is_sql(uri)
            );
            assert_layout_admission(&prepared.replica, uri).await;
            let mut unsupported = prepared.replica.clone();
            unsupported["scheduler"]["scheduling_task_count_per_node"] = json!(99);
            assert_layout_admission(&unsupported, uri).await;
            assert_eq!(
                crate::source::regions::Split::from_replica(&unsupported)
                    .tuning
                    .scheduling_task_count_per_node,
                99
            );
        }
    }
    #[tokio::test]
    async fn native_raw_change_projection_accepts_only_the_selected_flag() {
        for (uri, key) in [
            (
                "kafka://127.0.0.1:9092/t?protocol=open-protocol",
                "kafka_config",
            ),
            ("s3://bucket/p?protocol=csv", "cloud_storage_config"),
        ] {
            let input = json!({"sink_uri":uri,"replica_config":{"sink":{key:{"output_raw_change_event":true}}}});
            let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            assert!(raw_change_event(&prepared.replica, uri));
            let toml = crate::native_toml::replica(&format!(
                "[sink.{}]\noutput-raw-change-event=true\n",
                key.replace('_', "-")
            ))
            .unwrap();
            assert!(raw_change_event(&toml, uri));
            runtime_guard(&prepared.replica, uri).await.unwrap();
            let mut unsupported = prepared.replica.clone();
            unsupported["sink"][key]["worker_count"] = json!(64);
            assert!(runtime_guard(&unsupported, uri).await.is_err());
            assert!(!raw_change_event(
                &prepared.replica,
                "mysql://root@127.0.0.1:4000"
            ));
            assert!(!raw_change_event(
                &prepared.replica,
                "pulsar://127.0.0.1:6650/t"
            ));
        }
    }
    #[tokio::test]
    async fn sql_delivery_accepts_inactive_broker_settings() {
        let uri = "mysql://localhost/";
        let replica = crate::native_toml::replica(
            "[sink.kafka-config]\nsasl-password='example'\n[sink.pulsar-config]\nbasic-password='example'",
        )
        .unwrap();
        let prepared = crate::replica_validation::prepare(
            &json!({"sink_uri":uri,"replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .unwrap();
        runtime_guard(&prepared.replica, uri).await.unwrap();
        assert!(!raw_change_event(&prepared.replica, uri));
    }

    #[tokio::test]
    async fn csv_settings_are_retained_for_nonstorage_sinks_without_enabling_storage_options() {
        let replica = crate::native_toml::replica(
            "[sink.csv]\ninclude-commit-ts=true\nquote='two characters'\n",
        )
        .unwrap();
        for uri in [
            "mysql://localhost/",
            "kafka://localhost/topic?protocol=open-protocol",
            "pulsar://localhost/topic?protocol=canal-json",
        ] {
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":replica}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(prepared.replica["sink"]["csv"]["include_commit_ts"], true);
            assert_eq!(prepared.replica["sink"]["csv"]["quote"], "two characters");
        }
        // Storage really consumes these fields and must still reject them.
        assert!(crate::replica_validation::prepare(
            &json!({"sink_uri":"file:///tmp/csv-guard?protocol=csv","replica_config":replica}),
            |_| async { Ok(()) },
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn native_flush_concurrency_preserves_nil_zero_negative_and_explicit_values() {
        let uri = "mysql://localhost/";
        for requested in [Value::Null, json!(0), json!(-1), json!(2), json!(i64::MAX)] {
            let mut replica = crate::native_toml::replica(
                "[consistent]\nlevel='eventual'\nstorage='s3://bucket/logs'\n",
            )
            .unwrap();
            // The omitted TOML field and JSON null both retain the native nil.
            assert!(replica["consistent"]["flush_concurrency"].is_null());
            replica["consistent"]["flush_concurrency"] = requested.clone();
            let prepared = crate::replica_validation::prepare(
                &json!({"sink_uri":uri,"replica_config":replica}),
                |_| async { Ok(()) },
            )
            .await
            .unwrap();
            assert_layout_admission(&prepared.replica, uri).await;
            assert_eq!(
                redo(&prepared.replica, uri)
                    .unwrap()
                    .unwrap()
                    .flush_concurrency,
                requested.as_i64().unwrap_or_default()
            );
            let mut unsupported = prepared.replica;
            unsupported["consistent"]["flush_interval"] = json!(750);
            assert_layout_admission(&unsupported, uri).await;
            unsupported["consistent"]["flush_worker_num"] = json!(2);
            // Transaction ordering rejects SQL redo before individual options are checked.
            let expected = if crate::sorter::SORTER_TXN {
                "ordered transactions require a MySQL or TiDB sink without redo"
            } else {
                "flush-worker-num=2"
            };
            let error = runtime_guard(&unsupported, uri).await.unwrap_err();
            assert!(error.to_string().contains(expected), "{error:#}");
        }
    }
    #[tokio::test]
    async fn per_feed_mounter_is_inactive_for_native_sql_as_for_blackhole() {
        for uri in ["mysql://root@127.0.0.1:3306/", "blackhole://"] {
            let value = crate::config_binding::bind(
                &serde_json::to_vec(
                    &json!({"sink_uri":uri,"replica_config":{"mounter":{"worker_num":32}}}),
                )
                .unwrap(),
            )
            .unwrap();
            let prepared = crate::replica_validation::prepare(&value, |_| async { Ok(()) })
                .await
                .unwrap();
            runtime_guard(&prepared.replica, uri).await.unwrap();
            assert_eq!(prepared.replica["mounter"]["worker_num"], 32);
        }
    }

    #[test]
    fn redacted_query_update_preserves_omitted_credentials_and_accepts_rotation() {
        let original =
            json!({"sink":{"kafka_config":{"sasl_user":"public","sasl_password":"private"}}});
        let mut request = original.clone();
        redact_config(&mut request, false);
        assert_eq!(
            request["sink"]["kafka_config"],
            json!({"sasl_user":"public"})
        );
        let update = |config: &Value| {
            crate::config_binding::updated_replica(
                &serde_json::to_vec(&json!({"replica_config":config})).unwrap(),
                &original,
            )
            .unwrap()
        };
        for config in [&request, &json!({"memory_quota":3145728})] {
            let result = update(config);
            assert_eq!(result["sink"]["kafka_config"]["sasl_password"], "private");
            assert_eq!(result["sink"]["kafka_config"]["sasl_user"], "public");
        }
        request["sink"]["kafka_config"]["sasl_password"] = json!("new");
        assert_eq!(
            update(&request)["sink"]["kafka_config"]["sasl_password"],
            "new"
        );
        request["sink"]["kafka_config"]["sasl_password"] = json!("");
        assert_ne!(
            update(&request)["sink"]["kafka_config"]["sasl_password"],
            "private"
        );
        let uri = mask("blackhole://user:private@host?password=private&kafka-client=franz");
        assert!(uri.contains("kafka-client=franz"));
        assert!(!uri.contains("private"));
    }
}

#[cfg(test)]
mod pinned_mask_sink_tests {
    use super::*;
    fn cases() -> Vec<Value> {
        serde_json::from_str(r####"[{"masked":"mysql://root:xxxxx@127.0.0.1:3306/?time-zone=Asia/Shanghai","original":true,"uri":"mysql://root:123456@127.0.0.1:3306/?time-zone=Asia/Shanghai"},{"masked":"kafka://127.0.0.1:9093/cdc?sasl-mechanism=SCRAM-SHA-256&sasl-password=xxxxx&sasl-user=ticdc","original":true,"uri":"kafka://127.0.0.1:9093/cdc?sasl-mechanism=SCRAM-SHA-256&sasl-user=ticdc&sasl-password=verysecure"},{"masked":"kafka://localhost/topic?a=first&sasl-password=xxxxx&z=last","original":false,"uri":"kafka://localhost/topic?z=last&sasl-password=secret&a=first"},{"masked":"kafka://localhost/topic?a=1&b=2&sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?sasl-password=one&b=2&sasl-password=two&a=1"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&z=last","original":false,"uri":"kafka://localhost/topic?bad=%zz&sasl-password=secret&z=last"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&%FF=x","original":false,"uri":"kafka://localhost/topic?%FF=x&sasl-password=secret"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&x=%FF","original":false,"uri":"kafka://localhost/topic?x=%FF&sasl-password=secret"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&x=~%2A%21%27%28%29","original":false,"uri":"kafka://localhost/topic?x=~*%21%27%28%29&sasl-password=secret"},{"masked":"kafka://localhost/topic?b=two+words&sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?sa%73l-password=secret&b=two%20words"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?%ZZ=bad&sasl-password=secret"},{"masked":"kafka://localhost/topic?a=one&a=two&sasl-password=xxxxx","original":false,"uri":"kafka://localhost/topic?a=one&a=two&sasl-password=secret"},{"masked":"kafka://localhost/topic?sasl-password=xxxxx&x=1","original":false,"uri":"kafka://localhost/topic?sasl-password&x=1"},{"masked":"kafka://localhost/topic?SASL-PASSWORD=secret&b=two%20words","original":false,"uri":"kafka://localhost/topic?SASL-PASSWORD=secret&b=two%20words"},{"masked":"kafka://localhost/topic?sasl-password=one;discard=two&z=last","original":false,"uri":"kafka://localhost/topic?sasl-password=one;discard=two&z=last"}]"####).unwrap()
    }
    #[test]
    fn mask_sink_uri() {
        let cases = cases();
        let original: Vec<_> = cases
            .iter()
            .filter(|case| case["original"] == true)
            .collect();
        assert_eq!(original.len(), 2);
        for case in original {
            assert_eq!(
                mask(case["uri"].as_str().unwrap()),
                case["masked"].as_str().unwrap()
            );
        }
    }
    #[test]
    fn sink_query_masking_preserves_canonical_order() {
        let cases = cases();
        let witnesses: Vec<_> = cases
            .iter()
            .filter(|case| case["original"] == false)
            .collect();
        assert_eq!(witnesses.len(), 12);
        for case in witnesses {
            assert_eq!(
                mask(case["uri"].as_str().unwrap()),
                case["masked"].as_str().unwrap(),
                "{}",
                case["uri"]
            );
        }
    }
    #[test]
    fn native_feed_model_uses_canonical_mask_without_mutating_persisted_sink() {
        let cases = cases();
        assert_eq!(cases.len(), 14);
        for case in cases {
            let feed = Feed {
                ordered_transactions: false,
                sink_uri: case["uri"].as_str().unwrap().into(),
                downstream: None,
                replica: json!({}),
                created_at: "2026-11-23T00:00:00Z".into(),
                gid: Gid { low: 1, high: 2 },
                epoch: None,
                creator_version: None,
            };
            let before = serde_json::to_value(&feed).unwrap();
            let response = model(&feed, "mask-contract", 42, 1, &json!({"state":"stopped"}));
            assert_eq!(response["sink_uri"], case["masked"]);
            assert_eq!(serde_json::to_value(&feed).unwrap(), before);
        }
    }
}
