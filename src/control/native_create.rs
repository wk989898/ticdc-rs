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
    // Manifests and maintainer assignments both carry Feed. Older readers
    // deny unknown fields here, but accept arbitrary JSON inside replica.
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
            crate::sql_sink::is_sql(uri) && !redo,
            "txn-order-tables requires a SQL sink without redo"
        );
        ensure!(
            replica["scheduler"]["enable_table_across_nodes"] != true,
            "txn-order-tables cannot be used with scheduler.enable-table-across-nodes=true"
        );
    }
    if crate::replica_validation::ordered_transactions(replica) {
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
        let parsed = crate::go_uri::Uri::parse(uri)?;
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
    if crate::replica_validation::ordered_transactions(replica) {
        defaults["sink"]["transaction_atomicity"] =
            replica["sink"]["transaction_atomicity"].clone();
    }
    if let Some(redo) = &redo {
        defaults["consistent"]["level"] = json!("eventual");
        defaults["consistent"]["storage"] = json!(redo.storage);
        defaults["consistent"]["compression"] = json!(redo.compression);
        defaults["consistent"]["flush_concurrency"] = json!(redo.flush_concurrency);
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
    crate::event_filter::Spec::from_replica(replica)?.compile()?;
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
        if key == "dispatchers" && (crate::kafka::is_kafka(uri) || crate::pulsar::is_pulsar(uri)) {
            if let Some(spec) = crate::mq_route::Spec::from_replica(replica)? {
                spec.compile(crate::pulsar::is_pulsar(uri))?;
            }
            continue;
        }
        if matches!(
            key.as_str(),
            "delete_only_output_handle_key_columns"
                | "ddl_dispatch_rule"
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
                    crate::avro::Config::default().apply_replica(replica)?;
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
                    &crate::go_uri::Uri::parse(uri)?,
                    Some(value),
                )?;
                let acknowledgements =
                    crate::kafka::acks::Bound::bind(&crate::go_uri::Uri::parse(uri)?)?;
                acknowledgements.auto_create(Some(value))?;
                acknowledgements.configured(Some(value))?;
                if let Some(codec) = fields
                    .get_mut("codec_config")
                    .and_then(Value::as_object_mut)
                {
                    codec.remove("max_batch_size");
                    if replica["sink"]["protocol"] == "debezium-avro" {
                        codec.remove("avro_decimal_handling_mode");
                        codec.remove("avro_bigint_unsigned_handling_mode");
                    }
                    if codec.values().all(Value::is_null) {
                        fields.remove("codec_config");
                    }
                }
                let mut limits = crate::codec_config::Limits::default();
                limits.apply(&crate::go_uri::Uri::parse(uri)?, Some(value))?;
                limits.validate()?;
                fields.remove("kafka_client_id");
                crate::kafka::client_id::configured(uri, Some(value))?;
                crate::kafka::sasl::Options::configured(
                    &crate::go_uri::Uri::parse(uri)?,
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
                "execution of customized replica_config.consistent.{key} is not yet implemented"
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
    let spec: crate::redo::managed::Consistent = serde_json::from_value(
        json!({"level":level,"storage":config["storage"],"compression":config["compression"],"flush-concurrency":flush_concurrency}),
    )?;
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

pub(crate) fn preserve_private(replica: &mut Value, previous: &Value) {
    for &(path, keys) in PRIVATE {
        if let Some(fields) = replica.pointer_mut(path).and_then(Value::as_object_mut) {
            for &key in keys {
                if let Some(value) = previous.pointer(path).and_then(|v| v.get(key)) {
                    if !fields.contains_key(key) {
                        fields.insert(key.into(), value.clone());
                    }
                }
            }
        }
    }
}

pub(crate) fn model(feed: &Feed, id: &str, upstream: u64, start: u64, info: &Value) -> Value {
    let checkpoint =
        crate::synced_status::published(info, info["checkpoint_tso"].as_u64().unwrap_or(start));
    let mut replica = feed.replica.clone();
    redact_config(&mut replica, false);
    let mut result = json!({
        "upstream_id":upstream,"id":id,"keyspace":info["keyspace"].as_str().unwrap_or("default"),
        "sink_uri":mask(&feed.sink_uri),"create_time":feed.created_at,
        "start_ts":start,"target_ts":info["target_ts"].as_u64().unwrap_or(0),
        "config":replica,"state":info["state"],
        "creator_version":feed.creator_version.as_deref().unwrap_or(VERSION),"resolved_ts":checkpoint,"checkpoint_ts":checkpoint,
        "checkpoint_time":chrono::DateTime::from_timestamp_millis((checkpoint >> 18) as i64)
            .map(|t|t.format("%Y-%m-%d %H:%M:%S%.3f").to_string()).unwrap_or_default(),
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

pub(crate) fn list_model(feed: &Feed, id: &str, upstream: u64, start: u64, info: &Value) -> Value {
    let detail = model(feed, id, upstream, start, info);
    json!({"upstream_id":upstream,"id":id,"keyspace":info["keyspace"].as_str().unwrap_or("default"),"state":detail["state"],
        "checkpoint_tso":detail["checkpoint_ts"],"checkpoint_time":detail["checkpoint_time"],
        "error":if info["last_error"].is_null() {&info["last_warning"]} else {&info["last_error"]}})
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
    crate::go_uri::mask_public_sink(raw).unwrap_or_default()
}

#[cfg(test)]
#[path = "native_create/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "native_create/pinned_mask_sink_tests.rs"]
mod pinned_mask_sink_tests;
