//! Pinned native metadata decoding and VerifyAndComplete, before adoption fences.
use super::{contract, Value};
use anyhow::{ensure, Context, Result};
use serde_json::json;

pub(crate) struct Loaded {
    pub name: String,
    pub keyspace: String,
    pub gid: crate::native_create::Gid,
    pub lookup_identity_used: bool,
    pub start_ts: u64,
    pub checkpoint_ts: u64,
    pub replica: Value,
}

fn uint(value: &Value) -> Result<u64> {
    if value.is_null() {
        Ok(0)
    } else {
        value.as_u64().context("invalid native unsigned integer")
    }
}

pub(crate) fn load(
    info: &Value,
    status: &Value,
    name: &str,
    generated_gid: crate::native_create::Gid,
) -> Result<Loaded> {
    ensure!(info.is_object(), "native changefeed info must be an object");
    let created = info["create-time"]
        .as_str()
        .context("missing native create-time")?;
    let time = chrono::DateTime::parse_from_rfc3339(created)?;
    let start = uint(&info["start-ts"])?;
    let start_ts = if start == 0 {
        let millis = u64::try_from(time.timestamp_millis())
            .context("native create-time precedes the TSO epoch")?;
        ensure!(millis <= u64::MAX >> 18, "native create-time overflow");
        millis << 18
    } else {
        start
    };
    let checkpoint_ts = if status.is_null() {
        start_ts
    } else {
        ensure!(
            status.is_object(),
            "native changefeed status must be an object"
        );
        uint(&status["checkpoint-ts"])?
    };
    let mut config = info["config"].clone();
    ensure!(config.is_object(), "native changefeed config is missing");
    // Check typed fields before replacing zero/default values. In particular,
    // a negative memory quota must not become a valid default quota.
    let raw_api = contract().schema.read(&config)?;
    crate::config_binding::bind_update(&serde_json::to_vec(&json!({"replica_config":raw_api}))?)?;
    let defaults = &contract().native_defaults;
    for field in [
        "filter",
        "mounter",
        "sink",
        "consistent",
        "scheduler",
        "integrity",
        "changefeed-error-stuck-duration",
        "synced-status",
    ] {
        if config[field].is_null() {
            config[field] = defaults[field].clone();
        }
    }
    if uint(&config["memory-quota"])? == 0 {
        config["memory-quota"] = defaults["memory-quota"].clone();
    }
    let scheduler = &mut config["scheduler"];
    for field in [
        "region-threshold",
        "region-count-per-span",
        "region-count-refresh-interval",
        "scheduling-task-count-per-node",
        "balance-score-threshold",
    ] {
        if scheduler[field].as_f64().unwrap_or_default() <= 0.0 {
            scheduler[field] = defaults["scheduler"][field].clone();
        }
    }
    if scheduler["write-key-threshold"]
        .as_f64()
        .unwrap_or_default()
        < 0.0
    {
        scheduler["write-key-threshold"] = defaults["scheduler"]["write-key-threshold"].clone();
    }
    let min = scheduler["min-traffic-percentage"]
        .as_f64()
        .unwrap_or_default();
    if min <= 0.0 || min >= 1.0 {
        scheduler["min-traffic-percentage"] =
            defaults["scheduler"]["min-traffic-percentage"].clone();
    }
    if scheduler["max-traffic-percentage"]
        .as_f64()
        .unwrap_or_default()
        <= 1.0
    {
        scheduler["max-traffic-percentage"] =
            defaults["scheduler"]["max-traffic-percentage"].clone();
    }
    let uri = crate::compat::uri::Uri::parse(
        info["sink-uri"]
            .as_str()
            .context("missing native sink-uri")?,
    )?;
    if uri.scheme != "blackhole" {
        let mq = matches!(
            uri.scheme.as_str(),
            "kafka" | "kafka+ssl" | "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
        );
        let storage = matches!(
            uri.scheme.as_str(),
            "file" | "s3" | "gcs" | "gs" | "azblob" | "azure" | "noop"
        );
        let sql = matches!(
            uri.scheme.as_str(),
            "mysql" | "mysql+ssl" | "tidb" | "tidb+ssl"
        );
        if !mq {
            if let Some(rules) = config["sink"]["dispatchers"].as_array_mut() {
                for rule in rules.iter_mut().filter(|rule| !rule.is_null()) {
                    for field in ["dispatcher", "partition", "index", "topic"] {
                        rule[field] = json!("");
                    }
                    rule["columns"] = Value::Null;
                }
            }
            for field in [
                "schema-registry",
                "encoder-concurrency",
                "only-output-updated-columns",
                "delete-only-output-handle-key-columns",
                "ddl-dispatch-rule",
                "content-compatible",
                "kafka-config",
            ] {
                config["sink"][field] = Value::Null;
            }
        } else if config["sink"]["protocol"] != "avro" {
            config["sink"]["schema-registry"] = Value::Null;
        }
        if !storage {
            for field in [
                "csv",
                "date-separator",
                "enable-partition-separator",
                "file-index-digit",
                "cloud-storage-config",
            ] {
                config["sink"][field] = Value::Null;
            }
        }
        if !sql {
            for field in [
                "enable-sync-point",
                "bdr-mode",
                "sync-point-interval",
                "sync-point-retention",
            ] {
                config[field] = Value::Null;
            }
            config["sink"]["safe-mode"] = Value::Null;
            config["sink"]["mysql-config"] = Value::Null;
        } else {
            config["sink"]["protocol"] = Value::Null;
            config["sink"]["terminator"] = Value::Null;
        }
    }
    let display = &info["id"]["display"];
    let embedded = display["name"].as_str().unwrap_or_default();
    let lookup_identity_used = embedded.is_empty();
    let (name, keyspace, gid) = if lookup_identity_used {
        (name.to_owned(), "default".to_owned(), generated_gid)
    } else {
        let keyspace = display["keyspace"]
            .as_str()
            .filter(|v| !v.is_empty())
            .or_else(|| display["namespace"].as_str())
            .unwrap_or_default();
        (
            embedded.to_owned(),
            keyspace.to_owned(),
            crate::native_create::Gid {
                low: uint(&info["id"]["id"]["low"])?,
                high: uint(&info["id"]["id"]["high"])?,
            },
        )
    };
    let mut replica = contract().schema.read(&config)?;
    // ToAPIReplicaConfig intentionally leaves this deprecated request field
    // unset even when an old native SinkConfig serialized a value for it.
    replica["sink"]
        .as_object_mut()
        .context("missing converted sink configuration")?
        .remove("enable_kafka_sink_v2");
    Ok(Loaded {
        name,
        keyspace,
        gid,
        lookup_identity_used,
        start_ts,
        checkpoint_ts,
        replica,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_loader_matches_native_completion_identity_and_checkpoint_getters() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/legacy-adoption-native.json"
        ))
        .unwrap();
        let rows = fixture["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 43);
        let scheduler: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/legacy-scheduler-native.json"
        ))
        .unwrap();
        let saved = scheduler["cases"].as_array().unwrap();
        assert_eq!(saved.len(), 2);
        let mut completed = 0;
        for row in rows.iter().chain(saved) {
            let result = load(
                &row["info"],
                &row["status"],
                row["key"].as_str().unwrap(),
                crate::native_create::Gid { low: 23, high: 19 },
            );
            if row.get("info_error").is_some()
                || row.get("status_error").is_some()
                || row.get("native_panic").is_some()
            {
                assert!(result.is_err(), "{}", row["name"]);
                continue;
            }
            let got = result.unwrap_or_else(|error| panic!("{}: {error:#}", row["name"]));
            assert_eq!(got.replica, row["api_replica"], "{}", row["name"]);
            assert_eq!(got.start_ts, row["start_ts"].as_u64().unwrap());
            assert_eq!(got.checkpoint_ts, row["checkpoint_ts"].as_u64().unwrap());
            assert_eq!(got.lookup_identity_used, row["lookup_identity_used"]);
            let id = &row["completed_info"]["id"];
            assert_eq!(got.name, id["display"]["name"]);
            assert_eq!(got.keyspace, id["display"]["keyspace"]);
            assert_eq!(got.gid.low, id["id"]["low"].as_u64().unwrap());
            assert_eq!(got.gid.high, id["id"]["high"].as_u64().unwrap());
            completed += 1;
        }
        assert_eq!(completed, 39);
    }
}
