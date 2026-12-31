//! CLI ReplicaConfig TOML -> native API JSON, using reflected upstream tags.
use crate::compat::collections::BTreeMap;
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::OnceLock;

#[derive(Deserialize)]
struct Node {
    #[serde(default)]
    json: String,
    kind: String,
    #[serde(default)]
    pointer: bool,
    #[serde(default)]
    omit_empty: bool,
    zero: Option<Value>,
    #[serde(default)]
    fields: BTreeMap<String, Node>,
    element: Option<Box<Node>>,
}
#[derive(Deserialize)]
struct Contract {
    schema: Node,
    defaults: Value,
}
impl Node {
    fn bind(&self, input: &Value, previous: &Value, path: &str) -> Result<Value> {
        Ok(match self.kind.as_str() {
            "struct" => {
                let object = input
                    .as_object()
                    .with_context(|| format!("{path} must be a TOML table"))?;
                let mut result = if previous.is_object() {
                    previous.clone()
                } else {
                    self.zero.clone().unwrap_or_else(|| json!({}))
                };
                for (key, value) in object {
                    let field = self.fields.get(key).with_context(|| {
                        format!("unknown TOML configuration field {path}.{key}")
                    })?;
                    ensure!(
                        !field.json.is_empty(),
                        "unsupported TOML configuration field {path}.{key}"
                    );
                    let value =
                        field.bind(value, &result[&field.json], &format!("{path}.{key}"))?;
                    let empty = value.is_null()
                        || value == false
                        || value == 0
                        || value == ""
                        || value.as_array().is_some_and(Vec::is_empty)
                        || value.as_object().is_some_and(serde_json::Map::is_empty);
                    // These lists use omitzero in the update API. An explicit
                    // empty TOML array clears stored rules, while omission
                    // leaves the previous rules intact.
                    let rule_list =
                        matches!(field.json.as_str(), "dispatchers" | "txn_order_tables");
                    if field.omit_empty && !field.pointer && empty && !rule_list {
                        result.as_object_mut().unwrap().remove(&field.json);
                    } else {
                        result[&field.json] = value;
                    }
                }
                result
            }
            "slice" | "array" => Value::Array(
                input
                    .as_array()
                    .with_context(|| format!("{path} must be an array"))?
                    .iter()
                    .map(|value| {
                        self.element
                            .as_ref()
                            .context("missing TOML array element contract")?
                            .bind(value, &Value::Null, path)
                    })
                    .collect::<Result<_>>()?,
            ),
            "map" => {
                let mut object = serde_json::Map::new();
                for (key, value) in input
                    .as_object()
                    .with_context(|| format!("{path} must be a table"))?
                {
                    object.insert(
                        key.clone(),
                        self.element
                            .as_ref()
                            .context("missing TOML map contract")?
                            .bind(value, &Value::Null, path)?,
                    );
                }
                Value::Object(object)
            }
            "duration" => {
                if let Some(text) = input.as_str() {
                    json!(crate::config_binding::parse_duration(text).map_err(anyhow::Error::msg)?)
                } else {
                    json!(input
                        .as_i64()
                        .with_context(|| format!("{path} must be a duration"))?)
                }
            }
            "string" => {
                ensure!(input.is_string(), "{path} must be a string");
                input.clone()
            }
            "bool" => {
                ensure!(input.is_boolean(), "{path} must be a bool");
                input.clone()
            }
            kind if kind.starts_with("uint") => {
                let value = input
                    .as_u64()
                    .with_context(|| format!("{path} must be an unsigned integer"))?;
                let bits = kind
                    .strip_prefix("uint")
                    .unwrap()
                    .parse::<u32>()
                    .unwrap_or(64);
                ensure!(
                    bits == 64 || value < 1u64 << bits,
                    "{path} overflows {kind}"
                );
                json!(value)
            }
            kind if kind.starts_with("int") => {
                let value = input
                    .as_i64()
                    .with_context(|| format!("{path} must be an integer"))?;
                let bits = kind
                    .strip_prefix("int")
                    .unwrap()
                    .parse::<u32>()
                    .unwrap_or(64);
                ensure!(
                    bits == 64 || (-(1i64 << (bits - 1))..(1i64 << (bits - 1))).contains(&value),
                    "{path} overflows {kind}"
                );
                json!(value)
            }
            "float32" | "float64" => {
                ensure!(input.is_number(), "{path} must be a number");
                input.clone()
            }
            kind => bail!("unsupported TOML configuration type {kind} at {path}"),
        })
    }
}

pub(crate) fn replica(text: &str) -> Result<Value> {
    Ok(create_options(text)?.0)
}

pub(crate) fn create_options(text: &str) -> Result<(Value, bool)> {
    overlay(text, None)
}

pub(crate) fn update(text: &str, previous: &Value) -> Result<Value> {
    Ok(overlay(text, Some(previous))?.0)
}

/// Mirrors completeReplicaCfg: local validation skips storage I/O, then the
/// schema-registry CLI flag overrides the validated config.
pub(crate) async fn complete_create(
    replica: Value,
    sink_uri: &str,
    schema_registry: &str,
) -> Result<Value> {
    let uri = crate::compat::uri::Uri::parse(sink_uri)?;
    let mut replica = crate::replica_validation::validate_and_adjust_with_options(
        replica,
        uri,
        crate::replica_validation::RedoIoCheck::CLI,
        crate::preflight_storage::check,
    )
    .await?
    .replica;
    if !schema_registry.is_empty() {
        replica["sink"]["schema_registry"] = json!(schema_registry);
    }
    Ok(replica)
}

fn overlay(text: &str, previous: Option<&Value>) -> Result<(Value, bool)> {
    let contract = contract();
    let document: toml_edit::DocumentMut = text.parse().context("invalid changefeed TOML")?;
    let mut value = table(document.as_table())?;
    let pause = if previous.is_none() {
        value
            .as_object_mut()
            .unwrap()
            .remove("pause")
            .map(|v| v.as_bool().context("pause must be a boolean"))
            .transpose()?
            .unwrap_or(false)
    } else {
        false
    };
    let replica = contract.schema.bind(
        &value,
        previous.unwrap_or(&contract.defaults),
        "replica_config",
    )?;
    Ok((replica, pause))
}

fn contract() -> &'static Contract {
    static CONTRACT: OnceLock<Contract> = OnceLock::new();
    CONTRACT.get_or_init(|| {
        serde_json::from_str(include_str!("native_toml_schema.json"))
            .expect("embedded upstream TOML contract")
    })
}

/// Project API fields back through their TOML tags. Do not transform keys
/// inside user-provided maps or synthesize absent configuration fields.
fn project(value: &Value, node: Option<&Node>, duration: fn(i64) -> String) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .filter_map(|(key, value)| {
                    if value.is_null() {
                        return None;
                    }
                    let field = node.and_then(|n| n.fields.iter().find(|(_, f)| f.json == *key));
                    let name = match field {
                        Some((tag, _)) => tag.clone(),
                        None if node.is_some_and(|n| n.kind == "map") => key.clone(),
                        _ => key.replace('_', "-"),
                    };
                    Some((name, project(value, field.map(|(_, f)| f), duration)))
                })
                .collect(),
        ),
        Value::Array(values) => Value::Array(
            values
                .iter()
                .filter(|v| !v.is_null())
                .map(|v| project(v, node.and_then(|n| n.element.as_deref()), duration))
                .collect(),
        ),
        Value::Number(n) if node.is_some_and(|n| n.kind == "duration") => n
            .as_i64()
            .map(|n| json!(duration(n)))
            .unwrap_or_else(|| value.clone()),
        _ => value.clone(),
    }
}

pub(crate) fn detail(mut item: Value, duration: fn(i64) -> String) -> Result<String> {
    let fields = item.as_object_mut().context("invalid changefeed detail")?;
    fields.remove("gid");
    let config = fields
        .remove("config")
        .context("missing replica configuration")?;
    let mut result = project(&item, None, duration);
    result["config"] = project(&config, Some(&contract().schema), duration);
    Ok(toml_edit::ser::to_string(&result)?)
}

fn table(table: &toml_edit::Table) -> Result<Value> {
    let mut values = serde_json::Map::new();
    for (key, item) in table.iter() {
        let value = match item {
            toml_edit::Item::Table(t) => self::table(t)?,
            toml_edit::Item::ArrayOfTables(tables) => {
                Value::Array(tables.iter().map(self::table).collect::<Result<_>>()?)
            }
            toml_edit::Item::Value(v) => scalar(v)?,
            toml_edit::Item::None => continue,
        };
        values.insert(key.to_owned(), value);
    }
    Ok(Value::Object(values))
}
fn scalar(value: &toml_edit::Value) -> Result<Value> {
    Ok(match value {
        toml_edit::Value::String(v) => json!(v.value()),
        toml_edit::Value::Integer(v) => json!(v.value()),
        toml_edit::Value::Float(v) => {
            ensure!(v.value().is_finite(), "non-finite TOML number");
            json!(v.value())
        }
        toml_edit::Value::Boolean(v) => json!(v.value()),
        toml_edit::Value::Array(v) => Value::Array(v.iter().map(scalar).collect::<Result<_>>()?),
        toml_edit::Value::InlineTable(v) => Value::Object(
            v.iter()
                .map(|(k, v)| Ok((k.to_owned(), scalar(v)?)))
                .collect::<Result<_>>()?,
        ),
        toml_edit::Value::Datetime(_) => {
            bail!("datetime values are not valid changefeed configuration fields")
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn paused_cli_overlay_retains_omitted_nested_values_and_replaces_explicit_ones() {
        let old = replica("memory-quota=8388608\n[filter]\nrules=['app.*']\n[scheduler]\nenable-table-across-nodes=true\nregion-threshold=20\nregion-count-per-span=10\n").unwrap();
        let next = update("enable-sync-point=true\nsync-point-interval='30.5s'\n[scheduler]\nregion-threshold=2\n", &old).unwrap();
        assert_eq!(next["filter"], old["filter"]);
        assert_eq!(next["memory_quota"], 8388608);
        assert_eq!(next["scheduler"]["enable_table_across_nodes"], true);
        assert_eq!(next["scheduler"]["region_threshold"], 2);
        assert_eq!(next["scheduler"]["region_count_per_span"], 10);
        assert_eq!(next["sync_point_interval"], 30_500_000_000u64);
        assert_eq!(
            update("enable-sync-point=false", &next).unwrap()["enable_sync_point"],
            false
        );
    }
    #[test]
    fn upstream_toml_decoding_and_api_projection() {
        let cases: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/replica-toml-native.json"
        ))
        .unwrap();
        for case in cases.as_array().unwrap() {
            let result = replica(case["toml"].as_str().unwrap());
            if let Some(value) = case.get("value") {
                assert_eq!(result.unwrap(), *value, "{}", case["toml"]);
            } else {
                assert!(result.is_err(), "{}", case["toml"]);
            }
        }
    }

    #[test]
    fn creation_pause_is_typed_and_never_persisted_in_replica_config() {
        let (config, paused) = create_options("pause = true\n[filter]\nrules = ['app.*']").unwrap();
        assert!(paused);
        assert!(config.get("pause").is_none());
        assert!(!create_options("").unwrap().1);
        assert!(!create_options("pause = false").unwrap().1);
        assert!(create_options("pause = 'true'").is_err());
        assert!(update("pause = true", &config).is_err());
    }
}

#[cfg(test)]
mod pinned_redo_io_tests {
    use super::*;

    struct TemporaryConfig(std::path::PathBuf);
    impl Drop for TemporaryConfig {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn reference(name: &str) -> Value {
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/redo-io-options-native.json"
        ))
        .unwrap();
        rows.into_iter().find(|row| row["name"] == name).unwrap()
    }

    #[tokio::test]
    async fn original_cli_config_skips_consistent_storage_io_check() {
        let temporary = TemporaryConfig(
            std::env::temp_dir().join(format!("redo-cli-{}.toml", uuid::Uuid::new_v4())),
        );
        let path = &temporary.0;
        let content = "[consistent]\nlevel = \"eventual\"\nstorage = \"s3:///test/prefix\"\n";
        let written = std::fs::write(path, content);
        assert!(written.is_ok());
        let result = complete_create(
            replica(&std::fs::read_to_string(path).unwrap()).unwrap(),
            "blackhole://",
            "",
        )
        .await;
        assert!(result.is_ok());
        let adjusted = result.unwrap();
        assert_eq!(adjusted["consistent"]["level"], "eventual");
        assert_eq!(adjusted["consistent"]["storage"], "s3:///test/prefix");
        let row = json!({"name":"cli-skip","success":true,"code":null,"enabled":false,
                     "level":adjusted["consistent"]["level"],
                     "storage":adjusted["consistent"]["storage"]});
        let expected = reference("cli-skip");
        for (key, value) in row.as_object().unwrap() {
            assert_eq!(expected[key], *value, "{key}");
        }
        let serialized = adjusted.to_string();
        assert!(!serialized.contains("EnableRedoIOCheck"));
        assert!(!serialized.contains("enable_redo_io_check"));
        assert!(!serialized.contains("enable-redo-io-check"));
        println!("REDO_IO_WITNESS {}", row);
    }

    #[tokio::test]
    async fn original_cli_config_still_validates_consistent_compression() {
        let temporary = TemporaryConfig(
            std::env::temp_dir().join(format!("redo-cli-{}.toml", uuid::Uuid::new_v4())),
        );
        let path = &temporary.0;
        let content = "[consistent]\nlevel = \"eventual\"\nstorage = \"nfs:///ticdc-cli-should-not-io-check\"\ncompression = \"snappy\"\n";
        let written = std::fs::write(path, content);
        assert!(written.is_ok());
        let result = complete_create(
            replica(&std::fs::read_to_string(path).unwrap()).unwrap(),
            "blackhole://",
            "",
        )
        .await;
        assert!(result.is_err());
        let error = result.unwrap_err();
        assert!(error.to_string().contains("consistent.compression"));
        let row = json!({"name":"cli-invalid-compression","success":false,
                     "code":"CDC:ErrInvalidReplicaConfig"});
        let expected = reference("cli-invalid-compression");
        assert!(expected["error"]
            .as_str()
            .unwrap()
            .contains("consistent.compression"));
        for (key, value) in row.as_object().unwrap() {
            assert_eq!(expected[key], *value, "{key}");
        }
        println!("REDO_IO_WITNESS {}", row);
    }
}
