//! CLI ReplicaConfig TOML -> native API JSON, using reflected upstream tags.
use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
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
                    if field.omit_empty && !field.pointer && empty {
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
    overlay(text, None)
}

pub(crate) fn update(text: &str, previous: &Value) -> Result<Value> {
    overlay(text, Some(previous))
}

/// Mirrors completeReplicaCfg: local validation skips storage I/O, then the
/// schema-registry CLI flag overrides the validated config.
pub(crate) async fn complete_create(
    replica: Value,
    sink_uri: &str,
    schema_registry: &str,
) -> Result<Value> {
    let uri = crate::go_uri::Uri::parse(sink_uri)?;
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

fn overlay(text: &str, previous: Option<&Value>) -> Result<Value> {
    static CONTRACT: OnceLock<Contract> = OnceLock::new();
    let contract = CONTRACT.get_or_init(|| {
        serde_json::from_str(include_str!("native_toml_schema.json"))
            .expect("embedded upstream TOML contract")
    });
    let document: toml_edit::DocumentMut = text.parse().context("invalid changefeed TOML")?;
    let value = table(document.as_table())?;
    contract.schema.bind(
        &value,
        previous.unwrap_or(&contract.defaults),
        "replica_config",
    )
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
mod tests;

#[cfg(test)]
mod pinned_redo_io_tests;
