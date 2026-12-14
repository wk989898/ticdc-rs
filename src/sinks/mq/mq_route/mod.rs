//! Native broker topic and partition dispatch. Hash input retains Source names
//! and typed values; only topic substitution normalizes identifiers.
use crate::{
    codec::Table,
    filter::{Filter, Spec as FilterSpec},
};
use anyhow::{ensure, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub case_sensitive: bool,
    pub rules: Vec<Rule>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    pub matcher: Vec<String>,
    pub topic: String,
    pub partition: String,
    pub index: String,
    pub columns: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TopicKind {
    Static,
    Dynamic,
}
impl Rule {
    fn topic_kind(&self) -> TopicKind {
        if self
            .topic
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            TopicKind::Static
        } else {
            TopicKind::Dynamic
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PartitionKind {
    Table,
    Ts,
    IndexValue,
    Columns,
    Key,
}
#[derive(Debug)]
pub struct DispatchError(pub String);
impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "[CDC:ErrDispatcherFailed]{}", self.0)
    }
}
impl std::error::Error for DispatchError {}

#[derive(Debug)]
pub(crate) struct TopicExpressionError {
    expression: String,
    pulsar: bool,
    avro: bool,
}
impl TopicExpressionError {
    fn code(&self) -> &'static str {
        if self.pulsar {
            "CDC:ErrPulsarTopicExprInvalid"
        } else {
            "CDC:ErrKafkaInvalidConfig"
        }
    }
}
impl std::fmt::Display for TopicExpressionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}]invalid topic expression: {}",
            self.code(),
            self.expression
        )?;
        if self.avro && !self.pulsar {
            write!(
                f,
                ": topic rule for Avro must contain {{schema}} and {{table}}"
            )?;
        }
        Ok(())
    }
}
impl std::error::Error for TopicExpressionError {}

impl Spec {
    pub fn from_replica(replica: &Value) -> Result<Option<Self>> {
        crate::table_route::Spec::from_replica(replica)?;
        let empty = Vec::new();
        let rules = replica["sink"]["dispatchers"].as_array().unwrap_or(&empty);
        let mut out = Vec::new();
        for rule in rules {
            let strings = |name: &str| -> Result<Vec<String>> {
                rule[name]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(|v| {
                        Ok(v.as_str()
                            .context("invalid native dispatcher string")?
                            .to_owned())
                    })
                    .collect()
            };
            out.push(Rule {
                matcher: strings("matcher")?,
                topic: rule["topic"].as_str().unwrap_or_default().into(),
                partition: rule["partition"].as_str().unwrap_or_default().into(),
                index: rule["index"].as_str().unwrap_or_default().into(),
                columns: strings("columns")?,
            });
        }
        Ok(Some(Self {
            case_sensitive: replica["case_sensitive"].as_bool().unwrap_or(false),
            rules: out,
        }))
    }
    pub fn compile(&self, pulsar: bool) -> Result<Router> {
        self.compile_for_codec(pulsar, false)
    }
    pub(crate) fn compile_for_codec(&self, pulsar: bool, avro: bool) -> Result<Router> {
        let mut rules = Vec::new();
        let full = regex::Regex::new(r"(?:persistent|non-persistent)://.*")?;
        let topic_pattern = regex::Regex::new(if pulsar {
            r"(^((persistent|non-persistent)://)[A-Za-z0-9{}._\-]*/[A-Za-z0-9{}._\-]*/[A-Za-z0-9{}._\-]*$)|(^[A-Za-z0-9._\-]*\{schema\}[A-Za-z0-9._\-]*\{table\}[A-Za-z0-9._\-]*)$"
        } else if avro {
            r"^[A-Za-z0-9._\-]*\{schema\}[A-Za-z0-9._\-]*\{table\}[A-Za-z0-9._\-]*$"
        } else {
            r"^[A-Za-z0-9._\-]*(\{schema\})?([A-Za-z0-9._\-]*\{table\})?[A-Za-z0-9._\-]*$"
        })?;
        for rule in &self.rules {
            let filter = FilterSpec {
                rules: rule.matcher.clone(),
                case_sensitive: self.case_sensitive,
            }
            .compile_catalog()?;
            if !rule.topic.is_empty() {
                let hard = rule
                    .topic
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c));
                if !hard {
                    // Native Pulsar accepts simple expressions without a
                    // slash; full names use its separate grammar.
                    let valid = if pulsar && !full.is_match(&rule.topic) {
                        !rule.topic.contains('/')
                    } else {
                        topic_pattern.is_match(&rule.topic)
                    };
                    if !valid {
                        return Err(TopicExpressionError {
                            expression: rule.topic.clone(),
                            pulsar,
                            avro,
                        }
                        .into());
                    }
                }
            }
            rules.push((filter, rule.clone()));
        }
        Ok(Router { rules, pulsar })
    }
}
pub struct Router {
    rules: Vec<(Filter, Rule)>,
    pulsar: bool,
}
#[derive(Debug, PartialEq, Eq)]
pub struct Partition {
    pub hash: u64,
    pub key: String,
}
impl Partition {
    pub fn index(&self, count: usize, pulsar: bool) -> usize {
        if pulsar {
            // The pinned Go Pulsar producer uses its default JavaStringHash.
            let hash = self
                .key
                .bytes()
                .fold(0_u32, |n, c| n.wrapping_mul(31).wrapping_add(u32::from(c)));
            hash as usize % count
        } else {
            (self.hash % count as u64) as usize
        }
    }
}
impl Router {
    fn rule(&self, db: &str, table: &str) -> Option<&Rule> {
        self.rules
            .iter()
            .find(|(filter, _)| filter.matches(db, table))
            .map(|(_, rule)| rule)
    }

    fn partition_rule(&self, db: &str, table: &str) -> (Option<&Rule>, PartitionKind) {
        let rule = self.rule(db, table);
        let name = rule.map(|r| r.partition.as_str()).unwrap_or("default");
        let kind = match crate::filter::go_lowercase(name).as_ref() {
            "default" | "table" => PartitionKind::Table,
            "ts" => PartitionKind::Ts,
            "index-value" | "rowid" => PartitionKind::IndexValue,
            "columns" => PartitionKind::Columns,
            _ if self.pulsar => PartitionKind::Key,
            _ => PartitionKind::Table,
        };
        (rule, kind)
    }
    pub fn topic(&self, db: &str, table: &str, default: &str) -> Result<String> {
        let Some(rule) = self.rule(db, table).filter(|r| !r.topic.is_empty()) else {
            return Ok(default.into());
        };
        if rule.topic_kind() == TopicKind::Static {
            return Ok(rule.topic.clone());
        }
        let normalize = |name: &str| {
            name.chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || "._-".contains(c) {
                        c
                    } else {
                        '_'
                    }
                })
                .collect::<String>()
        };
        let mut name = rule
            .topic
            .replace("{schema}", &normalize(db))
            .replace("{table}", &normalize(table));
        if name.len() > 249 {
            // Native substitution truncates bytes even for Pulsar expressions.
            // Do not panic or publish a different topic if that splits UTF-8.
            ensure!(
                name.is_char_boundary(249),
                "native topic truncation splits UTF-8"
            );
            name.truncate(249);
        }
        if name == "." {
            name = "_".into()
        } else if name == ".." {
            name = "__".into()
        }
        Ok(name)
    }
    pub fn ddl_topic(&self, db: &str, table: &str, default: &str) -> Result<String> {
        if table.is_empty() {
            Ok(default.into())
        } else {
            self.topic(db, table, default)
        }
    }
    pub(crate) fn ddl_event_topic(
        &self,
        db: &str,
        table: &str,
        previous: Option<(&str, &str)>,
        default: &str,
    ) -> Result<String> {
        let (db, table) = previous
            .filter(|(db, _)| !db.is_empty())
            .unwrap_or((db, table));
        self.ddl_topic(db, table, default)
    }

    pub fn active_topics<'a>(
        &self,
        tables: impl IntoIterator<Item = (&'a str, &'a str)>,
        default: &str,
    ) -> Result<Vec<String>> {
        let mut seen = std::collections::BTreeSet::new();
        let mut topics = Vec::new();
        for (db, table) in tables {
            let topic = self.topic(db, table, default)?;
            if seen.insert(topic.clone()) {
                topics.push(topic);
            }
        }
        if seen.insert(default.to_owned()) {
            topics.push(default.to_owned());
        }
        Ok(topics)
    }

    pub fn partition(&self, table: &Table, values: &[Value], ts: u64) -> Result<Partition> {
        ensure!(
            values.len() == table.columns.len(),
            "native partition column count mismatch"
        );
        let (rule, kind) = self.partition_rule(&table.db, &table.name);
        if kind == PartitionKind::Ts {
            return Ok(Partition {
                hash: ts,
                key: ts.to_string(),
            });
        }
        let mut hash = crate::kafka::table_hash(&table.db, &table.name);
        let offsets = match kind {
            PartitionKind::IndexValue => {
                let index = rule.map(|r| r.index.as_str()).unwrap_or_default();
                if index.is_empty() {
                    // Native hashing visits handle columns in schema order.
                    (0..table.columns.len())
                        .filter(|i| table.keys.iter().any(|(k, _)| k == i))
                        .map(|i| (i, table.columns[i].name.clone()))
                        .collect::<Vec<_>>()
                } else {
                    let schema: Value = serde_json::from_str(&table.fingerprint)?;
                    let item = schema["index_info"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|v| {
                            v["idx_name"]["O"].as_str().is_some_and(|n| {
                                crate::filter::go_lowercase(n) == crate::filter::go_lowercase(index)
                            })
                        })
                        .ok_or_else(|| {
                            DispatchError(format!(
                                "index not found when dispatch event, table: {}, index: {index}",
                                table.name
                            ))
                        })?;
                    item["idx_cols"]
                        .as_array()
                        .context("missing native index columns")?
                        .iter()
                        .map(|v| {
                            Ok((
                                v["offset"]
                                    .as_u64()
                                    .context("invalid native index offset")?
                                    as usize,
                                v["name"]["O"]
                                    .as_str()
                                    .context("missing native index column name")?
                                    .to_owned(),
                            ))
                        })
                        .collect::<Result<Vec<_>>>()?
                }
            }
            PartitionKind::Columns => rule
                .unwrap()
                .columns
                .iter()
                .map(|name| {
                    table
                        .columns
                        .iter()
                        .position(|c| {
                            crate::filter::go_lowercase(&c.name)
                                == crate::filter::go_lowercase(name)
                                && !c.virtual_generated()
                        })
                        .map(|i| (i, table.columns[i].name.clone()))
                        .ok_or_else(|| {
                            DispatchError(format!(
                                "column not found when dispatch event, table: {}, column: {name}",
                                table.name
                            ))
                            .into()
                        })
                })
                .collect::<Result<Vec<_>>>()?,
            PartitionKind::Table => Vec::new(),
            PartitionKind::Key => {
                return Ok(Partition {
                    hash: 0,
                    key: rule.unwrap().partition.clone(),
                })
            }
            PartitionKind::Ts => unreachable!("timestamp dispatch returned above"),
        };
        for (offset, name) in offsets {
            let column = table
                .columns
                .get(offset)
                .context("native index offset outside schema")?;
            if let Some(value) = column_bytes(column, &values[offset])? {
                hash ^= crc32(name.as_bytes().iter().copied().chain(value));
            }
        }
        let key = if matches!(kind, PartitionKind::IndexValue | PartitionKind::Columns) {
            hash.to_string()
        } else {
            format!("{}.{}", table.db, table.name)
        };
        Ok(Partition {
            hash: u64::from(hash),
            key,
        })
    }
}
fn crc32(bytes: impl Iterator<Item = u8>) -> u32 {
    let mut crc = !0_u32;
    for byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0xedb88320 } else { 0 };
        }
    }
    !crc
}
fn column_bytes(column: &crate::codec::Column, value: &Value) -> Result<Option<Vec<u8>>> {
    if value.is_null() {
        return Ok(None);
    }
    if matches!(column.tp, 249..=252) {
        return Ok(Some(
            STANDARD.decode(value.as_str().context("invalid blob dispatch value")?)?,
        ));
    }
    if matches!(column.tp, 15 | 253 | 254) && column.flag & 128 != 0 {
        let text = value.as_str().context("invalid binary dispatch value")?;
        ensure!(text.len() % 4 == 0, "invalid binary dispatch length");
        return Ok(Some(
            text.as_bytes()
                .chunks_exact(4)
                .map(|b| {
                    ensure!(&b[..2] == b"\\x", "invalid binary dispatch escape");
                    Ok(u8::from_str_radix(std::str::from_utf8(&b[2..])?, 16)?)
                })
                .collect::<Result<Vec<_>>>()?,
        ));
    }
    let text = if column.tp == 4 {
        (value.as_f64().context("invalid FLOAT dispatch value")? as f32).to_string()
    } else if column.tp == 5 {
        value
            .as_f64()
            .context("invalid DOUBLE dispatch value")?
            .to_string()
    } else if let Some(text) = value.as_str() {
        text.to_owned()
    } else if let Some(value) = value.as_bool() {
        u8::from(value).to_string()
    } else {
        value.to_string()
    };
    Ok(Some(text.into_bytes()))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod pinned_topic_tests;

#[cfg(test)]
#[path = "pinned_original_router_tests.rs"]
pub(crate) mod pinned_original_router_tests;

#[cfg(test)]
mod pinned_original_partition_tests;
