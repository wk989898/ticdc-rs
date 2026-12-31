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
            // The reference Pulsar producer uses its default JavaStringHash.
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
        let kind = match crate::filter::simple_lowercase(name).as_ref() {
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
        let mut seen = crate::compat::collections::BTreeSet::new();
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

    #[cfg(test)]
    pub fn partition(&self, table: &Table, values: &[Value], ts: u64) -> Result<Partition> {
        self.plan(table)?.partition(values, ts)
    }

    pub(crate) fn cached_plan<'a>(
        &self,
        table: &Table,
        plans: &'a crate::mq::plans::Plans,
    ) -> Result<&'a PartitionPlan> {
        crate::mq::plans::prepare(&plans.routing, || self.plan(table))
    }

    pub(crate) fn plan(&self, table: &Table) -> Result<PartitionPlan> {
        let (rule, kind) = self.partition_rule(&table.db, &table.name);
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
                                crate::filter::simple_lowercase(n)
                                    == crate::filter::simple_lowercase(index)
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
                            crate::filter::simple_lowercase(&c.name)
                                == crate::filter::simple_lowercase(name)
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
            PartitionKind::Table | PartitionKind::Key | PartitionKind::Ts => Vec::new(),
        };
        let hash = match kind {
            PartitionKind::Key | PartitionKind::Ts => 0,
            _ => crate::kafka::table_hash(&table.db, &table.name),
        };
        let key = match kind {
            PartitionKind::Table => Some(format!("{}.{}", table.db, table.name)),
            PartitionKind::Key => Some(rule.unwrap().partition.clone()),
            _ => None,
        };
        let offsets = offsets
            .into_iter()
            .map(|(offset, name)| {
                let col = table
                    .columns
                    .get(offset)
                    .context("native index offset outside schema")?;
                Ok((offset, name, col.tp, col.flag))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(PartitionPlan {
            width: table.columns.len(),
            kind,
            hash,
            key,
            offsets,
        })
    }
}

pub(crate) struct PartitionPlan {
    width: usize,
    kind: PartitionKind,
    hash: u32,
    key: Option<String>,
    offsets: Vec<(usize, String, u64, u64)>,
}

impl PartitionPlan {
    pub(crate) fn include_columns(&self, mask: &mut [bool]) {
        for &(i, ..) in &self.offsets {
            mask[i] = true;
        }
    }

    fn hash(&self, values: &[impl crate::codec::WireCell], ts: u64) -> Result<u64> {
        ensure!(
            values.len() == self.width,
            "native partition column count mismatch"
        );
        if self.kind == PartitionKind::Ts {
            return Ok(ts);
        }
        let mut hash = self.hash;
        const CRC: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC);
        for (offset, name, tp, flag) in &self.offsets {
            let input = &values[*offset];
            let json;
            let value = if let Some(raw) = input.raw_bytes() {
                std::borrow::Cow::Borrowed(raw)
            } else {
                match input.text() {
                    Some(s) if matches!(*tp, 15 | 253 | 254) && flag & 128 == 0 => {
                        std::borrow::Cow::Borrowed(s.as_bytes())
                    }
                    _ => {
                        json = input.json();
                        let Some(bytes) = column_bytes(*tp, *flag, &json)? else {
                            continue;
                        };
                        bytes
                    }
                }
            };
            let mut crc = CRC.digest();
            crc.update(name.as_bytes());
            crc.update(&value);
            hash ^= crc.finalize();
        }
        Ok(u64::from(hash))
    }

    pub(crate) fn partition(
        &self,
        values: &[impl crate::codec::WireCell],
        ts: u64,
    ) -> Result<Partition> {
        let hash = self.hash(values, ts)?;
        Ok(Partition {
            hash,
            key: self.key.clone().unwrap_or_else(|| hash.to_string()),
        })
    }

    pub(crate) fn kafka_index(
        &self,
        values: &[impl crate::codec::WireCell],
        ts: u64,
        count: usize,
    ) -> Result<usize> {
        ensure!(count > 0, "Kafka topic has no partitions");
        Ok((self.hash(values, ts)? % count as u64) as usize)
    }
}
fn column_bytes<'a>(
    tp: u64,
    flag: u64,
    value: &'a Value,
) -> Result<Option<std::borrow::Cow<'a, [u8]>>> {
    if value.is_null() {
        return Ok(None);
    }
    if matches!(tp, 249..=252) {
        return Ok(Some(
            STANDARD
                .decode(value.as_str().context("invalid blob dispatch value")?)?
                .into(),
        ));
    }
    if matches!(tp, 15 | 253 | 254) && flag & 128 != 0 {
        let text = value.as_str().context("invalid binary dispatch value")?;
        ensure!(text.len() % 4 == 0, "invalid binary dispatch length");
        return Ok(Some(
            text.as_bytes()
                .chunks_exact(4)
                .map(|b| {
                    ensure!(&b[..2] == b"\\x", "invalid binary dispatch escape");
                    Ok(u8::from_str_radix(std::str::from_utf8(&b[2..])?, 16)?)
                })
                .collect::<Result<Vec<_>>>()?
                .into(),
        ));
    }
    let text = if tp == 4 {
        (value.as_f64().context("invalid FLOAT dispatch value")? as f32).to_string()
    } else if tp == 5 {
        value
            .as_f64()
            .context("invalid DOUBLE dispatch value")?
            .to_string()
    } else if let Some(text) = value.as_str() {
        return Ok(Some(std::borrow::Cow::Borrowed(text.as_bytes())));
    } else if let Some(value) = value.as_bool() {
        u8::from(value).to_string()
    } else {
        value.to_string()
    };
    Ok(Some(text.into_bytes().into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pulsar_topic_rejects_a_native_byte_truncation_that_splits_utf8() {
        let router = Spec {
            case_sensitive: true,
            rules: vec![Rule {
                matcher: vec!["*.*".into()],
                topic: "é".repeat(125),
                partition: "default".into(),
                index: String::new(),
                columns: Vec::new(),
            }],
        }
        .compile(true)
        .unwrap();
        assert!(router
            .topic("db", "t", "events")
            .unwrap_err()
            .to_string()
            .contains("splits UTF-8"));
    }

    #[test]
    fn partition_and_topic_corpus() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-dispatch-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["case_count"], 1344);
        for (number, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
            let input = &fixture["tables"][case["table"].as_str().unwrap()];
            let table = Table::from_value(
                &input["schema"],
                input["schema_name"].as_str().unwrap(),
                input["table_name"].as_str().unwrap(),
            )
            .unwrap();
            let pulsar = case["pulsar"].as_bool().unwrap();
            let router = Spec {
                case_sensitive: case["case_sensitive"].as_bool().unwrap(),
                rules: vec![serde_json::from_value(case["rule"].clone()).unwrap()],
            }
            .compile(pulsar)
            .unwrap();
            assert_eq!(
                router.topic(&table.db, &table.name, "events").unwrap(),
                case["topic"],
                "case {number}"
            );
            let actual = router.partition(
                &table,
                input["values"].as_array().unwrap(),
                case["ts"].as_u64().unwrap(),
            );
            if case["error"] == true {
                assert!(
                    actual.unwrap_err().is::<DispatchError>(),
                    "case {number}: {case}"
                );
            } else {
                let actual = actual.unwrap();
                assert_eq!(actual.key, case["key"], "case {number}: {case}");
                let count = case["count"].as_u64().unwrap() as usize;
                if !pulsar {
                    let plan = router.plan(&table).unwrap();
                    let values = input["values"].as_array().unwrap();
                    let ts = case["ts"].as_u64().unwrap();
                    assert_eq!(
                        plan.kafka_index(values, ts, count).unwrap(),
                        actual.index(count, false),
                        "case {number}"
                    );
                    assert_eq!(
                        actual.index(count, false) as u64,
                        case["partition"],
                        "case {number}"
                    );
                } else {
                    assert_eq!(
                        actual.index(count, true) as u64,
                        case["pulsar_partition"],
                        "case {number}"
                    );
                }
            }
        }
        for case in fixture["topics"].as_array().unwrap() {
            let router = Spec {
                case_sensitive: true,
                rules: vec![Rule {
                    matcher: vec!["*.*".into()],
                    topic: case["expression"].as_str().unwrap().into(),
                    partition: "default".into(),
                    index: String::new(),
                    columns: Vec::new(),
                }],
            }
            .compile(case["pulsar"].as_bool().unwrap());
            if case["error"] == true {
                assert!(router.is_err(), "topic {case}");
            } else {
                let router = router.unwrap();
                assert_eq!(
                    router
                        .ddl_topic(case["schema"].as_str().unwrap(), "", "events")
                        .unwrap(),
                    case["schema_ddl_topic"],
                    "schema DDL {case}"
                );
                assert_eq!(
                    router
                        .topic(
                            case["schema"].as_str().unwrap(),
                            case["table"].as_str().unwrap(),
                            "events"
                        )
                        .unwrap(),
                    case["topic"],
                    "topic {case}"
                );
            }
        }
    }
}

#[cfg(test)]
mod pinned_topic_tests {
    use super::*;

    fn spec(expression: &str) -> Spec {
        Spec {
            case_sensitive: true,
            rules: vec![Rule {
                matcher: vec!["*.*".into()],
                topic: expression.into(),
                partition: "default".into(),
                index: String::new(),
                columns: Vec::new(),
            }],
        }
    }

    #[test]
    fn static_topic_dispatcher() {
        let router = spec("cdctest").compile(false).unwrap();
        assert_eq!(router.topic("db1", "tbl1", "events").unwrap(), "cdctest");
    }

    #[test]
    fn dynamic_topic_for_schema() {
        let router = spec("hello_{schema}_world").compile(false).unwrap();
        for (schema, table, expected) in [
            ("test1", "tb1", "hello_test1_world"),
            ("test1", "tb2", "hello_test1_world"),
            ("test2", "tb1", "hello_test2_world"),
            ("test2", "tb2", "hello_test2_world"),
        ] {
            assert_eq!(router.topic(schema, table, "events").unwrap(), expected);
        }
    }

    #[test]
    fn dynamic_topic_for_table() {
        let router = spec("{schema}_{table}").compile(false).unwrap();
        for (schema, table, expected) in [
            ("test1", "tb1", "test1_tb1"),
            ("test1", "tb2", "test1_tb2"),
            ("test2", "tb1", "test2_tb1"),
            ("test2", "tb2", "test2_tb2"),
        ] {
            assert_eq!(router.topic(schema, table, "events").unwrap(), expected);
        }
    }

    #[test]
    fn schema_optional() {
        let router = spec("prefix_{table}").compile(false).unwrap();
        assert_eq!(
            router.topic("test", "table1", "events").unwrap(),
            "prefix_table1"
        );
    }

    #[test]
    fn table_optional() {
        let router = spec("prefix_{schema}").compile(false).unwrap();
        assert_eq!(
            router.topic("test", "abc", "events").unwrap(),
            "prefix_test"
        );
    }

    #[test]
    fn invalid_expression_class_and_context() {
        let invalid = "%invalid{schema}";
        for avro in [false, true] {
            let error = spec(invalid).compile_for_codec(false, avro).err().unwrap();
            let typed = error.downcast_ref::<TopicExpressionError>().unwrap();
            assert_eq!(typed.code(), "CDC:ErrKafkaInvalidConfig");
            assert!(error.to_string().contains(invalid));
            if avro {
                assert!(error.to_string().contains("Avro"));
            }
        }
    }

    #[test]
    fn substitution_table() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pinned-topic-dispatch.json"
        ))
        .unwrap();
        for case in fixture["original_substitution_cases"].as_array().unwrap() {
            let expression = case["expression"].as_str().unwrap();
            let router = spec(expression).compile(false);
            let wanted_error = case["wantErr"].as_str().unwrap_or_default();
            if !wanted_error.is_empty() {
                let error = router.err().unwrap();
                assert!(error.downcast_ref::<TopicExpressionError>().is_some());
                assert!(error.to_string().contains(wanted_error), "{case}: {error}");
            } else {
                assert_eq!(
                    router
                        .unwrap()
                        .topic(
                            case["schema"].as_str().unwrap_or_default(),
                            case["table"].as_str().unwrap_or_default(),
                            "events"
                        )
                        .unwrap(),
                    case["expected"].as_str().unwrap(),
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn avro_codec_entry_validation() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/pinned-topic-dispatch.json"
        ))
        .unwrap();
        assert_eq!(fixture["codec_cases"].as_array().unwrap().len(), 26);
        for case in fixture["codec_cases"].as_array().unwrap() {
            let expression = case["expression"].as_str().unwrap();
            let avro = case["avro"].as_bool().unwrap();
            let mut sink = crate::kafka::Spec::parse(
            if avro {
                "kafka://127.0.0.1:9092/events?protocol=avro&schema-registry=http://127.0.0.1:8081"
            } else {
                "kafka://127.0.0.1:9092/events?protocol=open-protocol"
            },
            Vec::new(),
        )
        .unwrap();
            sink.native_router = Some(spec(expression));
            let result = sink.validate();
            if case["error"] == true {
                assert_eq!(case["kafka_invalid_config"], true);
                let error = result.err().unwrap();
                assert_eq!(
                    error.downcast_ref::<TopicExpressionError>().unwrap().code(),
                    "CDC:ErrKafkaInvalidConfig",
                    "{case}"
                );
                assert!(error.to_string().contains(expression), "{case}");
                if avro {
                    assert!(error.to_string().contains("Avro"), "{case}");
                }
            } else {
                result.unwrap();
                assert_eq!(
                    spec(expression)
                        .compile_for_codec(false, avro)
                        .unwrap()
                        .topic("Mixed", "Orders", "events")
                        .unwrap(),
                    case["topic"],
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn pulsar_expression_rfc_and_substitution() {
        let fixture: Value = serde_json::from_str(r#"{"original_pulsar_cases":[{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://","name":"like a full topic ,no {schema}","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://{schema}","name":"like a full topic","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://public","name":"like a full topic ,no {schema}","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://public_test-table","name":"like a full topic ,no {schema}","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://public/_test-table","name":"like a full topic ,need '/' after 'test-table'","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of a <topic> and topic name must contain '{schema}'and simple topic name must not contain '/')","original":{"expression":"persistent_public/test__{table}","name":"like a full topic","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://{schema}_{table}","name":"like a full topic","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://{schema}/{table}/test/name","name":"like a full topic, but more '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"persistent://test/{table}/test/name/admin","name":"like a full topic, but more '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"non-persistent://public/test_{schema}_{table}","name":"like a full topic, but less '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":true,"is_pulsar_invalid_expression":true,"message":"[CDC:ErrPulsarTopicExprInvalid]invalid topic expression%!(EXTRA string=it should be in the format of <tenant>/<namespace>/<topic> or <topic> and topic name must contain '{schema}')","original":{"expression":"non-persistent://public/test {table}_123456aaaa","name":"like a full topic, but less '/' ","wantErr":"invalid topic expression"},"rfc_code":"CDC:ErrPulsarTopicExprInvalid","schema":"schema","table":"table"},{"error":false,"original":{"expectedTopic":"public","expression":"public","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"public"},{"error":false,"original":{"expectedTopic":"_xyz","expression":"_xyz","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"_xyz"},{"error":false,"original":{"expectedTopic":"123456","expression":"123456","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"123456"},{"error":false,"original":{"expectedTopic":"ABCD","expression":"ABCD","name":"simple topic ,no {schema}"},"schema":"schema","table":"table","topic":"ABCD"},{"error":false,"original":{"expectedTopic":"persistent:public_test-table","expression":"persistent:public_test-table","name":"like a full topic ,no {schema}"},"schema":"schema","table":"table","topic":"persistent:public_test-table"},{"error":false,"original":{"expectedTopic":"schema","expression":"{schema}","name":"simple topic"},"schema":"schema","table":"table","topic":"schema"},{"error":false,"original":{"expectedTopic":"AZ_schema","expression":"AZ_{schema}","name":"simple topic"},"schema":"schema","table":"table","topic":"AZ_schema"},{"error":false,"original":{"expectedTopic":"table_schema","expression":"{table}_{schema}","name":"simple topic"},"schema":"schema","table":"table","topic":"table_schema"},{"error":false,"original":{"expectedTopic":"123_schema_non-persistenttest__table)","expression":"123_{schema}_non-persistenttest__{table})","name":"simple topic"},"schema":"schema","table":"table","topic":"123_schema_non-persistenttest__table)"},{"error":false,"original":{"expectedTopic":"persistent_public_test_schema_table","expression":"persistent_public_test_{schema}_{table}","name":"simple topic"},"schema":"schema","table":"table","topic":"persistent_public_test_schema_table"},{"error":false,"original":{"expectedTopic":"persistentschema_table","expression":"persistent{schema}_{table}","name":"simple topic"},"schema":"schema","table":"table","topic":"persistentschema_table"},{"error":false,"original":{"expectedTopic":"persistent://public/default/schema_table","expression":"persistent://public/default/{schema}_{table}","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://public/default/schema_table"},{"error":false,"original":{"expectedTopic":"persistent://public/default/2342-schema_abc234","expression":"persistent://public/default/2342-{schema}_abc234","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://public/default/2342-schema_abc234"},{"error":false,"original":{"expectedTopic":"persistent://schema/schema/2342-schema_abc234","expression":"persistent://{schema}/{schema}/2342-{schema}_abc234","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://schema/schema/2342-schema_abc234"},{"error":false,"original":{"expectedTopic":"persistent://schema/dev/2342-schema_abc234","expression":"persistent://{schema}/dev/2342-{schema}_abc234","name":"full topic"},"schema":"schema","table":"table","topic":"persistent://schema/dev/2342-schema_abc234"},{"error":false,"original":{"expectedTopic":"non-persistent://public/default/test_schema_table_back_up","expression":"non-persistent://public/default/test_{schema}_{table}_back_up","name":"full topic"},"schema":"schema","table":"table","topic":"non-persistent://public/default/test_schema_table_back_up"},{"error":false,"original":{"expectedTopic":"123_schema_non-persistenttest__table","expression":"123_{schema}_non-persistenttest__{table}","name":"full topic"},"schema":"schema","table":"table","topic":"123_schema_non-persistenttest__table"}]}"#).unwrap();
        let cases = fixture["original_pulsar_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 28);
        for case in cases {
            let expression = case["original"]["expression"].as_str().unwrap();
            let result = spec(expression).compile(true);
            if case["error"] == true {
                let error = result.err().unwrap();
                let typed = error.downcast_ref::<TopicExpressionError>().unwrap();
                assert_eq!(typed.code(), case["rfc_code"].as_str().unwrap(), "{case}");
                assert!(
                    error
                        .to_string()
                        .contains(case["original"]["wantErr"].as_str().unwrap()),
                    "{case}: {error}"
                );
            } else {
                let actual = result
                    .unwrap()
                    .topic(
                        case["schema"].as_str().unwrap(),
                        case["table"].as_str().unwrap(),
                        "events",
                    )
                    .unwrap();
                assert_eq!(actual, case["topic"], "{case}");
                assert_eq!(actual, case["original"]["expectedTopic"], "{case}");
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod pinned_original_router_tests {
    //! Pinned v8.5.8 original operations and assertions, observed without changing
    //! their TiCDC bodies. Decoded TestKit chunks are not represented as TiKV rows.
    use super::*;
    use serde_json::json;

    pub(crate) fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-router-selector-original-native.json"
        ))
        .unwrap()
    }

    pub(crate) fn items<'a>(record: &'a Value, field: &str) -> &'a [Value] {
        record["data"][field]["items"].as_array().unwrap()
    }

    fn plain(typed: &Value) -> Value {
        if let Some(items) = typed["items"].as_array() {
            Value::Array(items.iter().map(plain).collect())
        } else {
            typed["value"].clone()
        }
    }

    pub(crate) fn witness(record: &Value, phase: &str, actual: &Value) {
        eprintln!(
            "MQ_ORIGINAL_WITNESS {}",
            json!({"root":record["root"],"test":record["test"],
            "sequence":record["sequence"],"site":record["qualified_site"],
            "phase":phase,"actual":actual})
        );
    }

    pub(crate) fn check_assertion(record: &Value, actual: Value) {
        let arguments = items(record, "arguments");
        let helper = record["data"]["helper"].as_str().unwrap();
        match helper {
            "Equal" => assert_eq!(actual, plain(&arguments[0]), "{record}"),
            "IsType" => assert_eq!(actual, arguments[0]["go_type"], "{record}"),
            "NoError" => assert!(actual.is_null(), "{record}: {actual}"),
            "NotNil" => assert!(!actual.is_null(), "{record}"),
            "True" => assert_eq!(actual, true, "{record}"),
            "False" => assert_eq!(actual, false, "{record}"),
            "Len" => assert_eq!(actual, plain(&arguments[1]), "{record}"),
            _ => panic!("unhandled original assertion {helper}"),
        }
        witness(record, "assertion", &actual);
    }

    pub(crate) fn new_router(record: &Value) -> (Router, String) {
        let arguments = items(record, "arguments");
        let spec = Spec::from_replica(&json!({"sink":arguments[0]["value"]}))
            .unwrap()
            .unwrap();
        let router = spec
            .compile_for_codec(
                arguments[2]["value"].as_bool().unwrap(),
                arguments[3]["value"].as_bool().unwrap(),
            )
            .unwrap();
        (router, arguments[1]["value"].as_str().unwrap().into())
    }

    fn partition_type(kind: PartitionKind) -> &'static str {
        match kind {
            PartitionKind::Table => "*partition.TablePartitionGenerator",
            PartitionKind::Ts => "*partition.TsPartitionGenerator",
            PartitionKind::IndexValue => "*partition.IndexValuePartitionGenerator",
            PartitionKind::Columns => "*partition.ColumnsPartitionGenerator",
            PartitionKind::Key => "*partition.KeyPartitionGenerator",
        }
    }

    fn topic_type(kind: TopicKind) -> &'static str {
        match kind {
            TopicKind::Static => "*topic.StaticTopicGenerator",
            TopicKind::Dynamic => "*topic.DynamicTopicGenerator",
        }
    }

    pub(super) fn chunk_values(record: &Value) -> Vec<Value> {
        let arguments = items(record, "arguments");
        let row = &arguments[1]["value"]["row"];
        if row["empty"] == true {
            return Vec::new();
        }
        assert_eq!(row["schema_order_not_visible_column_order"], true);
        row["cells"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(index, cell)| {
                assert_eq!(cell["column_index"], index);
                if cell["is_null"] == true {
                    Value::Null
                } else {
                    // This original root has two TiDB INT columns. Chunk stores
                    // both as signed little-endian int64, unlike TiKV rowcodec.
                    assert_eq!(arguments[3]["value"]["columns"][index]["type"]["Tp"], 3);
                    let text = cell["raw_hex"].as_str().unwrap();
                    assert_eq!(text.len(), 16);
                    let raw: Vec<u8> = (0..text.len())
                        .step_by(2)
                        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
                        .collect();
                    json!(i64::from_le_bytes(raw.try_into().unwrap()))
                }
            })
            .collect()
    }

    fn replay(root: &str) {
        let fixture = fixture();
        let records: Vec<_> = fixture["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|record| record["root"] == root)
            .collect();
        assert!(!records.is_empty());
        let mut router = None;
        let mut default = String::new();
        let mut last = Value::Null;
        let mut partition_kind = None;
        let mut topic_kind = None;
        let mut assertions = 0;
        for record in &records {
            let kind = record["kind"].as_str().unwrap();
            if kind == "assertion" {
                let helper = record["data"]["helper"].as_str().unwrap();
                let actual = match helper {
                    "NoError" => Value::Null, // preceding fallible Rust operation unwrapped
                    "IsType" => {
                        let expected = items(record, "arguments")[0]["go_type"].as_str().unwrap();
                        if expected.starts_with("*partition.") {
                            json!(partition_type(partition_kind.unwrap()))
                        } else {
                            json!(topic_type(topic_kind.unwrap()))
                        }
                    }
                    "NotNil" => {
                        // Original TestKit scaffold: consume its actual successful
                        // DDL job schema through the Rust Table constructor.
                        let job = &items(record, "arguments")[0]["value"];
                        let table = Table::from_value(
                            &job["binlog"]["TableInfo"],
                            job["schema_name"].as_str().unwrap(),
                            job["table_name"].as_str().unwrap(),
                        )
                        .unwrap();
                        json!({"table_id":table.id,"columns":table.columns.len()})
                    }
                    "True" => {
                        let native = records
                            .iter()
                            .find(|record| {
                                record["kind"] == "operation_Generator.GeneratePartitionIndexAndKey"
                                    && items(record, "arguments")[3]["value"]
                                        ["column_schema_present"]
                                        == true
                            })
                            .unwrap();
                        let rows = vec![chunk_values(native)];
                        let mut rows = rows.into_iter();
                        let next = rows.next().filter(|row| !row.is_empty());
                        assert!(rows.next().is_none());
                        json!(next.is_some())
                    }
                    "Equal" => last.clone(),
                    _ => panic!("unhandled router assertion {helper}"),
                };
                check_assertion(record, actual);
                assertions += 1;
                continue;
            }
            let arguments = items(record, "arguments");
            if kind == "operation_NewEventRouter" {
                let (compiled, topic) = new_router(record);
                router = Some(compiled);
                default = topic;
                witness(record, kind, &json!({"default_topic":default}));
                continue;
            }
            let router = router.as_ref().unwrap();
            match kind {
                "operation_EventRouter.GetDefaultTopic" => {
                    // Rust owns the default topic in the real sink Spec.
                    last = json!(
                        crate::kafka::Spec::parse(
                            &format!("kafka://127.0.0.1:9092/{default}"),
                            Vec::new()
                        )
                        .unwrap()
                        .topic
                    );
                }
                "operation_EventRouter.GetPartitionGenerator" => {
                    let (_, kind) = router.partition_rule(
                        arguments[1]["value"].as_str().unwrap(),
                        arguments[2]["value"].as_str().unwrap(),
                    );
                    partition_kind = Some(kind);
                    last = json!(partition_type(kind));
                }
                "operation_EventRouter.matchTopicGenerator" => {
                    let kind = router
                        .rule(
                            arguments[1]["value"].as_str().unwrap(),
                            arguments[2]["value"].as_str().unwrap(),
                        )
                        .map_or(TopicKind::Static, Rule::topic_kind);
                    topic_kind = Some(kind);
                    last = json!(topic_type(kind));
                }
                "operation_Generator.Substitute" | "operation_EventRouter.GetTopicForRowChange" => {
                    last = json!(router
                        .topic(
                            arguments[1]["value"].as_str().unwrap(),
                            arguments[2]["value"].as_str().unwrap(),
                            &default
                        )
                        .unwrap());
                }
                "operation_EventRouter.GetActiveTopics" => {
                    let names = arguments[1]["items"].as_array().unwrap();
                    last = json!(router
                        .active_topics(
                            names.iter().map(|name| (
                                name["value"]["SchemaName"].as_str().unwrap(),
                                name["value"]["TableName"].as_str().unwrap(),
                            )),
                            &default
                        )
                        .unwrap());
                }
                "operation_Generator.GeneratePartitionIndexAndKey" => {
                    let info = &arguments[3]["value"];
                    let db = info["schema"].as_str().unwrap();
                    let name = info["table"].as_str().unwrap();
                    let table = if info["column_schema_present"] == true {
                        Table::from_value(&info["table_info"], db, name).unwrap()
                    } else {
                        assert!(info["table_info"].is_null());
                        Table::absent(db, name)
                    };
                    assert_eq!(Some(router.partition_rule(db, name).1), partition_kind);
                    let partition = router
                        .partition(
                            &table,
                            &chunk_values(record),
                            arguments[4]["value"].as_u64().unwrap(),
                        )
                        .unwrap();
                    assert_eq!(
                        partition.key,
                        items(record, "returns")[1]["value"].as_str().unwrap()
                    );
                    last =
                        json!(partition
                            .index(arguments[2]["value"].as_u64().unwrap() as usize, false));
                }
                "operation_EventRouter.GetTopicForDDL" => {
                    let event = &arguments[1]["value"]["event"];
                    let text = |name: &str| event[name].as_str().unwrap();
                    last = json!(router
                        .ddl_event_topic(
                            text("schema_name"),
                            text("table_name"),
                            Some((text("extra_schema_name"), text("extra_table_name"))),
                            &default
                        )
                        .unwrap());
                }
                _ => panic!("unhandled original operation {kind}"),
            }
            witness(record, kind, &last);
        }
        assert_eq!(
            assertions,
            records.iter().filter(|r| r["kind"] == "assertion").count()
        );
    }

    #[test]
    fn original_event_router() {
        replay("TestEventRouter");
    }
    #[test]
    fn original_get_active_topics() {
        replay("TestGetActiveTopics");
    }
    #[test]
    fn original_get_topic_for_row_change() {
        replay("TestGetTopicForRowChange");
    }
    #[test]
    fn original_get_partition_for_row_change() {
        replay("TestGetPartitionForRowChange");
    }
    #[test]
    fn original_get_topic_for_ddl() {
        replay("TestGetTopicForDDL");
    }
    #[test]
    fn original_table_routing_does_not_affect_ddl_topic_matching() {
        replay("TestTableRoutingDoesNotAffectDDLTopicMatching");
    }

    #[test]
    fn active_topics_keeps_first_occurrence_and_always_includes_default() {
        let router = Spec {
            case_sensitive: true,
            rules: vec![Rule {
                matcher: vec!["db.*".into()],
                topic: "{table}".into(),
                partition: "table".into(),
                index: String::new(),
                columns: Vec::new(),
            }],
        }
        .compile(false)
        .unwrap();
        assert_eq!(router.active_topics([], "default").unwrap(), ["default"]);
        assert_eq!(
            router
                .active_topics([("db", "z"), ("db", "a"), ("db", "z")], "default")
                .unwrap(),
            ["z", "a", "default"]
        );
        assert_eq!(
            router
                .active_topics(
                    [("db", "default"), ("db", "a"), ("db", "default")],
                    "default"
                )
                .unwrap(),
            ["default", "a"]
        );
    }
}

#[cfg(test)]
mod pinned_original_partition_tests {
    //! Replay the original partition tests using their actual decoded TestKit
    //! chunks. The fixture preserves source column order and original column case.
    use super::pinned_original_router_tests::{chunk_values, items};
    use super::*;
    use serde_json::json;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mq-partition-original-native.json"
        ))
        .unwrap()
    }

    fn witness(record: &Value, phase: &str, actual: &Value) {
        eprintln!(
            "MQ_PARTITION_ORIGINAL_WITNESS {}",
            json!({"root":record["root"],"test":record["test"],
            "sequence":record["sequence"],"site":record["qualified_site"],
            "phase":phase,"actual":actual})
        );
    }

    fn check_assertion(record: &Value, actual: Value) {
        let helper = record["data"]["helper"].as_str().unwrap();
        match helper {
            "Equal" => assert_eq!(actual, items(record, "arguments")[0]["value"], "{record}"),
            "NoError" => assert!(actual.is_null(), "{record}: {actual}"),
            "NotNil" => assert!(!actual.is_null(), "{record}"),
            "True" => assert_eq!(actual, true, "{record}"),
            _ => panic!("unhandled original partition assertion {helper}"),
        }
        witness(record, "assertion", &actual);
    }

    fn replay(root: &str) {
        let fixture = fixture();
        let records: Vec<_> = fixture["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["root"] == root)
            .collect();
        assert!(!records.is_empty());
        let generated: Vec<_> = records
            .iter()
            .copied()
            .filter(|r| r["kind"] == "operation_Generator.GeneratePartitionIndexAndKey")
            .collect();
        let mut row_index = 0;
        let mut router = None;
        let mut index = Value::Null;
        let mut failure: Option<anyhow::Error> = None;
        let mut assertions = 0;
        for record in &records {
            let kind = record["kind"].as_str().unwrap();
            if kind == "assertion" {
                let helper = record["data"]["helper"].as_str().unwrap();
                if helper == "ErrorIs" {
                    let error = failure
                        .as_ref()
                        .expect("original dispatcher error must be returned");
                    let matches = error.downcast_ref::<DispatchError>().is_some();
                    assert!(matches, "wrong Rust error class: {error:#}");
                    witness(
                        record,
                        "assertion",
                        &json!({"is_dispatcher_failed":matches,"error":error.to_string()}),
                    );
                } else {
                    let actual = match helper {
                        "NotNil" => {
                            // This assertion checks the original TestKit scaffold.
                            // Rust consumes the real completed DDL job's schema.
                            let job = &items(record, "arguments")[0]["value"];
                            let table = Table::from_metadata(
                                &job["binlog"]["TableInfo"],
                                job["schema_name"].as_str().unwrap(),
                                job["table_name"].as_str().unwrap(),
                            )
                            .unwrap();
                            json!({"table_id":table.id,"columns":table.columns.len()})
                        }
                        "True" => {
                            let rows = vec![chunk_values(generated[row_index])];
                            row_index += 1;
                            let mut rows = rows.into_iter();
                            let first = rows.next().filter(|row| !row.is_empty());
                            assert!(rows.next().is_none());
                            json!(first.is_some())
                        }
                        "NoError" => failure
                            .as_ref()
                            .map(|error| json!(error.to_string()))
                            .unwrap_or(Value::Null),
                        "Equal" => index.clone(),
                        _ => panic!("unhandled original partition assertion {helper}"),
                    };
                    check_assertion(record, actual);
                }
                assertions += 1;
                continue;
            }
            let arguments = items(record, "arguments");
            match kind {
                "operation_newIndexValuePartitionGenerator"
                | "operation_newColumnsPartitionGenerator" => {
                    let is_index = kind == "operation_newIndexValuePartitionGenerator";
                    let index_name = if is_index {
                        arguments[0]["value"].as_str().unwrap().into()
                    } else {
                        String::new()
                    };
                    let columns = if is_index {
                        Vec::new()
                    } else {
                        arguments[0]["items"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|v| v["value"].as_str().unwrap().to_owned())
                            .collect()
                    };
                    let compiled = Spec {
                        case_sensitive: true,
                        rules: vec![Rule {
                            matcher: vec!["*.*".into()],
                            topic: String::new(),
                            partition: if is_index { "index-value" } else { "columns" }.into(),
                            index: index_name,
                            columns,
                        }],
                    }
                    .compile(false)
                    .unwrap();
                    let expected = if is_index {
                        PartitionKind::IndexValue
                    } else {
                        PartitionKind::Columns
                    };
                    assert_eq!(compiled.partition_rule("test", "t1").1, expected);
                    let rule = compiled.rule("test", "t1").unwrap();
                    witness(
                        record,
                        kind,
                        &json!({"partition":rule.partition,"index":rule.index,"columns":rule.columns}),
                    );
                    router = Some(compiled);
                }
                "operation_Generator.GeneratePartitionIndexAndKey" => {
                    let info = &arguments[3]["value"];
                    assert_eq!(info["column_schema_present"], true);
                    let table = Table::from_metadata(
                        &info["table_info"],
                        info["schema"].as_str().unwrap(),
                        info["table"].as_str().unwrap(),
                    )
                    .unwrap();
                    let result = router.as_ref().unwrap().partition(
                        &table,
                        &chunk_values(record),
                        arguments[4]["value"].as_u64().unwrap(),
                    );
                    let native = items(record, "returns");
                    match result {
                        Ok(partition) => {
                            assert!(
                                native[2]["value"].is_null(),
                                "original returned an error: {record}"
                            );
                            index = json!(partition
                                .index(arguments[2]["value"].as_u64().unwrap() as usize, false));
                            assert_eq!(index, native[0]["value"]);
                            assert_eq!(partition.key, native[1]["value"].as_str().unwrap());
                            witness(
                                record,
                                kind,
                                &json!({"index":index,"key":partition.key,"error":null,"hash":partition.hash}),
                            );
                            failure = None;
                        }
                        Err(error) => {
                            assert!(
                                !native[2]["value"].is_null(),
                                "original returned success: {record}"
                            );
                            let matches = error.downcast_ref::<DispatchError>().is_some();
                            assert!(matches, "unexpected Rust dispatcher failure: {error:#}");
                            // TiCDC's discarded zero index/key have no equivalent in
                            // Result::Err; preserve the actual Rust error instead.
                            witness(
                                record,
                                kind,
                                &json!({"index":null,"key":null,"is_dispatcher_failed":matches,"error":error.to_string()}),
                            );
                            failure = Some(error);
                            index = Value::Null;
                        }
                    }
                }
                _ => panic!("unhandled original partition operation {kind}"),
            }
        }
        assert_eq!(
            row_index,
            if root == "TestIndexValueDispatcher" {
                7
            } else {
                1
            }
        );
        assert_eq!(
            assertions,
            match root {
                "TestColumnsDispatcher" => 7,
                "TestIndexValueDispatcher" => 23,
                "TestIndexValueDispatcherWithIndexName" => 9,
                _ => unreachable!(),
            }
        );
    }

    #[test]
    fn original_index_value_dispatcher() {
        replay("TestIndexValueDispatcher");
    }
    #[test]
    fn original_index_value_dispatcher_with_index_name() {
        replay("TestIndexValueDispatcherWithIndexName");
    }
    #[test]
    fn original_columns_dispatcher() {
        replay("TestColumnsDispatcher");
    }
}
