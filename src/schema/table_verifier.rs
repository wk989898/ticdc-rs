//! Table-dependent v8.5.8 preflight checks. The caller must first validate and
//! adjust ReplicaConfig, select non-sequence tables at one TSO, and classify
//! eligibility. This module does not validate the entire request or probe sinks.
use crate::filter::{simple_lowercase, ColumnFilter, Filter, Spec};
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::HashSet, fmt};

#[derive(Default, Deserialize)]
#[serde(default)]
pub(crate) struct Config {
    case_sensitive: bool,
    force_replicate: bool,
    sink: Sink,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Mysql {
    txn_order_tables: Option<Vec<String>>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Sink {
    mysql_config: Option<Mysql>,
    dispatchers: Vec<Dispatch>,
    column_selectors: Vec<Selector>,
    // API v2 ToInternalReplicaConfig leaves this internal sink field unset,
    // independently of ReplicaConfig.CaseSensitive. Internal callers can set it.
    case_sensitive: bool,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Dispatch {
    matcher: Vec<String>,
    partition: String,
    index: String,
    columns: Vec<String>,
    topic: String,
    #[serde(rename = "target-schema")]
    target_schema: String,
    #[serde(rename = "target-table")]
    target_table: String,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct Selector {
    matcher: Vec<String>,
    columns: Vec<String>,
}

pub(crate) struct Table<'a> {
    pub schema: &'a str,
    pub info: &'a Value,
    pub eligible: bool,
}
impl Table<'_> {
    fn name(&self) -> &str {
        self.info["name"]["O"]
            .as_str()
            .or_else(|| self.info["table_name"].as_str())
            .unwrap_or_default()
    }
    fn columns(&self) -> &[Value] {
        array(&self.info["cols"])
    }
    fn indices(&self) -> &[Value] {
        array(&self.info["index_info"])
    }
    fn label(&self) -> String {
        format!("{}.{}", self.schema, self.name())
    }
}

#[derive(Debug)]
pub(crate) struct Error {
    pub stage: &'static str,
    pub code: &'static str,
    message: String,
}
impl Error {
    fn new(stage: &'static str, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            stage,
            code,
            message: message.into(),
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[CDC:{}]{}", self.code, self.message)
    }
}
impl std::error::Error for Error {}
type Result<T> = std::result::Result<T, Error>;

fn array(value: &Value) -> &[Value] {
    value.as_array().map(Vec::as_slice).unwrap_or_default()
}
fn original(value: &Value) -> &str {
    value["O"].as_str().unwrap_or_default()
}
fn lowercase_name(value: &Value) -> std::borrow::Cow<'_, str> {
    match value["L"].as_str() {
        Some(name) => std::borrow::Cow::Borrowed(name),
        None => simple_lowercase(original(value)),
    }
}
fn flags(column: &Value) -> u64 {
    column["type"]["Flag"].as_u64().unwrap_or_default()
}
fn visible(column: &Value) -> bool {
    column["generated_expr_string"]
        .as_str()
        .unwrap_or_default()
        .is_empty()
        || column["generated_stored"] == true
}
fn table_filter(
    patterns: &[String],
    sensitive: bool,
    stage: &'static str,
    code: &'static str,
) -> Result<Filter> {
    Spec {
        rules: patterns.to_vec(),
        case_sensitive: sensitive,
    }
    .compile_catalog()
    .map_err(|e| Error::new(stage, code, e.to_string()))
}

struct Rule<'a> {
    matcher: Filter,
    dispatch: Option<&'a Dispatch>,
}
fn selected_dispatch<'a>(rules: &'a [Rule<'a>], table: &Table<'_>) -> Option<&'a Dispatch> {
    rules
        .iter()
        .find(|r| r.matcher.matches_rule(table.schema, table.name()))
        .and_then(|r| r.dispatch)
}

fn topic_expression(rule: &str, pulsar: bool, avro: bool) -> Result<()> {
    // Static ASCII topic names bypass dynamic expression restrictions, even for Avro.
    if rule.is_empty()
        || rule
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
    {
        return Ok(());
    }
    if pulsar {
        let full = Regex::new("(?:persistent|non-persistent)://.*")
            .unwrap()
            .is_match(rule);
        let valid_full = Regex::new(concat!(
            "(^((persistent|non-persistent)://)[A-Za-z0-9{}._\\-]*/[A-Za-z0-9{}._\\-]*/[A-Za-z0-9{}._\\-]*$)|",
            "(^[A-Za-z0-9._-]*\\{schema}[A-Za-z0-9._-]*\\{table}[A-Za-z0-9._-]*)$"
        )).unwrap().is_match(rule);
        if (!full && rule.contains('/')) || (full && !valid_full) {
            return Err(Error::new(
                "router",
                "ErrPulsarTopicExprInvalid",
                "invalid Pulsar topic expression",
            ));
        }
    } else {
        let pattern = if avro {
            "^[A-Za-z0-9._\\-]*\\{schema\\}[A-Za-z0-9._\\-]*\\{table\\}[A-Za-z0-9._\\-]*$"
        } else {
            "^[A-Za-z0-9._\\-]*(\\{schema\\})?([A-Za-z0-9._\\-]*\\{table\\})?[A-Za-z0-9._\\-]*$"
        };
        if !Regex::new(pattern).unwrap().is_match(rule) {
            return Err(Error::new(
                "router",
                "ErrKafkaInvalidConfig",
                if avro {
                    format!(
                        "invalid topic expression {rule}: topic rule for Avro must contain {{schema}} and {{table}}"
                    )
                } else {
                    format!("invalid topic expression: {rule}")
                },
            ));
        }
    }
    Ok(())
}

fn verify_partition(table: &Table<'_>, dispatch: Option<&Dispatch>) -> Result<()> {
    let Some(dispatch) = dispatch else {
        return Ok(());
    };
    let invalid = |message| Error::new("partition", "ErrDispatcherFailed", message);
    match dispatch.partition.to_ascii_lowercase().as_str() {
        "index-value" | "rowid" if !dispatch.index.is_empty() => {
            let name = simple_lowercase(&dispatch.index);
            let index = table
                .indices()
                .iter()
                .find(|i| lowercase_name(&i["idx_name"]) == name)
                .ok_or_else(|| {
                    invalid(format!(
                        "index not found when verify the table, table: {}, index: {}",
                        table.label(),
                        dispatch.index
                    ))
                })?;
            if index["is_unique"] != true {
                return Err(invalid(format!(
                    "index is not unique when verify the table, table: {}, index: {}",
                    table.label(),
                    dispatch.index
                )));
            }
        }
        "columns" => {
            for column in &dispatch.columns {
                let name = simple_lowercase(column);
                let found = table
                    .columns()
                    .iter()
                    .find(|c| lowercase_name(&c["name"]) == name);
                match found {
                    Some(col) if visible(col) => {},
                    Some(_) => return Err(invalid(format!("found virtual generated columns when dispatch event, table: {}, column: {}", table.name(), column))),
                    None => return Err(invalid(format!("columns not found when dispatch event, table: {}, column: {}", table.name(), column))),
                }
            }
        }
        _ => {} // Unknown Kafka rules fall back to table; Pulsar uses them as literal keys.
    }
    Ok(())
}

fn primary_columns<'a>(table: &'a Table<'_>) -> Vec<&'a str> {
    if table.info["pk_is_handle"] == true {
        return table
            .columns()
            .iter()
            .find(|c| flags(c) & 2 != 0)
            .map(|c| vec![original(&c["name"])])
            .unwrap_or_default();
    }
    // common.columnSchema.GetPrimaryKey prefers the explicit PK, then the
    // first UNIQUE whose public, non-hidden columns all carry NOT NULL.
    let index = table
        .indices()
        .iter()
        .find(|i| i["is_primary"] == true)
        .or_else(|| {
            table.indices().iter().find(|i| {
                let keys = array(&i["idx_cols"]);
                i["is_unique"] == true
                    && !keys.is_empty()
                    && keys.iter().all(|key| {
                        table
                            .columns()
                            .iter()
                            .find(|c| {
                                c["state"] == 5
                                    && lowercase_name(&c["name"]) == lowercase_name(&key["name"])
                            })
                            .is_some_and(|c| c["hidden"] != true && flags(c) & 1 != 0)
                    })
            })
        });
    index
        .map(|i| {
            array(&i["idx_cols"])
                .iter()
                .map(|c| original(&c["name"]))
                .collect()
        })
        .unwrap_or_default()
}

fn retained_index(table: &Table<'_>, retained: &HashSet<&str>) -> bool {
    // Native verifyIndices deliberately accepts an empty primary-key list.
    if primary_columns(table)
        .iter()
        .all(|name| retained.contains(name))
    {
        return true;
    }
    table.indices().iter().any(|index| {
        index["is_unique"] == true
            && array(&index["idx_cols"])
                .iter()
                .all(|c| retained.contains(original(&c["name"])))
    })
}

fn verify_selectors(tables: &[Table<'_>], rules: &[Rule<'_>], sink: &Sink) -> Result<()> {
    let selectors = sink
        .column_selectors
        .iter()
        .map(|s| {
            let matcher = table_filter(
                &s.matcher,
                sink.case_sensitive,
                "selectors",
                "ErrFilterRuleInvalid",
            )?;
            let columns = ColumnFilter::compile(&s.columns)
                .map_err(|e| Error::new("selectors", "ErrFilterRuleInvalid", e.to_string()))?;
            Ok((matcher, columns))
        })
        .collect::<Result<Vec<_>>>()?;
    for table in tables {
        for (matcher, columns) in &selectors {
            if !matcher.matches_rule(table.schema, table.name()) {
                continue;
            }
            let mut retained = HashSet::new();
            for column in table.columns() {
                let name = original(&column["name"]);
                if columns.matches(name) {
                    retained.insert(name);
                } else if selected_dispatch(rules, table).is_some_and(|d| {
                    d.partition.eq_ignore_ascii_case("columns")
                        && d.columns.iter().any(|c| c == name)
                }) {
                    return Err(Error::new("selected_columns", "ErrColumnSelectorFailed", format!("the filtered out column is used in the column dispatcher, table: {}, column: {}", table.label(), name)));
                }
            }
            if !retained_index(table, &retained) {
                return Err(Error::new("selected_columns", "ErrColumnSelectorFailed", format!("no primary key columns or unique key columns obtained after filter out, table: {}", table.label())));
            }
        }
    }
    Ok(())
}

fn verify_routes(config: &Config, tables: &[Table<'_>]) -> Result<()> {
    if tables.is_empty() {
        return Ok(());
    }
    let rules = config
        .sink
        .dispatchers
        .iter()
        .map(|d| crate::table_route::RuleSpec {
            matcher: d.matcher.clone(),
            target_schema: d.target_schema.clone(),
            target_table: d.target_table.clone(),
        })
        .collect::<Vec<_>>();
    let convert = |e: crate::table_route::Error| Error::new("target_route", e.code, e.message);
    let router =
        crate::table_route::Router::compile(&rules, config.case_sensitive).map_err(convert)?;
    let mut registry = crate::table_route::Registry::default();
    // Native group order is eligible tables, then force-enabled ineligible tables.
    for eligible in [true, false] {
        if !eligible && !config.force_replicate {
            continue;
        }
        for table in tables.iter().filter(|t| t.eligible == eligible) {
            let source = crate::table_route::Name::new(table.schema, table.name());
            let target = router.route(table.schema, table.name()).map_err(convert)?;
            registry
                .transition(&[], &[(source, target)], true)
                .map_err(convert)?;
        }
    }
    Ok(())
}

pub(crate) fn verify(
    config: &Config,
    scheme: &str,
    topic: &str,
    protocol: &str,
    tables: &[Table<'_>],
) -> Result<()> {
    if let Some(patterns) = config
        .sink
        .mysql_config
        .as_ref()
        .and_then(|c| c.txn_order_tables.as_deref())
        .filter(|r| !r.is_empty())
    {
        let matcher = table_filter(
            patterns,
            config.case_sensitive,
            "txn-order-tables",
            "ErrFilterRuleInvalid",
        )?;
        for table in tables {
            if table.info["partition"]["enable"] == true
                && matcher.matches(table.schema, table.name())
            {
                return Err(Error::new(
                    "txn-order-tables",
                    "ErrInvalidReplicaConfig",
                    format!(
                        "txn-order-tables does not support partitioned table {}",
                        table.label()
                    ),
                ));
            }
        }
    }
    let pulsar = matches!(
        scheme,
        "pulsar" | "pulsar+ssl" | "pulsar+http" | "pulsar+https"
    );
    if pulsar || matches!(scheme, "kafka" | "kafka+ssl") {
        if topic.is_empty() {
            return Err(Error::new(
                "topic",
                "ErrKafkaInvalidConfig",
                "no topic is specified in sink-uri",
            ));
        }
        let mut rules = Vec::with_capacity(config.sink.dispatchers.len() + 1);
        for dispatch in &config.sink.dispatchers {
            let matcher = table_filter(
                &dispatch.matcher,
                config.sink.case_sensitive,
                "router",
                "ErrFilterRuleInvalid",
            )?;
            topic_expression(&dispatch.topic, pulsar, protocol == "avro")?;
            rules.push(Rule {
                matcher,
                dispatch: Some(dispatch),
            });
        }
        rules.push(Rule {
            matcher: table_filter(
                &["*.*".into()],
                config.sink.case_sensitive,
                "router",
                "ErrFilterRuleInvalid",
            )?,
            dispatch: None,
        });
        for table in tables {
            verify_partition(table, selected_dispatch(&rules, table))?;
        }
        verify_selectors(tables, &rules, &config.sink)?;
    }
    verify_routes(config, tables)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_v858_table_validation_outcomes() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/preflight-catalog.json"))
                .unwrap();
        let native: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/verify-table-native.json"
        ))
        .unwrap();
        let schema = fixture["schema"].as_str().unwrap();
        let mut checked = 0;
        for case in native.as_array().unwrap() {
            let request = &case["request"];
            let config: Config = serde_json::from_value(request["replica_config"].clone()).unwrap();
            let catalog: crate::preflight::Request =
                serde_json::from_value(request.clone()).unwrap();
            let filter = catalog.filter().unwrap();
            let tables: Vec<_> = array(&fixture["tables"])
                .iter()
                .filter(|t| {
                    filter.matches_schema(schema)
                        && filter.matches_rule(schema, original(&t["name"]))
                        && t["sequence"].is_null()
                })
                .map(|info| Table {
                    schema,
                    info,
                    eligible: crate::preflight::eligible(info),
                })
                .collect();
            let uri = reqwest::Url::parse(request["sink_uri"].as_str().unwrap()).unwrap();
            let protocol = uri
                .query_pairs()
                .find(|(key, _)| key == "protocol")
                .map(|(_, value)| value.into_owned())
                .unwrap_or_else(|| {
                    request["replica_config"]["sink"]["protocol"]
                        .as_str()
                        .unwrap_or_default()
                        .into()
                });
            let result = verify(
                &config,
                uri.scheme(),
                uri.path().trim_matches('/'),
                &protocol,
                &tables,
            );
            let stage = result.as_ref().map(|_| "valid").unwrap_or_else(|e| e.stage);
            assert_eq!(
                stage,
                case["stage"].as_str().unwrap(),
                "{}: {:?}",
                case["name"],
                result
            );
            if let Err(error) = result {
                assert!(
                    case["error"]
                        .as_str()
                        .unwrap()
                        .contains(&format!("[CDC:{}]", error.code)),
                    "{}: {}",
                    case["name"],
                    error
                );
            }
            checked += 1;
        }
        assert_eq!(checked, 266);
        println!("matched {checked} independently generated native table outcomes");
    }
}

#[cfg(test)]
mod pinned_topic_preflight_tests {
    use super::*;

    #[test]
    fn topic_codec_table_preflight() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/pinned-topic-dispatch.json"
        ))
        .unwrap();
        let cases = fixture["codec_cases"].as_array().unwrap();
        assert_eq!(cases.len(), 26);
        for case in cases {
            let expression = case["expression"].as_str().unwrap();
            let avro = case["avro"].as_bool().unwrap();
            let config: Config = serde_json::from_value(serde_json::json!({
                "sink": {"dispatchers": [{"matcher": ["unselected.*"], "topic": expression}]}
            }))
            .unwrap();
            for scheme in ["kafka", "kafka+ssl"] {
                let result = verify(
                    &config,
                    scheme,
                    "events",
                    if avro { "avro" } else { "open-protocol" },
                    &[],
                );
                if case["error"] == true {
                    let error = result.unwrap_err();
                    assert_eq!(error.stage, "router", "{case}");
                    assert_eq!(error.code, "ErrKafkaInvalidConfig", "{case}");
                    let expected = case["message"].as_str().unwrap();
                    assert_eq!(error.to_string(), expected, "{scheme}: {case}");
                } else {
                    result.unwrap();
                }
            }
        }
    }
}
