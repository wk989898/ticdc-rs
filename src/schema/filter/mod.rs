//! TiDB table-filter patterns: the last matching rule wins.
use anyhow::{bail, ensure, Context, Result};
use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub rules: Vec<String>,
    #[serde(default = "yes")]
    pub case_sensitive: bool,
}
fn yes() -> bool {
    true
}
struct Matcher {
    regex: Regex,
    lowercase: bool,
}
impl Matcher {
    fn matches(&self, name: &str) -> bool {
        if self.lowercase {
            self.regex.is_match(&simple_lowercase(name))
        } else {
            self.regex.is_match(name)
        }
    }
}
// Match identifiers one character at a time. Rust str::to_lowercase
// applies final-sigma context and expands U+0130, changing literal-name matches.
pub(crate) fn simple_lowercase(text: &str) -> Cow<'_, str> {
    if text.is_ascii() && !text.bytes().any(|c| c.is_ascii_uppercase()) {
        return Cow::Borrowed(text);
    }
    Cow::Owned(
        text.chars()
            .flat_map(|c| {
                if c == '\u{0130}' {
                    'i'.to_lowercase()
                } else {
                    c.to_lowercase()
                }
            })
            .collect(),
    )
}
pub struct Filter(Vec<(bool, Matcher, Matcher, bool)>);

/// TiCDC DDL allowlist, before table and eligibility filtering.
/// An allowed type may still need a runtime implementation in ddl.rs.
pub(crate) fn ddl_allowed(kind: u64) -> bool {
    matches!(kind, 1..=15 | 17..=26 | 32 | 33 | 37 | 38 | 41 | 42 | 47 | 60 | 61 | 63..=65 | 67 | 71 | 72 | 230 | 231)
}

/// TiDB column filters always ignore case, independently of table filters.
pub(crate) struct ColumnFilter(Vec<(bool, Matcher)>);
impl ColumnFilter {
    pub(crate) fn compile(patterns: &[String]) -> Result<Self> {
        let mut rules = Vec::with_capacity(patterns.len());
        for pattern in patterns {
            let mut text = pattern.trim_matches([' ', '\t']);
            if text.is_empty() || text.starts_with('#') {
                continue;
            }
            let positive = !text.starts_with('!');
            if !positive {
                text = &text[1..];
            }
            ensure!(
                !text.starts_with('@'),
                "filter file imports must be expanded by the client"
            );
            let (regex, literal, rest) = component(text)?;
            ensure!(rest.is_empty(), "trailing column filter tokens");
            let regex = match literal.as_ref() {
                Some(name) => {
                    Regex::new(&format!("\\A{}\\z", regex::escape(&simple_lowercase(name))))?
                }
                None => RegexBuilder::new(&regex).case_insensitive(true).build()?,
            };
            rules.push((
                positive,
                Matcher {
                    regex,
                    lowercase: true,
                },
            ));
        }
        Ok(Self(rules))
    }

    pub(crate) fn matches(&self, name: &str) -> bool {
        self.0
            .iter()
            .rev()
            .find(|(_, m)| m.matches(name))
            .is_some_and(|(yes, _)| *yes)
    }
}
impl Spec {
    pub fn compile(&self) -> Result<Filter> {
        self.compile_inner(false)
    }

    /// A conservative schema scope for sinks shared by independent feeds.
    /// Exclusions can narrow a schema but can never introduce a new one.
    pub(crate) fn literal_schemas(&self) -> Option<std::collections::BTreeSet<String>> {
        let mut schemas = std::collections::BTreeSet::new();
        for rule in &self.rules {
            let text = rule.trim_matches([' ', '\t']);
            if text.is_empty() || text.starts_with(['#', '!']) {
                continue;
            }
            let (_, literal, rest) = component(text).ok()?;
            rest.strip_prefix('.')?;
            schemas.insert(simple_lowercase(&literal?).into_owned());
        }
        (!schemas.is_empty()).then_some(schemas)
    }

    pub(crate) fn compile_catalog(&self) -> Result<Filter> {
        self.compile_inner(true)
    }
    fn compile_inner(&self, allow_empty: bool) -> Result<Filter> {
        ensure!(
            allow_empty || !self.rules.is_empty(),
            "filter.rules cannot be empty"
        );
        let mut rules = Vec::new();
        for rule in &self.rules {
            let mut text = rule.trim_matches([' ', '\t']);
            if text.is_empty() || text.starts_with('#') {
                continue;
            }
            let positive = !text.starts_with('!');
            if !positive {
                text = &text[1..];
            }
            ensure!(
                !text.starts_with('@'),
                "filter file imports must be expanded by the client"
            );
            let (db, db_literal, rest) = component(text)?;
            let rest = rest
                .strip_prefix('.')
                .context("filter rule requires schema.table")?;
            let all_tables = matches!(rest, "*" | "/(?s)^.*$/");
            let (table, table_literal, rest) = component(rest)?;
            ensure!(rest.is_empty(), "trailing filter rule tokens");
            let compile = |s: &str, literal: Option<String>| -> Result<Matcher> {
                let lowercase = !self.case_sensitive;
                let pattern = if lowercase {
                    literal
                        .as_ref()
                        .map(|s| format!("\\A{}\\z", regex::escape(&simple_lowercase(s))))
                } else {
                    None
                };
                Ok(Matcher {
                    regex: RegexBuilder::new(pattern.as_deref().unwrap_or(s))
                        .case_insensitive(lowercase && literal.is_none())
                        .build()?,
                    lowercase,
                })
            };
            rules.push((
                positive,
                compile(&db, db_literal)?,
                compile(&table, table_literal)?,
                all_tables,
            ));
        }
        ensure!(
            allow_empty || !rules.is_empty(),
            "filter has no table rules"
        );
        Ok(Filter(rules))
    }
}
impl Filter {
    pub fn matches(&self, db: &str, table: &str) -> bool {
        if system_schema(db) {
            return false;
        }
        self.matches_rule(db, table)
    }
    pub(crate) fn matches_rule(&self, db: &str, table: &str) -> bool {
        self.0
            .iter()
            .rev()
            .find(|(_, d, t, _)| d.matches(db) && t.matches(table))
            .is_some_and(|(positive, _, _, _)| *positive)
    }
    pub(crate) fn matches_schema(&self, db: &str) -> bool {
        !system_schema(db) && self.matches_schema_rule(db)
    }
    pub(crate) fn matches_schema_rule(&self, db: &str) -> bool {
        self.0
            .iter()
            .rev()
            .find(|(positive, schema, _, all)| schema.matches(db) && (*positive || *all))
            .is_some_and(|(positive, _, _, _)| *positive)
    }
}
fn system_schema(db: &str) -> bool {
    matches!(
        simple_lowercase(db).as_ref(),
        "mysql"
            | "information_schema"
            | "performance_schema"
            | "sys"
            | "metrics_schema"
            | "inspection_schema"
            | "dm_heartbeat"
            | "tidb_cdc"
            | "lightning_task_info"
            | "workload_schema"
    )
}
pub(crate) fn component(text: &str) -> Result<(String, Option<String>, &str)> {
    let first = text.chars().next().context("empty filter pattern")?;
    if matches!(first, '`' | '"' | '/') {
        let mut value = String::new();
        let mut offset = first.len_utf8();
        while offset < text.len() {
            let c = text[offset..].chars().next().unwrap();
            offset += c.len_utf8();
            if c == first {
                if first != '/' && text[offset..].starts_with(first) {
                    value.push(first);
                    offset += first.len_utf8();
                    continue;
                }
                ensure!(!value.is_empty(), "empty filter component");
                let (pattern, literal) = if first == '/' {
                    (value, None)
                } else {
                    (format!("\\A{}\\z", regex::escape(&value)), Some(value))
                };
                return Ok((pattern, literal, &text[offset..]));
            }
            if first == '/' && c == '\\' {
                let next = text[offset..]
                    .chars()
                    .next()
                    .context("unterminated filter escape")?;
                offset += next.len_utf8();
                if next != '/' {
                    value.push('\\');
                }
                value.push(next);
            } else {
                value.push(c);
            }
        }
        bail!("unterminated quoted/regexp filter component")
    }
    let mut pattern = String::from("(?s)\\A");
    let mut literal = Some(String::new());
    let mut offset = 0;
    while offset < text.len() {
        let c = text[offset..].chars().next().unwrap();
        if c == '.' {
            break;
        }
        offset += c.len_utf8();
        match c {
            '*' => {
                pattern.push_str(".*");
                literal = None;
            }
            '?' => {
                pattern.push('.');
                literal = None;
            }
            '\\' => {
                let next = text[offset..]
                    .chars()
                    .next()
                    .context("unterminated filter escape")?;
                ensure!(
                    !next.is_ascii_alphanumeric(),
                    "cannot escape a letter or number in a filter wildcard"
                );
                offset += next.len_utf8();
                pattern.push_str(&regex::escape(&next.to_string()));
                if let Some(literal) = &mut literal {
                    literal.push(next);
                }
            }
            '[' => {
                literal = None;
                let mut range = Vec::new();
                let mut closed = false;
                while offset < text.len() {
                    let next = text[offset..].chars().next().unwrap();
                    offset += next.len_utf8();
                    if next == ']' {
                        closed = true;
                        break;
                    }
                    if next == '\\' {
                        let escaped = text[offset..]
                            .chars()
                            .next()
                            .context("unterminated filter character class escape")?;
                        ensure!(
                            !escaped.is_ascii_alphanumeric(),
                            "cannot escape a letter or number in a filter character class"
                        );
                        offset += escaped.len_utf8();
                        range.push((escaped, true));
                    } else {
                        range.push((next, false));
                    }
                }
                ensure!(
                    closed && !range.is_empty(),
                    "invalid wildcard character range"
                );
                pattern.push('[');
                let start = if range[0] == ('!', false) {
                    pattern.push('^');
                    1
                } else {
                    0
                };
                for (value, escaped) in &range[start..] {
                    if *value == '-' && !*escaped {
                        pattern.push('-');
                    } else {
                        pattern.push_str(&regex::escape(&value.to_string()));
                    }
                }
                pattern.push(']');
            }
            '`' | '"' | '/' => bail!("quotes and regex delimiters must start a filter component"),
            _ => {
                ensure!(
                    !c.is_ascii() || c.is_ascii_alphanumeric() || c == '_' || c == '$',
                    "unexpected unescaped filter wildcard character {c}"
                );
                pattern.push_str(&regex::escape(&c.to_string()));
                if let Some(literal) = &mut literal {
                    literal.push(c);
                }
            }
        }
    }
    ensure!(offset > 0, "empty filter component");
    pattern.push_str("\\z");
    Ok((pattern, literal, &text[offset..]))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_ddl_allowlist_adds_recover_schema_to_the_pinned_actions() {
        let native: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/ddl-attributes-native.json"
        ))
        .unwrap();
        let actions = native["actions"].as_array().unwrap();
        assert_eq!(actions.len(), 256);
        for (i, action) in actions.iter().enumerate() {
            assert_eq!(action["kind"].as_u64().unwrap(), i as u64);
            // TiCDC e1f7e819 registers ActionRecoverSchema after the pinned fixture.
            let allowed = action["allowed"].as_bool().unwrap() || i == 63;
            assert_eq!(ddl_allowed(i as u64), allowed, "{action}");
        }
    }
    #[test]
    fn wildcard_classes_and_regex_flags_follow_tidb_semantics() {
        let make = |rule: &str| {
            Spec {
                rules: vec![rule.into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap()
        };
        let classes = make("db.[a&&b]");
        for table in ["a", "&", "b"] {
            assert!(classes.matches("db", table));
        }
        assert!(make(r"db.[\]]").matches("db", "]"));
        assert!(!make("db./a.b/").matches("db", "a\nb"));
        assert!(make("db.a?b").matches("db", "a\nb"));
        assert!(make("db./(?s)a.b/").matches("db", "a\nb"));
        for rule in [r"db.\n", "db.a-b", "db.a#comment", "db.a b", "! db.t"] {
            assert!(
                Spec {
                    rules: vec![rule.into()],
                    case_sensitive: true
                }
                .compile()
                .is_err(),
                "{rule}"
            );
        }
    }
    #[test]
    fn ordered_rules_quoted_names_regex_unicode_and_case() {
        let filter = Spec {
            rules: vec![
                "*.*".into(),
                "!test.tmp*".into(),
                "test.tmp_keep".into(),
                "!other.[!0-9]*".into(),
                "`a.b`.\"c*d\"".into(),
                "/^数据库$/.表?".into(),
            ],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        for (db, t, expected) in [
            ("test", "tmp", false),
            ("test", "tmp_keep", true),
            ("TEST", "tmp", true),
            ("other", "abc", false),
            ("other", "1abc", true),
            ("a.b", "c*d", true),
            ("数据库", "表一", true),
            ("mysql", "user", false),
        ] {
            assert_eq!(filter.matches(db, t), expected, "{db}.{t}");
        }
        let f = Spec {
            rules: vec!["`Ä`./^Foo$/".into()],
            case_sensitive: false,
        }
        .compile()
        .unwrap();
        assert!(f.matches("ä", "foo"));
        for rule in [
            "test",
            "test.",
            "a./[bad/",
            "a.[",
            "@file",
            "a.b garbage",
            "a.``",
        ] {
            assert!(
                Spec {
                    rules: vec![rule.into()],
                    case_sensitive: true
                }
                .compile()
                .is_err(),
                "{rule}"
            );
        }
    }
}

#[cfg(test)]
mod pinned_scope_tests {
    //! Original filter calls and an independent system-schema decision matrix.
    use super::*;
    use serde_json::Value;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-filter-scope-cases.json"
        ))
        .unwrap()
    }

    fn original_spec(row: &Value) -> Spec {
        Spec {
            rules: serde_json::from_value(row["config"]["rules"].clone()).unwrap(),
            case_sensitive: row["config"]["case_sensitive"].as_bool().unwrap(),
        }
    }

    #[test]
    fn default_custom_and_table_filters_preserve_original_calls() {
        let data = fixture();
        assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
        let mut roots = std::collections::BTreeSet::new();
        let (mut constructors, mut tables, mut schemas) = (0, 0, 0);
        for row in data["observations"].as_array().unwrap() {
            if row["kind"] == "system" {
                continue;
            }
            roots.insert(row["root"].as_str().unwrap());
            let filter = original_spec(row).compile();
            if row["kind"] == "constructor" {
                assert_eq!(row["error"], "");
                assert!(filter.is_ok(), "{}: {:?}", row["test"], filter.err());
                constructors += 1;
                continue;
            }
            let filter = filter.unwrap();
            let schema = row["schema"].as_str().unwrap();
            let ignored = if row["kind"] == "table" {
                tables += 1;
                !filter.matches(schema, row["table"].as_str().unwrap())
            } else {
                assert_eq!(row["kind"], "schema");
                schemas += 1;
                !filter.matches_schema(schema)
            };
            assert_eq!(ignored, row["ignore"].as_bool().unwrap(), "{row}");
        }
        assert_eq!((constructors, tables, schemas), (16, 38, 1));
        assert_eq!(
            roots,
            std::collections::BTreeSet::from([
                "TestShouldUseDefaultRules",
                "TestShouldUseCustomRules",
                "TestShouldIgnoreTable",
            ])
        );
    }

    #[test]
    fn system_schemas_share_runtime_and_preflight_filter_policy() {
        let data = fixture();
        let mut count = 0;
        for row in data["observations"].as_array().unwrap() {
            if row["kind"] != "system" {
                continue;
            }
            let filter = Spec {
                rules: vec!["*.*".into()],
                case_sensitive: row["case_sensitive"].as_bool().unwrap(),
            }
            .compile()
            .unwrap();
            let schema = row["schema"].as_str().unwrap();
            assert_eq!(
                system_schema(schema),
                row["system"].as_bool().unwrap(),
                "{row}"
            );
            assert_eq!(
                !filter.matches(schema, "events"),
                row["ignore_table"].as_bool().unwrap(),
                "{row}"
            );
            // Native preflight and catalog schema selection call this same method.
            assert_eq!(
                !filter.matches_schema(schema),
                row["ignore_schema"].as_bool().unwrap(),
                "{row}"
            );
            count += 1;
        }
        assert_eq!(count, 180);
    }

    #[test]
    fn ordinary_private_namespace_obeys_explicit_rules_for_all_table_names() {
        for schema in ["_ticdc_rs", "_TICDC_RS"] {
            let filter = Spec {
                rules: vec![format!("{schema}.*")],
                case_sensitive: true,
            }
            .compile()
            .unwrap();
            assert!(!system_schema(schema));
            assert!(filter.matches_schema(schema));
            // Names which used to be Rust metadata must also remain ordinary
            // source tables; metadata isolation cannot reserve user table names.
            for table in [
                "namespace_before",
                "checkpoints",
                "worker_sessions",
                "ddl_jobs",
            ] {
                assert!(filter.matches(schema, table), "{schema}.{table}");
            }
            let excluded = Spec {
                rules: vec![format!("{schema}.*"), format!("!{schema}.checkpoints")],
                case_sensitive: true,
            }
            .compile()
            .unwrap();
            assert!(!excluded.matches(schema, "checkpoints"));
            assert!(excluded.matches(schema, "worker_sessions"));
            let reserved = Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            }
            .compile()
            .unwrap();
            assert!(!reserved.matches("tidb_cdc", "checkpoints"));
            assert!(!reserved.matches_schema("tidb_cdc"));
        }
    }
}
