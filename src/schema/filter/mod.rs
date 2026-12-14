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
            self.regex.is_match(&go_lowercase(name))
        } else {
            self.regex.is_match(name)
        }
    }
}
// Go strings.ToLower maps characters independently. Rust str::to_lowercase
// applies final-sigma context and expands U+0130, changing literal-name matches.
pub(crate) fn go_lowercase(text: &str) -> Cow<'_, str> {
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

/// The pinned TiCDC DDL allowlist, before table and eligibility filtering.
/// An allowed type may still need a runtime implementation in ddl.rs.
pub(crate) fn ddl_allowed(kind: u64) -> bool {
    matches!(kind, 1..=15 | 17..=26 | 32 | 33 | 37 | 38 | 41 | 42 | 47 | 60 | 61 | 64 | 65 | 67 | 71 | 72 | 230 | 231)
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
                Some(name) => Regex::new(&format!("\\A{}\\z", regex::escape(&go_lowercase(name))))?,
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
            schemas.insert(go_lowercase(&literal?).into_owned());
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
                        .map(|s| format!("\\A{}\\z", regex::escape(&go_lowercase(s))))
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
        go_lowercase(db).as_ref(),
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
fn component(text: &str) -> Result<(String, Option<String>, &str)> {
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
mod tests;

#[cfg(test)]
mod pinned_scope_tests;
