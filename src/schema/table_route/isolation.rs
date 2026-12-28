//! Validate schema isolation for the full name ranges, including future DDL.
//! An opt-in by itself must never disable a SQL session's cluster check.
use super::{FilterSpec, Spec};
use crate::filter::simple_lowercase;
use anyhow::{ensure, Context, Result};
use serde_json::Value;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Isolation(());

enum Name {
    Literal(String),
    Prefix(String), // Includes * (empty prefix).
    Suffix(String),
}

impl Name {
    fn parse(text: &str) -> Result<(Self, &str)> {
        let (_, literal, remaining) = crate::filter::component(text)?;
        let part = &text[..text.len() - remaining.len()];
        if let Some(value) = literal {
            ensure!(!part.contains(['*', '\\']), "unsupported literal");
            return Ok((Self::Literal(value), remaining));
        }
        let value = part
            .strip_suffix('*')
            .or_else(|| part.strip_prefix('*'))
            .context("expected a literal or one boundary wildcard")?;
        ensure!(
            !value.contains(['*', '?', '[', ']', '/', '\\', '`', '"']),
            "unsupported wildcard"
        );
        let name = if part.ends_with('*') {
            Self::Prefix(value.into())
        } else {
            Self::Suffix(value.into())
        };
        Ok((name, remaining))
    }

    fn folded(&self) -> Self {
        match self {
            Self::Literal(s) => Self::Literal(simple_lowercase(s).into_owned()),
            Self::Prefix(s) => Self::Prefix(simple_lowercase(s).into_owned()),
            Self::Suffix(s) => Self::Suffix(simple_lowercase(s).into_owned()),
        }
    }

    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Literal(s) => name == s,
            Self::Prefix(s) => name.starts_with(s),
            Self::Suffix(s) => name.ends_with(s),
        }
    }

    fn covers(&self, other: &Self) -> bool {
        match (self, other) {
            (_, Self::Literal(s)) => self.matches(s),
            (Self::Prefix(s), _) if s.is_empty() => true,
            (Self::Prefix(s), Self::Prefix(t)) => t.starts_with(s),
            (Self::Suffix(s), Self::Suffix(t)) => t.ends_with(s),
            _ => false,
        }
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.covers(other)
            || other.covers(self)
            || matches!(
                (self, other),
                (Self::Prefix(_), Self::Suffix(_)) | (Self::Suffix(_), Self::Prefix(_))
            )
    }

    // Does prefix + name + suffix fall in this captured range for some
    // name matched by both the source and the route? The intersection of
    // two nonliteral patterns fixes only a prefix, a suffix, or both.
    fn captures(&self, source: &Self, route: &Self, target: &str) -> bool {
        let Some((prefix, suffix)) = target.split_once("{schema}") else {
            return self.matches(target);
        };
        if let Self::Literal(name) = source {
            return self.matches(&format!("{prefix}{name}{suffix}"));
        }
        if let Self::Literal(name) = route {
            return self.matches(&format!("{prefix}{name}{suffix}"));
        }
        match self {
            Self::Literal(name) => name
                .strip_prefix(prefix)
                .and_then(|s| s.strip_suffix(suffix))
                .is_some_and(|s| !s.is_empty() && source.matches(s) && route.matches(s)),
            Self::Prefix(_) => [source, route].iter().all(|p| {
                let start = match p {
                    Self::Prefix(s) => s.as_str(),
                    _ => "",
                };
                self.overlaps(&Self::Prefix(format!("{prefix}{start}")))
            }),
            Self::Suffix(_) => [source, route].iter().all(|p| {
                let end = match p {
                    Self::Suffix(s) => s.as_str(),
                    _ => "",
                };
                self.overlaps(&Self::Suffix(format!("{end}{suffix}")))
            }),
        }
    }
}

struct Pattern {
    schema: Name,
    table: Name,
}

impl Pattern {
    fn parse(rule: &str, sensitive: bool) -> Result<Self> {
        let rule = rule.trim_matches([' ', '\t']);
        ensure!(!rule.starts_with(['!', '@', '#']), "expected positive rule");
        let (schema, rest) = Name::parse(rule)?;
        let (table, rest) = Name::parse(rest.strip_prefix('.').context("missing table")?)?;
        ensure!(rest.is_empty(), "unexpected trailing pattern");
        if sensitive {
            Ok(Self { schema, table })
        } else {
            Ok(Self {
                schema: schema.folded(),
                table: table.folded(),
            })
        }
    }
}

impl Isolation {
    pub(crate) fn from_replica(replica: &Value) -> Result<Option<Self>> {
        if replica["allow_same_cluster"] != true {
            return Ok(None);
        }
        let filter = crate::native_create::filter(replica)?;
        let routes = Spec::from_replica(replica)?;
        Self::validate(&filter, &routes).map(Some)
    }

    pub(crate) fn validate(filter: &FilterSpec, routes: &Spec) -> Result<Self> {
        ensure!(
            !routes.is_empty(),
            "allow-same-cluster requires table routing to be enabled"
        );
        ensure!(
            filter.case_sensitive == routes.case_sensitive,
            "inconsistent filter and route case sensitivity"
        );
        let mut sources = vec![];
        for rule in &filter.rules {
            sources.push(
                Pattern::parse(rule, filter.case_sensitive).with_context(|| {
                    format!("allow-same-cluster does not support the filter rule {rule:?}")
                })?,
            );
        }
        ensure!(
            !sources.is_empty(),
            "allow-same-cluster requires source filters"
        );
        let mut mappings = vec![];
        for rule in &routes.rules {
            for (expression, placeholder) in [
                (&rule.target_schema, "{schema}"),
                (&rule.target_table, "{table}"),
            ] {
                ensure!(
                    !expression.replacen(placeholder, "", 1).contains(['{', '}']),
                    "allow-same-cluster does not support target expression {expression:?}"
                );
            }
            let target = if rule.target_schema.is_empty() {
                "{schema}"
            } else {
                rule.target_schema.as_str()
            };
            for matcher in &rule.matcher {
                let pattern = Pattern::parse(matcher, routes.case_sensitive)
                    .with_context(|| format!("allow-same-cluster does not support the dispatch rule matcher {matcher:?}"))?;
                mappings.push((pattern, target));
            }
        }
        for (source, raw) in sources.iter().zip(&filter.rules) {
            ensure!(mappings.iter().any(|(route, _)| route.schema.covers(&source.schema)
                && route.table.covers(&source.table)),
                "allow-same-cluster filter rule {raw:?} is not covered by any dispatch rule matcher");
        }
        // Schema DDL matches independently of the table component. TiDB
        // resolves identifiers case-insensitively even for a sensitive filter.
        let folded: Vec<_> = sources.iter().map(|s| s.schema.folded()).collect();
        for (i, (route, target)) in mappings.iter().enumerate() {
            let matcher = route.schema.folded();
            let dest = simple_lowercase(target);
            for (source, name) in sources.iter().zip(&folded) {
                if !source.schema.overlaps(&route.schema) {
                    continue;
                }
                ensure!(
                    !folded.iter().any(|s| s.captures(name, &matcher, &dest)),
                    "allow-same-cluster routes into {target:?}, which the filter replicates"
                );
                for (other, other_target) in &mappings[..i] {
                    ensure!(target == other_target || !other.schema.overlaps(&source.schema)
                            || !other.schema.overlaps(&route.schema),
                        "allow-same-cluster cannot route one schema using different target-schema expressions");
                }
            }
        }
        Ok(Self(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn config(source: &str, matcher: &str, target: &str) -> Value {
        json!({"allow_same_cluster":true,"filter":{"rules":[source]},
            "sink":{"dispatchers":[{"matcher":[matcher],"target-schema":target}]}})
    }

    #[test]
    fn requires_explicit_opt_in_and_complete_coverage() {
        let mut replica = config("src.*", "src.t", "other");
        for value in [Value::Null, json!(false)] {
            replica["allow_same_cluster"] = value;
            assert!(Isolation::from_replica(&replica).unwrap().is_none());
        }
        for (filter, matcher, target) in [
            ("src.*", "src.t", "other"),
            ("src*.*", "src.*", "other"),
            ("src.*", "src.*", "{table}"),
            ("src.*", "src.*", "{schema}_{schema}"),
            ("src*.*", "src*.*", "{schema}_copy"),
            ("*src.*", "*src.*", "copy_{schema}"),
            ("src.*", "*.t", "other"),
            ("src?b.*", "*.*", "other"),
            ("src.*", "src.*", "SRC"),
        ] {
            assert!(
                Isolation::from_replica(&config(filter, matcher, target)).is_err(),
                "{filter} {matcher} {target}"
            );
        }
        for (filter, matcher, target) in [
            (" \tsrc.*\t ", "SRC.*", "copy"),
            ("src*.*", "*.*", "copy_{schema}"),
            ("*src.t*", "*src.*", "{schema}_copy"),
            ("`a.b`.*", "`a.b`.*", "a"),
        ] {
            assert!(Isolation::from_replica(&config(filter, matcher, target))
                .unwrap()
                .is_some());
        }
    }

    #[test]
    fn case_sensitive_filters_still_require_disjoint_tidb_identifiers() {
        let mut alias = config("src.*", "src.*", "SRC");
        alias["case_sensitive"] = json!(true);
        assert!(Isolation::from_replica(&alias).is_err());
        let mut chain = config("a*.*", "a*.*", "copy_{schema}_old");
        chain["filter"]["rules"]
            .as_array_mut()
            .unwrap()
            .push(json!("COPY_any_OLD.t"));
        chain["sink"]["dispatchers"]
            .as_array_mut()
            .unwrap()
            .push(json!({"matcher":["COPY_any_OLD.t"],"target-schema":"third"}));
        assert!(Isolation::from_replica(&chain).is_err());
        chain["filter"]["rules"][1] = json!("copy_z_old.t");
        chain["sink"]["dispatchers"][1]["matcher"][0] = json!("copy_z_old.t");
        assert!(Isolation::from_replica(&chain).unwrap().is_some());
    }

    #[test]
    fn schema_routing_must_be_unambiguous_even_across_disjoint_tables() {
        let mut many = config("src.*", "src.*", "dst");
        many["sink"]["dispatchers"]
            .as_array_mut()
            .unwrap()
            .push(json!({"matcher":["src.future"], "target-schema":"another"}));
        assert!(Isolation::from_replica(&many)
            .unwrap_err()
            .to_string()
            .contains("different target-schema"));
        many["sink"]["dispatchers"][1]["target-schema"] = json!("dst");
        assert!(Isolation::from_replica(&many).unwrap().is_some());
    }

    #[test]
    fn symbolic_overlap_agrees_with_enumerated_witnesses() {
        // Include prefix/suffix intersections, exact names, and both
        // literal and variable targets. All fixed components fit in 4 chars.
        let patterns = ["*", "a", "b", "ab", "a*", "ab*", "*b", "*ba"];
        let names: Vec<_> = (1..=6)
            .flat_map(|n| {
                (0..1_u32 << n).map(move |i| {
                    (0..n)
                        .map(|j| if i & (1 << j) == 0 { 'a' } else { 'b' })
                        .collect::<String>()
                })
            })
            .collect();
        let patterns: Vec<_> = patterns.iter().map(|p| Name::parse(p).unwrap().0).collect();
        for source in &patterns {
            for route in &patterns {
                let from: Vec<_> = names
                    .iter()
                    .filter(|s| source.matches(s) && route.matches(s))
                    .collect();
                assert_eq!(source.overlaps(route), !from.is_empty());
                if from.is_empty() {
                    continue;
                }
                for capture in &patterns {
                    for target in ["a", "{schema}", "a{schema}", "{schema}b", "b{schema}a"] {
                        let actual = from
                            .iter()
                            .any(|s| capture.matches(&target.replace("{schema}", s)));
                        assert_eq!(capture.captures(source, route, target), actual);
                    }
                }
            }
        }
    }
}
