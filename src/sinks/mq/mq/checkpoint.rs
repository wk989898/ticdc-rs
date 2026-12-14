//! Source names at the delivery frontier. DDL retires a topic only after its
//! last marker; target routing and historical topic registrations are separate.
use crate::codec::Table;
use anyhow::Result;
use std::collections::BTreeSet;

pub(crate) fn names<'a>(tables: &[&'a Table]) -> Vec<(&'a str, &'a str)> {
    tables
        .iter()
        .filter(|table| table.present())
        .map(|table| (table.db.as_str(), table.name.as_str()))
        .collect()
}

pub(crate) fn after_ddl<'a>(
    before: &[&'a Table],
    after: &[&'a Table],
    dropped_schema: Option<&'a str>,
) -> Vec<(&'a str, &'a str)> {
    let current = names(after);
    let mut retired = if let Some(schema) = dropped_schema {
        // Native TableNameStore uses one schema/empty-table entry for DROP
        // DATABASE, rather than the individual removed table names.
        vec![(schema, "")]
    } else {
        let current_set: BTreeSet<_> = current.iter().copied().collect();
        names(before)
            .into_iter()
            .filter(|name| !current_set.contains(name))
            .collect()
    };
    retired.extend(current);
    retired
}

pub(crate) fn topics(
    names: &[(&str, &str)],
    default: &str,
    mut route: impl FnMut(&str, &str) -> Result<String>,
) -> Result<Vec<String>> {
    let mut seen = BTreeSet::new();
    let mut topics = Vec::new();
    for &(schema, table) in names {
        let topic = route(schema, table)?;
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
#[path = "checkpoint/tests.rs"]
mod tests;
