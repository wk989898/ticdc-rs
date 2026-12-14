//! Logical partition definitions and their physical record spans. Target IDs
//! differ from the source; recovery validates names, methods and bounds instead.
use crate::codec::{quote, sql_string};
use crate::expression::{canonical, render};
use anyhow::{ensure, Context, Result};
use serde_json::Value;

#[derive(Clone)]
pub struct Partition {
    pub ids: Vec<i64>,
    method: String,
    expression: String,
    definitions: Vec<(String, String, String)>, // name, description, comment
}

fn strings(value: &Value) -> Result<Vec<&str>> {
    value
        .as_array()
        .context("missing partition bounds")?
        .iter()
        .map(|v| v.as_str().context("invalid partition bound"))
        .collect()
}

impl Partition {
    pub fn parse(value: &Value) -> Result<Option<Self>> {
        if value.is_null() || value["enable"] == false {
            return Ok(None);
        }
        ensure!(value["enable"] == true, "missing partition enable flag");
        ensure!(
            value["ddl_state"].as_u64().unwrap_or(0) == 0
                && ["adding_definitions", "dropping_definitions"]
                    .iter()
                    .all(|key| {
                        value[key].is_null() || value[key].as_array().is_some_and(Vec::is_empty)
                    }),
            "partition DDL is still in progress"
        );
        let kind = value["type"].as_u64().context("missing partition type")?;
        let columns = value["columns"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|c| {
                c["O"]
                    .as_str()
                    .map(quote)
                    .context("missing partition column")
            })
            .collect::<Result<Vec<_>>>()?;
        let mut method = match kind {
            1 => "RANGE",
            2 => "HASH",
            3 => "LIST",
            4 => "KEY",
            _ => anyhow::bail!("unsupported partition type {kind}"),
        }
        .to_string();
        if !columns.is_empty() && matches!(kind, 1 | 3) {
            method += " COLUMNS";
        }
        let expression = if columns.is_empty() {
            value["expr"].as_str().unwrap_or("").to_string()
        } else {
            columns.join(",")
        };
        ensure!(
            !expression.is_empty() || kind == 4,
            "missing partition expression"
        );
        let mut ids = Vec::new();
        let mut definitions = Vec::new();
        for definition in value["definitions"]
            .as_array()
            .context("missing partitions")?
        {
            ids.push(
                definition["id"]
                    .as_i64()
                    .filter(|id| *id > 0)
                    .context("invalid partition ID")?,
            );
            let description = match kind {
                1 => strings(&definition["less_than"])?.join(","),
                3 => definition["in_values"]
                    .as_array()
                    .context("missing LIST values")?
                    .iter()
                    .map(|tuple| {
                        let values = strings(tuple)?.join(",");
                        Ok(if columns.len() > 1 {
                            format!("({values})")
                        } else {
                            values
                        })
                    })
                    .collect::<Result<Vec<_>>>()?
                    .join(","),
                _ => String::new(),
            };
            definitions.push((
                definition["name"]["O"]
                    .as_str()
                    .context("missing partition name")?
                    .to_string(),
                description,
                definition["comment"].as_str().unwrap_or("").to_string(),
            ));
        }
        let count = ids.len();
        ids.sort_unstable();
        ids.dedup();
        ensure!(
            count > 0 && count == ids.len(),
            "empty or duplicate physical partitions"
        );
        Ok(Some(Self {
            ids,
            method,
            expression,
            definitions,
        }))
    }

    pub fn sql(&self, mode: u64) -> String {
        let definitions = self
            .definitions
            .iter()
            .map(|(name, bounds, comment)| {
                let bounds = render(bounds, mode);
                let values = if self.method.starts_with("RANGE") {
                    format!(" VALUES LESS THAN ({bounds})")
                } else if self.method.starts_with("LIST") {
                    format!(" VALUES IN ({bounds})")
                } else {
                    String::new()
                };
                format!(
                    "PARTITION {}{values} COMMENT {}",
                    quote(name),
                    sql_string(comment, mode)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let count = if matches!(self.method.as_str(), "HASH" | "KEY") {
            format!(" PARTITIONS {}", self.definitions.len())
        } else {
            String::new()
        };
        format!(
            " PARTITION BY {} ({}){count} ({definitions})",
            self.method,
            render(&self.expression, mode)
        )
    }

    pub fn signature(&self) -> Vec<(String, String, String, String)> {
        self.definitions
            .iter()
            .map(|(name, bounds, _)| {
                (
                    name.clone(),
                    self.method.clone(),
                    canonical(&self.expression),
                    canonical(bounds),
                )
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "partition/tests.rs"]
mod tests;
