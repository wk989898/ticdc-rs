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
mod tests {
    use super::*;
    use crate::codec::{comparable, Table};
    use base64::{engine::general_purpose::STANDARD, Engine};

    #[test]
    fn real_partitions_preserve_definitions_physical_keys_and_rows() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/partition-tables.json"))
                .unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let table = Table::from_value(
                &serde_json::from_str(&table.fingerprint).unwrap(),
                "test",
                name,
            )
            .unwrap();
            let expected = fixture["partitions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| {
                    (
                        r[0].as_str().unwrap().to_string(),
                        r[1].as_str().unwrap().to_string(),
                        canonical(r[2].as_str().unwrap()),
                        canonical(r[3].as_str().unwrap()),
                    )
                })
                .collect::<Vec<_>>();
            let partition = table.partition.as_ref().unwrap();
            assert_eq!(partition.signature(), expected, "{name}");
            assert_eq!(table.spans().len(), expected.len());
            assert!(!table.physical.contains(&table.id));
            assert!(table
                .create_sql(0)
                .unwrap()
                .contains(&format!("PARTITION BY {}", partition.method)));
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                assert!(table.matches_key(&key));
                let encoded = comparable(&key);
                assert_eq!(
                    table
                        .spans()
                        .iter()
                        .filter(|(start, end)| *start <= encoded && encoded < *end)
                        .count(),
                    1
                );
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                for (actual, expected) in values.iter().zip(row["sql"].as_array().unwrap()) {
                    assert!(
                        actual.eq_ignore_ascii_case(expected.as_str().unwrap()),
                        "{name}"
                    );
                }
                assert_eq!(
                    table.key_values(&key, &raw).unwrap(),
                    table.key_literals(&values).unwrap()
                );
                let mut unrelated = key;
                unrelated[1..9].copy_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
                assert!(!table.matches_key(&unrelated));
                assert!(table.handle(&unrelated).is_err());
            }
        }
    }

    #[test]
    fn partition_validation_keeps_strings_and_rejects_unstable_metadata() {
        assert_eq!(canonical(" YEAR (`Col`) + 1 "), "year ( col ) + 1");
        assert_eq!(
            canonical("'A B', 'a''b', `My Col`"),
            "'A B' , 'a''b' , `my col`"
        );
        assert_ne!(canonical("'A B'"), canonical("'ab'"));
        assert_ne!(canonical("`a+b`"), canonical("`a`+`b`"));
        assert_ne!(canonical("`123`"), canonical("123"));
        assert_ne!(canonical("a DIV b"), canonical("`adivb`"));
        assert_eq!(canonical("`a`DIV`b`"), canonical("a DIV b"));
        let fixtures: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/partition-tables.json"))
                .unwrap();
        let schema = &fixtures["tables"][0]["table_info"];
        for field in ["ddl_state", "adding_definitions", "type", "id"] {
            let mut bad = schema.clone();
            match field {
                "ddl_state" => bad["partition"][field] = Value::from(3),
                "adding_definitions" => bad["partition"][field] = serde_json::json!([{}]),
                "type" => bad["partition"][field] = Value::from(99),
                _ => {
                    bad["partition"]["definitions"][1]["id"] =
                        bad["partition"]["definitions"][0]["id"].clone()
                }
            }
            assert!(
                Table::from_value(&bad, "test", "invalid").is_err(),
                "{field}"
            );
        }
        let escaped = fixtures["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "partition_escape")
            .unwrap();
        let table = Table::from_value(&escaped["table_info"], "test", "partition_escape").unwrap();
        assert!(table
            .create_sql(1 << 20)
            .unwrap()
            .contains("VALUES IN ('a\\b','a''b','A B')"));
    }
}
