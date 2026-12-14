//! Conflict keys from the pinned native MySQL sink, including both row images.
use crate::{cdcpb::event::Row, codec::Table};
use anyhow::{Context, Result};
use std::collections::BTreeSet;

#[cfg(test)]
mod pinned_mysql_sink_tests;

pub(crate) struct Keys {
    // Retain an unusable index's ordinal: it is part of the native key suffix.
    indexes: Vec<Option<Vec<usize>>>,
    dispatcher: u64,
}

fn hash(bytes: &[u8]) -> u64 {
    u64::from(bytes.iter().fold(2_166_136_261u32, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(16_777_619)
    }))
}

impl Keys {
    pub(crate) fn new(table: &Table, dispatcher: u64) -> Result<Self> {
        let schema: serde_json::Value = serde_json::from_str(&table.fingerprint)?;
        let mut indexes = Vec::new();
        if table.integer {
            indexes.extend(
                table
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(i, c)| (c.flag & 2 != 0).then_some(Some(vec![i]))),
            );
        }
        for index in schema["index_info"].as_array().into_iter().flatten() {
            if index["is_primary"] != true && index["is_unique"] != true {
                continue;
            }
            let columns = index["idx_cols"]
                .as_array()
                .context("missing causality index columns")?;
            if columns.is_empty() {
                continue;
            }
            let mut offsets = Vec::new();
            for key in columns {
                let raw = crate::codec::index_column(&schema, key)?;
                let offset = table.columns.iter().position(|c| raw["id"] == c.id);
                let Some(offset) = offset.filter(|i| !table.columns[*i].generated()) else {
                    offsets.clear();
                    break;
                };
                offsets.push(offset);
            }
            indexes.push((!offsets.is_empty()).then_some(offsets));
        }
        Ok(Self {
            indexes,
            dispatcher,
        })
    }

    pub(crate) fn image(&self, table: &Table, values: &[String]) -> Result<Vec<Vec<u8>>> {
        let mut result = Vec::new();
        for (ordinal, index) in self.indexes.iter().enumerate() {
            let Some(index) = index else { continue };
            if index.iter().any(|i| values[*i] == "NULL") {
                continue;
            }
            let mut key = Vec::new();
            for i in index {
                key.extend(table.columns[*i].key_bytes(&values[*i])?);
                key.push(0);
            }
            key.extend_from_slice(&(ordinal as u64).to_be_bytes());
            key.extend_from_slice(&self.dispatcher.to_be_bytes());
            result.push(key);
        }
        Ok(result)
    }

    pub(crate) fn row(&self, table: &Table, row: &Row) -> Result<BTreeSet<u64>> {
        let mut images = Vec::new();
        for raw in [&row.value, &row.old_value] {
            if raw.is_empty() {
                continue;
            }
            images.extend(self.image(table, &table.decode(raw, table.handle(&row.key)?)?)?);
        }
        if images.is_empty() {
            images.push(self.dispatcher.to_be_bytes().to_vec());
        }
        Ok(images.iter().map(|key| hash(key)).collect())
    }
}

#[cfg(test)]
mod tests;
