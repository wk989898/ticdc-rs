//! A logical subscription is bounded independently of the physical regions
//! which currently cover it. Bounds use PD/TiKV's memcomparable key encoding.
use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Span {
    // This is the physical ID for partitioned tables, as in native TableSpan.
    pub table_id: i64,
    pub start: Vec<u8>,
    pub end: Vec<u8>,
}

impl Span {
    pub(crate) fn validate(&self, tables: &[&Table]) -> Result<()> {
        ensure!(
            self.table_id > 0 && self.start < self.end,
            "invalid logical span"
        );
        ensure!(
            tables.iter().any(|table| {
                table
                    .physical
                    .iter()
                    .zip(table.spans())
                    .any(|(id, (start, end))| {
                        *id == self.table_id && start <= self.start && self.end <= end
                    })
            }),
            "logical span is outside the selected physical table"
        );
        Ok(())
    }

    // Shared subscriptions keep spans sorted by physical table ID. Narrow
    // the search before doing memcomparable encoding. Control keys without
    // a record prefix still need the original range check.
    pub(crate) fn candidates<'a, T>(
        ranges: &'a [T],
        raw_key: &[u8],
        table: impl Fn(&T) -> i64,
    ) -> &'a [T] {
        if ranges.len() <= 1 {
            return ranges;
        }
        let Some(id) = crate::codec::Table::record_table_id(raw_key) else {
            return ranges;
        };
        let start = ranges.partition_point(|r| table(r) < id);
        let rest = &ranges[start..];
        &rest[..rest.partition_point(|r| table(r) == id)]
    }

    pub(crate) fn contains(&self, raw_key: &[u8]) -> bool {
        let key = crate::codec::comparable(raw_key);
        self.start <= key && key < self.end
    }
}

#[cfg(test)]
#[path = "range/tests.rs"]
mod tests;
