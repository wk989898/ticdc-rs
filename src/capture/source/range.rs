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
mod tests {
    use super::*;

    fn table() -> Table {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap()
    }

    #[test]
    fn logical_bounds_are_half_open_and_must_belong_to_one_physical_table() {
        let table = table();
        let (start, end) = table.spans().remove(0);
        let mut key = table.prefix.clone();
        key.extend_from_slice(&5_i64.to_be_bytes());
        let middle = crate::codec::comparable(&key);
        let left = Span {
            table_id: table.physical[0],
            start: start.clone(),
            end: middle.clone(),
        };
        let right = Span {
            table_id: table.physical[0],
            start: middle.clone(),
            end: end.clone(),
        };
        left.validate(&[&table]).unwrap();
        right.validate(&[&table]).unwrap();
        assert!(!left.contains(&key));
        assert!(right.contains(&key));
        for bad in [
            Span {
                table_id: 0,
                ..left.clone()
            },
            Span {
                table_id: table.physical[0] + 1,
                ..left.clone()
            },
            Span {
                start: middle.clone(),
                end: middle,
                ..left.clone()
            },
            Span {
                start: Vec::new(),
                ..left.clone()
            },
            Span {
                end: [end, vec![0]].concat(),
                ..left
            },
        ] {
            assert!(bad.validate(&[&table]).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn partition_ranges_cannot_cross_physical_table_boundaries() {
        let mut table = table();
        table.physical = vec![13, 15];
        let spans = table.spans();
        let first = Span {
            table_id: 13,
            start: spans[0].0.clone(),
            end: spans[0].1.clone(),
        };
        first.validate(&[&table]).unwrap();
        assert!(Span {
            end: spans[1].1.clone(),
            ..first.clone()
        }
        .validate(&[&table])
        .is_err());
        assert!(Span {
            table_id: 15,
            ..first
        }
        .validate(&[&table])
        .is_err());
    }
}
