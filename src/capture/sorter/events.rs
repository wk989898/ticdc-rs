//! Committed records. A table store seeks by (physical table, commit TSO).
//! A transaction store seeks by commit TSO across all physical tables.
//! The full TiKV record key always travels with the event.
use super::*;
use std::ops::Range;
use storage::{Database, Slice, View};

pub(super) fn table(raw: &[u8]) -> u64 {
    crate::codec::Table::record_table_id(raw).unwrap_or_default() as u64
}

pub(super) fn operation(row: &EventRow) -> u8 {
    if row.op_type == 2 {
        0
    } else if row.old_value.is_empty() {
        2
    } else {
        1
    }
}

fn prefix(table: Option<u64>, ts: u64) -> Vec<u8> {
    match table {
        Some(id) => storage::key(Index::Event, &[&id.to_be_bytes(), &ts.to_be_bytes()]),
        None => storage::key(Index::Event, &[&ts.to_be_bytes()]),
    }
}

pub(super) fn key(txn: bool, row: &EventRow) -> Vec<u8> {
    let id = (!txn).then(|| table(&row.key).to_be_bytes());
    storage::key(
        Index::Event,
        &[
            id.as_ref().map_or(&[][..], |id| id.as_slice()),
            &row.commit_ts.to_be_bytes(),
            &row.start_ts.to_be_bytes(),
            &[operation(row)],
            &row.key,
        ],
    )
}

// The dispatcher compares commit TSO separately. Keep this projection in
// lockstep with the physical key, including the tie-break inside one TSO.
pub(super) fn order(txn: bool, row: &EventRow) -> Vec<u8> {
    let mut order = Vec::with_capacity(17 + row.key.len());
    if !txn {
        order.extend_from_slice(&table(&row.key).to_be_bytes());
    }
    order.extend_from_slice(&row.start_ts.to_be_bytes());
    order.push(operation(row));
    order.extend_from_slice(&row.key);
    order
}

pub(super) struct Event {
    pub key: Slice,
    pub value: Slice,
    pub ts: u64,
    pub size: u64,
    offset: usize,
}

impl Event {
    pub fn parse(txn: bool, key: Slice, value: Slice) -> Result<Self> {
        let offset = if txn { 9 } else { 17 };
        ensure!(
            key.len() >= offset + 9 && value.len() >= 8,
            "short sorter event"
        );
        let ts = timestamp(&key[offset - 8..offset])?;
        let size = timestamp(&value[..8])?;
        Ok(Self {
            key,
            value,
            ts,
            size,
            offset,
        })
    }

    // Compare every component without constructing a second physical key.
    pub fn matches(&self, row: &EventRow) -> bool {
        self.key[0] == Index::Event as u8
            && (self.offset == 9 || self.key[1..9] == table(&row.key).to_be_bytes())
            && self.ts == row.commit_ts
            && self.start() == row.start_ts
            && self.key[self.offset + 8] == operation(row)
            && self.raw() == row.key
    }

    pub fn start(&self) -> u64 {
        u64::from_be_bytes(self.key[self.offset..self.offset + 8].try_into().unwrap())
    }

    pub fn raw(&self) -> &[u8] {
        &self.key[self.offset + 9..]
    }

    pub fn order_suffix(&self) -> &[u8] {
        &self.key[self.offset..]
    }

    pub fn payload(&self) -> &[u8] {
        &self.value[8..]
    }
}

#[derive(Clone, Copy)]
pub(super) struct Scan<'k> {
    pub txn: bool,
    pub from: u64,
    pub through: u64,
    pub table: Option<u64>,
    pub payload_budget: Option<usize>,
    pub after: Option<&'k [u8]>,
}

impl<'k> Scan<'k> {
    pub fn new(txn: bool, from: u64, through: u64) -> Self {
        Self {
            txn,
            from,
            through,
            table: None,
            payload_budget: None,
            after: None,
        }
    }

    pub fn bounds(&self, db: &Database) -> Vec<Range<Vec<u8>>> {
        if self.from > self.through {
            return Vec::new();
        }
        let make = |id: Option<u64>| {
            let mut lo = prefix(id, self.from);
            let hi = storage::end(prefix(id, self.through));
            if let Some(cursor) = self.after {
                // The merge orders by commit first, then table. Earlier tables
                // are exhausted only for the cursor's commit, not later ones.
                if id.is_some() && cursor[1..9] > lo[1..9] {
                    let commit = u64::from_be_bytes(cursor[9..17].try_into().unwrap());
                    if commit >= self.from {
                        lo = storage::end(prefix(id, commit));
                    }
                } else if cursor >= lo.as_slice() {
                    lo.clear();
                    lo.extend_from_slice(cursor);
                    lo.push(0);
                }
            }
            lo..hi
        };
        if self.txn {
            return vec![make(None)];
        }
        let tables = db.tables.read().unwrap();
        let range = |id| make(Some(id));
        if let Some(id) = self.table {
            // Table zero is reserved for non-record keys such as control data.
            return [Some(id), (id != 0).then_some(0)]
                .into_iter()
                .flatten()
                .filter(|t| tables.contains(t))
                .map(range)
                .filter(|r| !r.is_empty())
                .collect();
        }
        tables
            .iter()
            .copied()
            .map(range)
            .filter(|r| !r.is_empty())
            .collect()
    }
}

// A different start TSO or DML rank must not bypass duplicate detection.
// Seek directly to the requested row in each (start, rank) group. In normal
// traffic there is one start TSO and at most three ranks. Never retain a
// per-row reverse index, even for oversized transactions.
pub(super) fn lookup(
    db: &Database,
    view: &mut View<'_>,
    txn: bool,
    ts: u64,
    raw: &[u8],
) -> Result<Option<(Vec<u8>, Slice)>> {
    let mut lo = prefix((!txn).then(|| table(raw)), ts);
    let end = storage::end(lo.clone());
    let group_len = lo.len() + 9;
    loop {
        let Some((key, value)) = db.range(view, lo..end.clone())?.next().transpose()? else {
            return Ok(None);
        };
        ensure!(key.len() >= group_len, "short sorter event key");
        if &key[group_len..] == raw {
            return Ok(Some((key.into_vec(), value)));
        }
        let group = &key[..group_len];
        if &key[group_len..] < raw {
            let target = [group, raw].concat();
            if let Some(value) = db.get(view, &target)? {
                return Ok(Some((target, value)));
            }
        }
        lo = storage::end(group.to_vec());
    }
}
