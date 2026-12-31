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
pub(super) fn order(txn: bool, row: &EventRow, order: &mut Vec<u8>) {
    order.clear();
    order.reserve(17 + row.key.len());
    if !txn {
        order.extend_from_slice(&table(&row.key).to_be_bytes());
    }
    order.extend_from_slice(&row.start_ts.to_be_bytes());
    order.push(operation(row));
    order.extend_from_slice(&row.key);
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

// A writer can see the same (commit TSO, record key) after a reconnect, even
// with a different start TSO or operation. Keep only the accounting metadata
// for a bounded window. New commits need no reads, including across frames.
#[derive(Clone, Copy)]
pub(super) struct Stored {
    pub start: u64,
    pub rank: u8,
    pub size: u64,
    pub len: usize,
    pub plan_len: Option<usize>,
}

impl Stored {
    pub fn new(row: &EventRow, size: u64, len: usize) -> Self {
        Self {
            start: row.start_ts,
            rank: operation(row),
            size,
            len,
            plan_len: None,
        }
    }

    pub fn key(&self, txn: bool, ts: u64, raw: &[u8]) -> Vec<u8> {
        let mut key = prefix((!txn).then(|| table(raw)), ts);
        key.extend_from_slice(&self.start.to_be_bytes());
        key.push(self.rank);
        key.extend_from_slice(raw);
        key
    }
}

// Entries are complete for [lower, upper) across *all* start TSOs and ranks.
// This is a writer-local window, never a persisted secondary index.
#[derive(Default)]
pub(super) struct Page {
    lower: Vec<u8>,
    upper: Option<Vec<u8>>,
    rows: std::collections::BTreeMap<Box<[u8]>, Stored>,
    bytes: usize,
}

impl Page {
    pub fn previous(&self, raw: &[u8]) -> Option<Stored> {
        self.rows.get(raw).copied()
    }

    fn covers(&self, raw: &[u8]) -> bool {
        self.lower.as_slice() <= raw && self.upper.as_deref().is_none_or(|end| raw < end)
    }

    fn add(&mut self, raw: &[u8], entry: Stored) {
        // Include tree nodes and the key allocation in the window budget.
        if self.rows.is_empty() {
            self.bytes += 256;
        }
        if self.rows.insert(raw.into(), entry).is_none() {
            self.bytes += 128 + raw.len();
        }
    }

    // After eviction or rollback, read ahead over the commit in key order.
    // A page may end at a different key in each physical group. Only the
    // intersection of their covered ranges proves a missing row is new.
    pub fn load(
        db: &Database,
        view: &View<'_>,
        txn: bool,
        ts: u64,
        raw: &[u8],
        budget: usize,
        plans: bool,
    ) -> Result<Self> {
        let mut page = Self {
            lower: raw.to_vec(),
            bytes: raw.len(),
            ..Self::default()
        };
        let mut has_earlier = false;
        groups(db, view, txn, ts, raw, |first, start, end| {
            has_earlier |= first < raw;
            for pair in db.range_with_len(view, start..end, 8)? {
                let (key, header, len) = pair?;
                let event = Event::parse(txn, key, header)?;
                let next = event.raw();
                if !page.covers(next) {
                    break;
                }
                page.add(
                    next,
                    Stored {
                        start: event.start(),
                        rank: event.key[event.offset + 8],
                        size: event.size,
                        len,
                        plan_len: None,
                    },
                );
                // A later group may interleave with all earlier ones. Keep
                // the smallest keys across groups so a full first group
                // cannot reduce the replay window to a single row.
                while page.bytes > budget {
                    let Some((largest, _)) = page.rows.last_key_value() else {
                        break;
                    };
                    if largest.as_ref() == raw {
                        break; // Always cover the requested key.
                    }
                    let (end, _) = page.rows.pop_last().unwrap();
                    page.bytes -= 128 + end.len();
                    page.upper = Some(end.into_vec());
                }
            }
            Ok(false)
        })?;
        // A reverse scan that starts before every group also establishes
        // absence for the entire leading gap.
        if !has_earlier {
            page.lower.clear();
        }
        if let Some(upper) = &page.upper {
            page.bytes += upper.len();
        }
        if plans && !page.rows.is_empty() {
            // Delivery decisions have their own index, ordered by (TSO, raw).
            // Read only keys and lengths for this window.
            let lo = Store::row_key(Index::Delivery, ts, &page.lower);
            let hi = page.upper.as_deref().map_or_else(
                || storage::end(Store::row_key(Index::Delivery, ts, &[])),
                |end| Store::row_key(Index::Delivery, ts, end),
            );
            for pair in db.range_with_len(view, lo..hi, 0)? {
                let (key, _, len) = pair?;
                if let Some(row) = page.rows.get_mut(&key[9..]) {
                    row.plan_len = Some(len);
                }
            }
        }
        Ok(page)
    }
}

type Commit = (u64, u64); // commit TSO, physical table (zero for transaction order)

#[derive(Default)]
pub(super) struct Writes {
    pages: std::collections::BTreeMap<Commit, Page>,
    bytes: usize,
}

impl Writes {
    pub fn retire(&mut self, through: u64) {
        while self
            .pages
            .first_key_value()
            .is_some_and(|(&(ts, _), _)| ts <= through)
        {
            self.bytes -= self.pages.pop_first().unwrap().1.bytes;
        }
    }

    pub fn planned(&mut self, commit: Commit, raw: &[u8]) {
        if let Some(row) = self
            .pages
            .get_mut(&commit)
            .and_then(|page| page.rows.get_mut(raw))
        {
            row.plan_len = Some(1);
        }
    }

    pub fn cached(&self, commit: Commit, raw: &[u8]) -> Option<&Page> {
        self.pages.get(&commit).filter(|p| p.covers(raw))
    }

    pub fn record(
        &mut self,
        commit: Commit,
        raw: &[u8],
        entry: Stored,
        budget: usize,
        loaded: Option<Page>,
    ) {
        if let Some(page) = loaded {
            self.bytes += page.bytes;
            if let Some(old) = self.pages.insert(commit, page) {
                self.bytes -= old.bytes;
            }
        }
        let page = self.pages.entry(commit).or_default();
        self.bytes -= page.bytes;
        // The common case is an ordered stream. Remember only the lower
        // bound of the unoccupied suffix, including across frame boundaries.
        if page.rows.is_empty() && page.upper.is_none() {
            page.lower.clear();
            page.lower.extend_from_slice(raw);
            page.lower.push(0);
            page.bytes = 256 + page.lower.capacity();
        } else {
            page.add(raw, entry);
        }
        self.bytes += page.bytes;
        while self.bytes > budget {
            let first = *self.pages.first_key_value().unwrap().0;
            let evict = if first == commit && self.pages.len() > 1 {
                *self.pages.last_key_value().unwrap().0
            } else {
                first
            };
            self.bytes -= self.pages.remove(&evict).unwrap().bytes;
        }
    }
}

// Visit the suffix beginning at raw in each (start TSO, operation) group.
// Keys in a group are ordered by their full TiKV record key.
fn groups(
    db: &Database,
    view: &View<'_>,
    txn: bool,
    ts: u64,
    raw: &[u8],
    mut visit: impl FnMut(&[u8], Vec<u8>, Vec<u8>) -> Result<bool>,
) -> Result<()> {
    let mut lo = prefix((!txn).then(|| table(raw)), ts);
    let end = storage::end(lo.clone());
    let group_len = lo.len() + 9;
    while let Some(pair) = db.range_with_len(view, lo.clone()..end.clone(), 0)?.next() {
        let (key, _, _) = pair?;
        ensure!(key.len() >= group_len, "short sorter event key");
        let group = &key[..group_len];
        lo = storage::end(group.to_vec());
        if visit(&key[group_len..], [group, raw].concat(), lo.clone())? {
            break;
        }
    }
    Ok(())
}

pub(super) fn lookup(
    db: &Database,
    view: &View<'_>,
    txn: bool,
    ts: u64,
    raw: &[u8],
) -> Result<Option<Event>> {
    let mut found = None;
    groups(db, view, txn, ts, raw, |_, start, end| {
        if let Some((key, value)) = db.range(view, start..end)?.next().transpose()? {
            let event = Event::parse(txn, key, value)?;
            if event.raw() == raw {
                found = Some(event);
            }
        }
        Ok(found.is_some())
    })?;
    Ok(found)
}
