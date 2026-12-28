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

/// Tracks commit prefixes from the point the sole writer observed them empty.
/// An unset bit proves absence across *all* start TSOs and operation ranks.
/// Collisions and eviction only cost an ordinary lookup. No row data is retained.
#[derive(Default)]
pub(super) struct RecentKeys {
    slots: Vec<CommitKeys>,
}

#[derive(Default)]
struct CommitKeys {
    prefix: Option<(u64, u64)>,
    bits: [u64; 32],
}

impl RecentKeys {
    const SLOTS: usize = 64;

    fn slot(&mut self, prefix: (u64, u64)) -> &mut CommitKeys {
        if self.slots.is_empty() {
            self.slots.resize_with(Self::SLOTS, Default::default);
        }
        &mut self.slots[(prefix.1 ^ (prefix.1 >> 18) ^ prefix.0) as usize % Self::SLOTS]
    }

    // Call before every attempted insert into a tracked prefix. Even a
    // failed insert can only introduce a false positive.
    pub(super) fn observe(&mut self, prefix: (u64, u64), raw: &[u8], empty: bool) -> bool {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let slot = self.slot(prefix);
        if empty {
            slot.prefix = Some(prefix);
            slot.bits.fill(0);
        } else if slot.prefix != Some(prefix) {
            return false;
        }
        let mut hash = DefaultHasher::new();
        raw.hash(&mut hash);
        let hash = hash.finish();
        // Two independent bit positions from the same hash reduce expensive
        // false positives when several transactions share one commit TSO.
        let mut absent = false;
        for bits in [hash, hash >> 32] {
            let word = &mut slot.bits[(bits as usize >> 6) % slot.bits.len()];
            let mask = 1u64 << (bits & 63);
            absent |= *word & mask == 0;
            *word |= mask;
        }
        absent
    }
}

pub(super) enum Lookup {
    EmptyPrefix,
    Missing,
    Found(Vec<u8>, Slice),
}

impl Lookup {
    pub(super) fn row(self) -> Option<(Vec<u8>, Slice)> {
        match self {
            Self::Found(key, value) => Some((key, value)),
            Self::EmptyPrefix | Self::Missing => None,
        }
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
) -> Result<Lookup> {
    let mut lo = prefix((!txn).then(|| table(raw)), ts);
    let end = storage::end(lo.clone());
    let group_len = lo.len() + 9;
    let mut missing = Lookup::EmptyPrefix;
    loop {
        let Some((key, value)) = db.range(view, lo..end.clone())?.next().transpose()? else {
            return Ok(missing);
        };
        missing = Lookup::Missing;
        ensure!(key.len() >= group_len, "short sorter event key");
        if &key[group_len..] == raw {
            return Ok(Lookup::Found(key.into_vec(), value));
        }
        let group = &key[..group_len];
        if &key[group_len..] < raw {
            let target = [group, raw].concat();
            if let Some(value) = db.get(view, &target)? {
                return Ok(Lookup::Found(target, value));
            }
        }
        lo = storage::end(group.to_vec());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_evicted_and_colliding_keys_require_lookup() {
        let mut recent = RecentKeys::default();
        let prefix = (7, 9);
        assert!(!recent.observe(prefix, b"a", false));
        assert!(recent.observe(prefix, b"a", true));
        assert!(!recent.observe(prefix, b"a", false));
        recent.slot(prefix).bits.fill(u64::MAX);
        assert!(!recent.observe(prefix, b"other", false));

        let next = (7, 9 + RecentKeys::SLOTS as u64);
        assert!(recent.observe(next, b"other", true));
        assert!(!recent.observe(prefix, b"a", false));
        assert!(!recent.observe(next, b"other", false));
        assert_eq!(recent.slots.len(), RecentKeys::SLOTS);
    }
}
