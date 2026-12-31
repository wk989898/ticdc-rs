//! Routing is fixed for a writer's lifetime, including buffered rows reused on
//! reconnect. Region splits must never move an already indexed key.
use super::Index;
use crate::compat::collections::BTreeMap;
use crate::{codec::Table, keyspace::Codec, source::Span};
use std::ops::Range;

pub(super) const SHARDS: usize = 4;

fn shard(id: i64, start: &[u8]) -> usize {
    // TiCDC pkg/common.HashTableSpan uses LE table ID then comparable StartKey.
    let mut hash = crate::seahash::Hasher::new();
    hash.write(&id.to_le_bytes());
    hash.write(start);
    hash.sum64() as usize % SHARDS
}

fn whole_table(codec: Codec, id: i64) -> usize {
    let mut prefix = *b"t00000000_r";
    prefix[1..9].copy_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
    shard(id, &crate::codec::comparable(&codec.encode_key(&prefix)))
}

#[derive(Default)]
pub(in crate::sorter) struct Routing {
    txn: bool,
    codec: Codec,
    spans: BTreeMap<i64, Vec<(Vec<u8>, usize)>>,
}

impl Routing {
    pub(super) fn new(txn: bool) -> Self {
        Self {
            txn,
            ..Self::default()
        }
    }

    pub(in crate::sorter) fn bind<'a>(
        &mut self,
        codec: Codec,
        spans: impl Iterator<Item = &'a Span>,
    ) -> anyhow::Result<()> {
        self.codec = codec;
        for span in spans {
            // Hash wire boundaries, but compare rows in logical key space.
            let (start, _) = codec.encode_comparable_range(&span.start, &span.end)?;
            let index = shard(span.table_id, &start);
            self.spans
                .entry(span.table_id)
                .or_default()
                .push((span.start.clone(), index));
        }
        for starts in self.spans.values_mut() {
            starts.sort_unstable();
        }
        Ok(())
    }

    // The eight-byte namespace is outside the logical sorter key.
    pub(super) fn point(&self, physical: &[u8]) -> usize {
        let key = &physical[8..];
        let Some(&tag) = key.first() else { return 0 };
        let offset = match tag {
            t if t == Index::Event as u8 => {
                if self.txn {
                    18
                } else {
                    26
                }
            }
            t if t == Index::Delivery as u8 => 9,
            t if (Index::Prewrite as u8..=Index::Scanned as u8).contains(&t) => 17,
            // Progress indexes have no table prefix.
            _ => return 0,
        };
        let Some(raw) = key.get(offset..) else {
            return 0;
        };
        let Some(id) = Table::record_table_id(raw) else {
            return 0;
        };
        match self.spans.get(&id).map(Vec::as_slice) {
            None | Some([]) => whole_table(self.codec, id),
            Some([(_, index)]) => *index,
            Some(starts) => {
                let key = crate::codec::comparable(raw);
                let pos = starts.partition_point(|(start, _)| *start <= key);
                starts[pos.saturating_sub(1)].1
            }
        }
    }

    // A table-first scan can skip the other DBs unless the table was split.
    pub(super) fn single_shard(&self, bounds: &Range<Vec<u8>>) -> Option<usize> {
        if self.txn || bounds.start.get(8) != Some(&(Index::Event as u8)) {
            return None;
        }
        let id = i64::from_be_bytes(bounds.start.get(9..17)?.try_into().ok()?);
        if id == 0 || bounds.end > super::end(bounds.start[..17].to_vec()) {
            return None;
        }
        match self.spans.get(&id).map(Vec::as_slice) {
            None | Some([]) => Some(whole_table(self.codec, id)),
            Some([(_, index)]) => Some(*index),
            Some(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sorter::{events, storage, EventRow};

    #[test]
    fn split_table_uses_comparable_start_keys_for_rows_and_delivery() {
        let raw = |n: u64| {
            let mut raw = vec![b't'];
            raw.extend_from_slice(&(2u64 ^ (1 << 63)).to_be_bytes());
            raw.extend_from_slice(b"_r");
            raw.extend_from_slice(&n.to_be_bytes());
            raw
        };
        let spans = (0..4)
            .map(|n| Span {
                table_id: 2,
                start: crate::codec::comparable(&raw(n)),
                end: crate::codec::comparable(&raw(n + 1)),
            })
            .collect::<Vec<_>>();
        for txn in [false, true] {
            for (codec, whole, slots) in [
                (Codec::default(), 3, [3, 1, 0, 2]),
                (Codec::txn(7).unwrap(), 2, [2, 3, 3, 0]),
            ] {
                let mut route = Routing::new(txn);
                route.bind(codec, spans.iter().rev()).unwrap();
                assert_eq!(whole_table(codec, 2), whole);
                for (n, expected) in (0..4).zip(slots) {
                    let row = EventRow {
                        key: raw(n),
                        ..Default::default()
                    };
                    for key in [
                        events::key(txn, &row),
                        storage::key(Index::Delivery, &[&[0; 8], &row.key]),
                        storage::key(Index::Prewrite, &[&[0; 16], &row.key]),
                    ] {
                        let physical = [&[0; 8][..], &key].concat();
                        assert_eq!(route.point(&physical), expected);
                        assert_eq!(
                            route.single_shard(&(physical.clone()..storage::end(physical))),
                            None
                        );
                    }
                }
            }
        }
    }
}
