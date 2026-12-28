//! A validated view over TiDB's two sorted column ID runs (present, NULL).
//! Offsets borrow the input. Non-canonical, unsorted rows use the checked map.
use super::{take, RowChecksum};
use anyhow::{ensure, Result};
use std::collections::HashMap;

#[derive(Clone, Copy)]
struct Ids<'a> {
    raw: &'a [u8],
    large: bool,
}
impl Ids<'_> {
    fn len(self) -> usize {
        if self.large {
            self.raw.len() / 4
        } else {
            self.raw.len()
        }
    }

    fn at(self, i: usize) -> u32 {
        if self.large {
            u32::from_le_bytes(self.raw[i * 4..i * 4 + 4].try_into().unwrap())
        } else {
            u32::from(self.raw[i])
        }
    }

    fn find(self, id: u32) -> Option<usize> {
        let mut hi = self.len();
        if hi == 0 {
            return None;
        }
        // Dense IDs include most tables without dropped or NULL columns.
        let pos = id.checked_sub(self.at(0))? as usize;
        if pos < hi && self.at(pos) == id {
            return Some(pos);
        }
        let mut lo = 0;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.at(mid).cmp(&id) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }
}

/// Sequential lookup over the independently sorted present and NULL runs.
/// DDL can reorder columns. An out-of-order lookup must not rewind either run.
#[derive(Default)]
pub(super) struct Cursor {
    present: usize,
    nulls: usize,
    high: u64,
}

pub(super) struct View<'a> {
    present: Ids<'a>,
    nulls: Ids<'a>,
    offsets: &'a [u8],
    data: &'a [u8],
}

impl<'a> View<'a> {
    pub(super) fn parse(input: &'a [u8]) -> Result<(Self, Option<RowChecksum<'a>>)> {
        let mut raw = input;
        let header = take(&mut raw, 6)?;
        ensure!(
            header[0] == 128,
            "requires TiDB row format v2 (tidb_row_format_version=2)"
        );
        ensure!(header[1] & !3 == 0, "unknown rowcodec flags");
        let count = u16::from_le_bytes(header[2..4].try_into()?) as usize;
        let nulls = u16::from_le_bytes(header[4..6].try_into()?) as usize;
        let large = header[1] & 1 != 0;
        let width = if large { 4 } else { 1 };
        let present = Ids {
            raw: take(&mut raw, count * width)?,
            large,
        };
        let nulls = Ids {
            raw: take(&mut raw, nulls * width)?,
            large,
        };
        let offsets = take(&mut raw, count * if large { 4 } else { 2 })?;
        let view = Self {
            present,
            nulls,
            offsets,
            data: raw,
        };
        let mut start = 0;
        for i in 1..=count {
            let end = view.offset(i);
            ensure!(end >= start && end <= raw.len(), "invalid rowcodec offset");
            start = end;
        }
        let trailer = &raw[start..];
        let checksum = if header[1] & 2 != 0 {
            ensure!(
                !trailer.is_empty() && trailer[0] & 7 <= 2,
                "invalid row checksum header"
            );
            ensure!(
                trailer.len() == if trailer[0] & 8 != 0 { 9 } else { 5 },
                "invalid row checksum length"
            );
            Some(RowChecksum {
                version: trailer[0] & 7,
                prefix: &input[..input.len() - trailer.len() + 1],
                current: u32::from_le_bytes(trailer[1..5].try_into()?),
                extra: (trailer.len() == 9)
                    .then(|| u32::from_le_bytes(trailer[5..9].try_into().unwrap())),
            })
        } else {
            ensure!(trailer.is_empty(), "unexpected rowcodec trailing data");
            None
        };

        Ok((view, checksum))
    }

    fn offset(&self, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        if self.present.large {
            u32::from_le_bytes(self.offsets[n * 4 - 4..n * 4].try_into().unwrap()) as usize
        } else {
            u16::from_le_bytes(self.offsets[n * 2 - 2..n * 2].try_into().unwrap()) as usize
        }
    }

    fn cell(&self, i: usize) -> &'a [u8] {
        &self.data[self.offset(i)..self.offset(i + 1)]
    }

    // Merge both runs to rule out duplicates across the NULL boundary too.
    pub(super) fn ordered(&self) -> bool {
        let (mut i, mut j) = (0, 0);
        let mut last = None;
        while i < self.present.len() || j < self.nulls.len() {
            let id = if j == self.nulls.len()
                || (i < self.present.len() && self.present.at(i) < self.nulls.at(j))
            {
                i += 1;
                self.present.at(i - 1)
            } else {
                j += 1;
                self.nulls.at(j - 1)
            };
            if last.is_some_and(|prev| id <= prev) {
                return false;
            }
            last = Some(id);
        }
        true
    }

    pub(super) fn get(&self, id: u64) -> Option<Option<&'a [u8]>> {
        let id = u32::try_from(id).ok()?;
        if let Some(i) = self.present.find(id) {
            return Some(Some(self.cell(i)));
        }
        self.nulls.find(id).map(|_| None)
    }

    #[inline]
    pub(super) fn next_cell(&self, cursor: &mut Cursor, id: u64) -> Option<Option<&'a [u8]>> {
        if id <= cursor.high {
            return self.get(id);
        }
        cursor.high = id;
        let id = u32::try_from(id).ok()?;
        while cursor.present < self.present.len() {
            let i = cursor.present;
            let current = self.present.at(i);
            if current > id {
                break;
            }
            cursor.present += 1;
            if current == id {
                return Some(Some(self.cell(i)));
            }
        }
        while cursor.nulls < self.nulls.len() {
            let current = self.nulls.at(cursor.nulls);
            if current > id {
                break;
            }
            cursor.nulls += 1;
            if current == id {
                return Some(None);
            }
        }
        None
    }

    pub(super) fn materialize(&self) -> Result<HashMap<u64, Option<&'a [u8]>>> {
        let mut values = HashMap::with_capacity(self.present.len() + self.nulls.len());
        for i in 0..self.present.len() {
            ensure!(
                values
                    .insert(u64::from(self.present.at(i)), Some(self.cell(i)))
                    .is_none(),
                "duplicate column id"
            );
        }
        for i in 0..self.nulls.len() {
            ensure!(
                values.insert(u64::from(self.nulls.at(i)), None).is_none(),
                "duplicate column id"
            );
        }
        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{user_row, RowValues};
    use super::*;
    #[test]
    fn mixed_runs_keep_null_empty_and_missing_distinct() -> Result<()> {
        for large in [false, true] {
            let mut input = vec![128, u8::from(large), 3, 0, 2, 0];
            let last = if large { u32::MAX } else { 255 };
            for id in [1u32, 5, last, 2, 8] {
                input.extend_from_slice(&id.to_le_bytes()[..if large { 4 } else { 1 }]);
            }
            for offset in [1u32, 1, 3] {
                input.extend_from_slice(&offset.to_le_bytes()[..if large { 4 } else { 2 }]);
            }
            input.extend_from_slice(b"abc");
            let row = user_row(&input)?;
            assert!(matches!(row, RowValues::View(_)));
            assert_eq!(row.get(&1), Some(Some(&b"a"[..])));
            assert_eq!(row.get(&2), Some(None));
            assert_eq!(row.get(&3), None);
            assert_eq!(row.get(&5), Some(Some(&b""[..])));
            assert_eq!(row.get(&8), Some(None));
            assert_eq!(row.get(&u64::from(last)), Some(Some(&b"bc"[..])));
            assert_eq!(row.get(&u64::MAX), None);
            for end in 1..input.len() {
                assert!(user_row(&input[..end]).is_err());
            }
        }
        Ok(())
    }

    #[test]
    fn cursor_matches_random_access_across_gaps_and_reordered_columns() -> Result<()> {
        for large in [false, true] {
            let mut raw = vec![128, u8::from(large), 4, 0, 3, 0];
            for id in [2u32, 5, 9, 20, 1, 6, 10] {
                raw.extend_from_slice(&id.to_le_bytes()[..if large { 4 } else { 1 }]);
            }
            for end in [1u32, 1, 3, 4] {
                raw.extend_from_slice(&end.to_le_bytes()[..if large { 4 } else { 2 }]);
            }
            raw.extend_from_slice(b"abcd");
            let (view, _) = View::parse(&raw)?;
            for ids in [
                vec![0, 1, 2, 3, 4, 5, 6, 9, 10, 20, 21],
                vec![5, 1, 2, 5, 6, 6, 8, 10, 9, 20, 1],
                vec![9, 6, 10, 19, u64::MAX, 20, 2],
            ] {
                let mut cursor = Cursor::default();
                for id in ids {
                    assert_eq!(view.next_cell(&mut cursor, id), view.get(id));
                }
            }
        }
        Ok(())
    }

    #[test]
    fn unsorted_rows_fall_back_but_duplicate_ids_and_bad_offsets_fail() -> Result<()> {
        let mut raw = [128, 0, 2, 0, 1, 0, 5, 1, 3, 1, 0, 2, 0, 42, 43];
        let row = user_row(&raw)?;
        assert!(matches!(row, RowValues::Current(_)));
        assert_eq!(row.get(&1), Some(Some(&[43][..])));
        raw[6] = 1;
        raw[7] = 5;
        raw[8] = 5;
        assert!(user_row(&raw).is_err());
        raw[8] = 3;
        raw[7] = 1;
        assert!(user_row(&raw).is_err());
        raw[7] = 5;
        raw[11] = 0;
        assert!(user_row(&raw).is_err());
        Ok(())
    }
}
