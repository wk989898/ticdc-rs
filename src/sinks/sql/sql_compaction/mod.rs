//! Complete-event windows and native same-handle row compaction.
use crate::{
    codec::Table,
    sql_batch::{Kind, Row, Spec},
};
use anyhow::{ensure, Result};
use std::collections::HashMap;
mod stream;
#[cfg(test)]
include!("inline_tests.rs");
pub(crate) use stream::stream;

/// SQL can combine resolved transactions only before the next foreign/DDL row.
pub(crate) async fn batch_end(
    tables: &[&Table],
    first: u64,
    upper: u64,
    store: &mut crate::sorter::Store,
) -> Result<u64> {
    let prefixes = tables
        .iter()
        .flat_map(|table| table.physical.iter())
        .map(|id| {
            let mut prefix = b"t".to_vec();
            prefix.extend_from_slice(&((*id as u64) ^ (1 << 63)).to_be_bytes());
            prefix.extend_from_slice(b"_r");
            prefix
        })
        .collect::<Vec<_>>();
    if prefixes.is_empty() {
        return Ok(first);
    }
    Ok(store
        .first_outside(first, upper, &prefixes)
        .await?
        .map_or(upper, |stop| if stop == first { first } else { stop - 1 }))
}

pub(crate) struct Change {
    pub kind: Kind,
    pub before: Vec<u8>,
    pub after: Vec<u8>,
    pub row: Row,
}
impl Change {
    fn split_update(self) -> (Self, Self) {
        (
            Self {
                kind: Kind::Delete,
                before: self.before,
                after: Vec::new(),
                row: Row {
                    keys: self.row.keys,
                    values: Vec::new(),
                    audit: None,
                },
            },
            Self {
                kind: Kind::Insert,
                before: Vec::new(),
                after: self.after,
                row: Row {
                    keys: Vec::new(),
                    values: self.row.values,
                    audit: self.row.audit,
                },
            },
        )
    }
}

pub(crate) struct Event {
    pub commit: u64,
    pub replicating: u64,
    pub rows: Vec<Change>,
}
impl Event {
    fn safe(&self, forced: bool, error_safe: bool) -> bool {
        forced || error_safe || self.commit < self.replicating
    }
}
pub(crate) struct Prepared {
    pub normal: bool,
    pub safe: bool,
    pub rows: Vec<Change>,
}

pub(crate) fn uniform(events: &[Event], forced: bool) -> bool {
    forced
        || events.first().is_some_and(|first| {
            events.iter().all(|event| {
                (event.commit > event.replicating) == (first.commit > first.replicating)
            })
        })
}

enum Compacted {
    Rows(Vec<Change>),
    Collision(Vec<Change>),
}
fn hash(key: &[u8]) -> u32 {
    key.iter().fold(2_166_136_261, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(16_777_619)
    })
}
fn safe(rows: Vec<Change>) -> Result<Compacted> {
    // A hash collision makes the native writer retain each complete event.
    // Check before consuming rows so that fallback keeps all event boundaries.
    let mut keys = HashMap::<u32, &[u8]>::new();
    let mut collision = false;
    'scan: for change in &rows {
        for key in [
            (change.kind != Kind::Insert).then_some(change.before.as_slice()),
            (change.kind != Kind::Delete).then_some(change.after.as_slice()),
        ]
        .into_iter()
        .flatten()
        {
            ensure!(!key.is_empty(), "empty SQL compaction handle");
            if let Some(previous) = keys.insert(hash(key), key) {
                if previous != key {
                    collision = true;
                    break 'scan;
                }
            }
        }
    }
    drop(keys);
    if collision {
        return Ok(Compacted::Collision(rows));
    }
    let mut last = HashMap::<u32, Change>::new();
    let mut insert = |change: Change| -> Result<()> {
        let key = if change.kind == Kind::Delete {
            &change.before
        } else {
            &change.after
        };
        let kind = change.kind;
        if let Some(previous) = last.insert(hash(key), change) {
            ensure!(
                previous.kind != kind,
                "invalid consecutive SQL compaction row types"
            );
        }
        Ok(())
    };
    for change in rows {
        if change.kind != Kind::Update {
            insert(change)?;
            continue;
        }
        let (delete, insert_row) = change.split_update();
        insert(delete)?;
        insert(insert_row)?;
    }
    // Go map order is unspecified. Stable hash order makes local replay and
    // traces reproducible without changing the selected rows or SQL phases.
    let mut last = last.into_iter().collect::<Vec<_>>();
    last.sort_unstable_by_key(|(hash, _)| *hash);
    Ok(Compacted::Rows(
        last.into_iter().map(|(_, row)| row).collect(),
    ))
}
fn ordinary(rows: Vec<Change>) -> Result<Compacted> {
    let mut rows = rows.into_iter().map(Some).collect::<Vec<_>>();
    loop {
        let mut changed = false;
        for i in 0..rows.len() {
            let Some(first) = rows[i].as_ref() else {
                continue;
            };
            if first.kind == Kind::Delete {
                continue;
            }
            if first.kind == Kind::Update {
                ensure!(
                    first.before == first.after,
                    "SQL compaction UPDATE changes its handle"
                );
            }
            for j in i + 1..rows.len() {
                let Some(next) = rows[j].as_ref() else {
                    continue;
                };
                let first = rows[i].as_ref().unwrap();
                if next.kind == Kind::Update && first.kind == Kind::Insert {
                    ensure!(
                        next.before == next.after,
                        "SQL compaction UPDATE changes its handle"
                    );
                }
                let next_key = if next.kind == Kind::Insert {
                    &next.after
                } else {
                    &next.before
                };
                if first.after != *next_key {
                    continue;
                }
                let kinds = (first.kind, next.kind);
                ensure!(
                    next.kind != Kind::Insert,
                    "invalid same-key SQL compaction INSERT"
                );
                match kinds {
                    (Kind::Insert, Kind::Delete) => rows[i] = None,
                    (Kind::Insert, Kind::Update) => {
                        rows[i] = None;
                        let next = rows[j].as_mut().unwrap();
                        next.kind = Kind::Insert;
                        next.before.clear();
                        next.row.keys.clear();
                    }
                    (Kind::Update, Kind::Delete) => {
                        rows[j] = None;
                        let first = rows[i].as_mut().unwrap();
                        first.kind = Kind::Delete;
                        first.after.clear();
                        first.row.values.clear();
                        first.row.audit = None;
                    }
                    (Kind::Update, Kind::Update) => {
                        ensure!(
                            next.before == next.after,
                            "SQL compaction UPDATE changes its handle"
                        );
                        // Pinned native code keeps the later UPDATE preimage.
                        rows[i] = None;
                    }
                    _ => unreachable!(),
                }
                changed = true;
                break;
            }
        }
        if !changed {
            return Ok(Compacted::Rows(rows.into_iter().flatten().collect()));
        }
        rows.retain(Option::is_some);
    }
}

fn prepare_event(
    event: Event,
    table: &Table,
    spec: &Spec,
    forced: bool,
    error_safe: bool,
) -> Prepared {
    let normal = !spec.eligible(table, event.rows.len() as u64);
    let safe = if normal {
        event.safe(forced, error_safe)
    } else {
        forced || error_safe || event.commit <= event.replicating
    };
    let mut rows = event.rows;
    if safe && !normal {
        let mut rewritten = Vec::with_capacity(rows.len());
        for change in rows {
            if change.kind == Kind::Update {
                let (delete, insert) = change.split_update();
                rewritten.extend([delete, insert]);
            } else {
                rewritten.push(change);
            }
        }
        rows = rewritten;
    }
    Prepared { normal, safe, rows }
}

pub(crate) fn prepare(
    events: Vec<Event>,
    table: &Table,
    spec: &Spec,
    forced: bool,
    error_safe: bool,
    eligible: Option<bool>,
) -> Result<Vec<Prepared>> {
    let count = events.iter().map(|event| event.rows.len() as u64).sum();
    if !eligible.unwrap_or_else(|| spec.eligible(table, count) && uniform(&events, forced)) {
        return Ok(events
            .into_iter()
            .map(|event| Prepared {
                normal: true,
                safe: event.safe(forced, error_safe),
                rows: event.rows,
            })
            .collect());
    }
    let mut output = Vec::new();
    let mut pending = events.into_iter().peekable();
    while let Some(first) = pending.next() {
        let mut window = vec![first];
        let mut count = window[0].rows.len();
        while pending
            .peek()
            .is_some_and(|next| count.saturating_add(next.rows.len()) <= spec.max_rows)
        {
            let next = pending.next().unwrap();
            count += next.rows.len();
            window.push(next);
        }
        let in_safe = window[0].safe(forced, error_safe);
        if window.len() == 1 {
            output.push(Prepared {
                normal: false,
                safe: in_safe,
                rows: window.pop().unwrap().rows,
            });
            continue;
        }
        let lengths = window
            .iter()
            .map(|event| event.rows.len())
            .collect::<Vec<_>>();
        let rows = window
            .iter_mut()
            .flat_map(|event| std::mem::take(&mut event.rows))
            .collect();
        let compacted = if in_safe {
            safe(rows)?
        } else {
            ordinary(rows)?
        };
        match compacted {
            Compacted::Rows(rows) => output.push(Prepared {
                normal: false,
                safe: in_safe,
                rows,
            }),
            Compacted::Collision(rows) => {
                let mut rows = rows.into_iter();
                for (event, length) in window.into_iter().zip(lengths) {
                    output.push(Prepared {
                        normal: false,
                        safe: event.safe(forced, error_safe),
                        rows: rows.by_ref().take(length).collect(),
                    });
                }
            }
        }
    }
    Ok(output)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod pinned_go_eligibility_tests;
