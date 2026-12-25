//! A cached source-row decision, shared by SQL, MQ and redo delivery.
use crate::{cdcpb::event::Row, codec::Table, mq, mq_stream, pipeline, source, sql_batch, worker};
use anyhow::{ensure, Result};
use sqlx::MySqlConnection;
use std::borrow::Cow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Plan(u8);
impl Plan {
    pub const SKIP: Self = Self(0);
    pub const ORIGINAL: Self = Self(1);
    pub fn split(delete: bool, insert: bool) -> Self {
        Self((u8::from(delete) << 1) | (u8::from(insert) << 2))
    }
    pub fn bits(self) -> u8 {
        self.0
    }
    pub fn from_bits(bits: u8) -> Result<Self> {
        ensure!(
            matches!(bits, 0 | 1 | 2 | 4 | 6),
            "invalid cached delivery plan"
        );
        Ok(Self(bits))
    }
    pub fn count(self) -> u64 {
        u64::from(self.0.count_ones())
    }
    pub fn is_empty(self) -> bool {
        self == Self::SKIP
    }
    pub fn original(self) -> bool {
        self == Self::ORIGINAL
    }
    pub(crate) fn has_split_delete(self) -> bool {
        self.0 & 2 != 0
    }
    pub(crate) fn has_deferred(self) -> bool {
        self.0 & 4 != 0
    }
    /// Raw rows and split DELETEs precede every deferred split INSERT in T.
    pub fn emitted(self, row: &Row, deferred: bool) -> Option<Cow<'_, Row>> {
        if self.original() {
            return (!deferred).then_some(Cow::Borrowed(row));
        }
        let bit = if deferred { 4 } else { 2 };
        (self.0 & bit != 0).then(|| Cow::Owned(Self::part(row, deferred)))
    }
    pub fn part(row: &Row, insert: bool) -> Row {
        Row {
            start_ts: row.start_ts,
            commit_ts: row.commit_ts,
            r#type: row.r#type,
            generation: row.generation,
            op_type: if insert { 1 } else { 2 },
            key: row.key.clone(),
            value: if insert {
                row.value.clone()
            } else {
                Vec::new()
            },
            old_value: if insert {
                Vec::new()
            } else {
                row.old_value.clone()
            },
        }
    }
}

pub(crate) async fn flush(
    down: &mut MySqlConnection,
    table: &Table,
    ts: u64,
    pipeline: &mut pipeline::Pipeline,
    control: &mut worker::Control,
    pd: &mut source::Pd,
    jobs: &Table,
) -> Result<()> {
    let feed = pipeline.feed.clone();
    let old = pipeline.checkpoint;
    ensure!(ts >= old, "checkpoint cannot move backwards");
    if control.mq.is_none() {
        if pipeline.store.next_stamp(old, ts).await?.is_none() {
            return Ok(());
        }
        let refs = [table];
        let mut batch = crate::sql_writer::Rows {
            children: None,
            feed: &feed,
            checkpoint: old,
            end: ts,
            tables: &refs,
            jobs,
            pipeline,
            catalog: None,
            snapshot: false,
            catalog_check: crate::sql_writer::CatalogCheck::PostFlush {
                check_catalog: false,
            },
        };
        // The single-table API also reads windows spanning multiple commits.
        // Preserve the same source transaction boundaries as catalog dispatch.
        if control.ordered_transactions {
            return batch.transact_ordered(down, control, pd).await;
        }
        crate::sql_writer::transact(
            down,
            &mut batch,
            crate::sql_writer::Session {
                child_hash: None,
                feed: &feed,
                checkpoint: old,
                end: Some(ts),
            },
            control,
            pd,
        )
        .await?;
        return Ok(());
    }
    control.synced_ts = 0;
    mq_stream::stream(&[table], jobs, pipeline, old, ts, control, pd).await?;
    if let Some(mq) = &control.mq {
        let names = mq::checkpoint::names(&[table]);
        mq.resolved(ts, &names).await?;
    }
    control
        .stats
        .last_synced_ts
        .fetch_max(control.synced_ts, std::sync::atomic::Ordering::Relaxed);
    Ok(())
}

/// Scan the source transaction twice for SQL: every old key is removed before
/// inserting any replacement, including when a key swap crosses batch/partition
/// boundaries. The caller holds one SQL transaction.
pub(crate) async fn stream_rows(
    down: &mut MySqlConnection,
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut pipeline::Pipeline,
    ts: u64,
    control: &mut worker::Control,
    pd: &mut source::Pd,
) -> Result<u64> {
    if control.mq.is_none() {
        // The caller checks accepted TiDB DDL jobs before beginning this batch.
        return sql_batch::stream(down, tables, jobs, pipeline, ts, control, pd).await;
    }
    mq_stream::stream(
        tables,
        jobs,
        pipeline,
        ts.saturating_sub(1),
        ts,
        control,
        pd,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deferred_insert_never_keeps_an_old_image_and_partial_plans_preserve_metadata() {
        let row = Row {
            start_ts: 10,
            commit_ts: 20,
            r#type: 3,
            op_type: 1,
            key: vec![1],
            value: vec![2],
            old_value: vec![3],
            generation: 7,
        };
        for bits in [0, 1, 2, 4, 6] {
            let plan = Plan::from_bits(bits).unwrap();
            let parts = [plan.emitted(&row, false), plan.emitted(&row, true)];
            assert_eq!(parts.iter().flatten().count() as u64, plan.count());
            assert_eq!(plan.has_deferred(), parts[1].is_some());
            for part in parts.iter().flatten() {
                assert_eq!(
                    (part.start_ts, part.commit_ts, part.r#type, part.generation),
                    (10, 20, 3, 7)
                );
                assert_eq!(part.key, row.key);
                if !plan.original() {
                    assert!(part.value.is_empty() != part.old_value.is_empty());
                }
            }
        }
        for bits in [3, 5, 7, 255] {
            assert!(Plan::from_bits(bits).is_err());
        }
    }
}
