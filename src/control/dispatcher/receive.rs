//! Collect the verified row prefix before acquiring a downstream session.
use super::*;
use crate::{pipeline::Pipeline, sql_compaction::PlannedRows, sql_writer::Schedule};
use std::collections::HashMap;

pub(super) struct ReceivedRows {
    pub count: usize,
    pub traffic_bytes: u64,
    pub stamps: Vec<u64>,
    pub touched: BTreeSet<i64>,
    pub physical: HashMap<i64, usize>,
    pub schedule: Option<Schedule>,
    pub inserts: Option<PlannedRows>,
    pub prepare: Option<transactions::Prepare>,
}

pub(super) struct Receiver<'a> {
    pub header: &'a Header,
    pub tables: &'a [Arc<Table>],
    pub jobs: &'a Table,
    pub config: &'a Config,
}

impl Receiver<'_> {
    /// A local reader supplies its own pages. Remote frames start with the
    /// already-read first payload. A prepare marker defers EOF to SQL admission.
    pub async fn rows(
        self,
        frames: &mut Frames<axum::body::BodyDataStream>,
        first: Option<Bytes>,
        pipeline: &mut Pipeline,
        control: &mut Control,
    ) -> Result<ReceivedRows> {
        let Self {
            header,
            tables,
            jobs,
            config,
        } = self;
        let ordered = header.operation.ordered();
        let local = first.is_none();
        let sql = config.mq.is_none();
        let memory_quota_bytes = config.sorter.memory_quota_bytes;
        let mut prepare = None;
        let mut next = first;
        let mut pages = local::Pages::default();
        let mut after = ReceiveOrder {
            commit: header.checkpoint,
            ..Default::default()
        };
        let mut count = 0;
        let mut traffic_bytes = 0_u64;
        let mut schedule = match header.operation {
            Operation::Transactions { writer } => Some(crate::sql_writer::Schedule::new(
                writer,
                memory_quota_bytes,
                control.sql_transport.transaction_dispatchers(),
            )),
            _ => None,
        };
        // Reuse rows already validated by this local span. A partial
        // cache must never stand in for the ordered assignment.
        let mut inserts = (local
            && matches!(header.operation, Operation::Span { block: None, .. }))
        .then(|| crate::sql_compaction::PlannedRows::for_inserts(control))
        .flatten();
        let mut stamps = Vec::new();
        let mut start_ts = 0;
        let mut touched = BTreeSet::new();
        let physical = Table::record_table_index(tables.iter().map(Arc::as_ref));
        let mut pending = crate::sorter::receive::Batch::new(&pipeline.store);
        loop {
            let rows = if local {
                pages.next(pipeline, header, jobs, control).await?
            } else {
                None
            };
            let entries = if let Some(rows) = rows {
                rows
            } else {
                let bytes = match next.take() {
                    Some(first) => first,
                    None => frames.next(MAX_FRAME).await?,
                };
                if bytes.is_empty() {
                    break;
                }
                if schedule.is_some() {
                    prepare = transactions::Prepare::parse(&bytes)?;
                    if prepare.is_some() {
                        break;
                    }
                }
                ensure!(!local, "unexpected data after local reader");
                crate::cdcpb::event::Entries::decode(bytes)?.entries
            };
            ensure!(!entries.is_empty(), "empty dispatcher row batch");
            for row in entries {
                ensure!(
                    row.r#type == crate::cdcpb::event::LogType::Committed as i32
                        && row.start_ts > 0
                        && row.start_ts < row.commit_ts
                        && row.commit_ts > header.after.unwrap_or(header.checkpoint)
                        && row.commit_ts <= header.ts,
                    "invalid dispatcher row or order"
                );
                if let Operation::Span { route, .. } = &header.operation {
                    ensure!(
                        route.span.contains(&row.key),
                        "sink dispatcher row is outside its owned range"
                    );
                }
                if let Operation::Parallel { commits, .. } = &header.operation {
                    ensure!(
                        commits.binary_search(&row.commit_ts).is_ok(),
                        "parallel dispatcher contains a different source commit"
                    );
                }
                if ordered {
                    if local {
                        // The local view has no receiver index to hash. Check each
                        // strictly ordered row against Metadata, then check cardinality.
                        pipeline.store.check_local_row(&row)?;
                    }
                    ensure!(
                        if row.commit_ts == after.commit {
                            row.start_ts == start_ts
                        } else {
                            stamps.len() < crate::sorter::ORDERED_COMMITS
                        },
                        "invalid ordered transaction group"
                    );
                    start_ts = row.start_ts;
                }
                let new_commit = row.commit_ts != after.commit;
                receive_order(&row, &mut after)?;
                let index = Table::record_table_id(&row.key)
                    .and_then(|id| physical.get(&id))
                    .context("invalid dispatcher row or order")?;
                if let Some(plan) = &mut schedule {
                    plan.observe(row.commit_ts, *index, &row.key);
                }
                touched.insert(tables[*index].id);
                traffic_bytes = traffic_bytes.saturating_add(row.encoded_len() as u64);
                // receive_order rejects decreasing commit timestamps.
                if new_commit {
                    stamps.push(row.commit_ts);
                }
                if !local {
                    pending.push(&mut pipeline.store, row).await?;
                } else if let Some(plan) = &mut schedule {
                    plan.keep_local(row);
                } else if let Some(cache) = &mut inserts {
                    if !cache.keep_insert(row, control) {
                        inserts = None;
                    }
                }
                count += 1;
            }
        }
        if prepare.is_none() {
            frames.finish().await?;
        }
        if local {
            let span = match &header.operation {
                Operation::Span { route, .. } => Some(route.span.clone()),
                _ => None,
            };
            pipeline
                .store
                .dispatch_view(span, jobs.prefix.clone(), stamps.clone())?;
        } else {
            pending.flush(&mut pipeline.store).await?;
        }
        if ordered {
            ensure!(
                stamps.last() == Some(&header.ts),
                "incomplete ordered window"
            );
            // The terminal frame and final TSO alone cannot detect a
            // missing middle transaction or one missing table in a commit.
            let expected = header.verify_ordered_rows(&mut pipeline.store, &jobs.prefix)?;
            ensure!(count == expected, "incomplete ordered dispatcher row set");
        }
        if sql
            && !(local && count == 0)
            && (ordered || matches!(header.operation, Operation::Span { block: None, .. }))
        {
            pipeline.store.reuse_delivery_pages();
        }
        if let Operation::Parallel { commits, .. } = &header.operation {
            ensure!(
                &stamps == commits,
                "parallel dispatcher is missing a source commit"
            );
        }
        ensure!(
            count > 0
                || matches!(
                    header.operation,
                    Operation::Ddl { .. } | Operation::Span { .. }
                ),
            "empty dispatcher transaction"
        );

        Ok(ReceivedRows {
            count,
            traffic_bytes,
            stamps,
            touched,
            physical,
            schedule,
            inserts,
            prepare,
        })
    }
}
