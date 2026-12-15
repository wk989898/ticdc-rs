//! Bounded MQ delivery windows. Keep every commit and its two emission phases;
//! only transport calls are combined. The caller owns durable acknowledgement.
use crate::{
    cdcpb::event::Row,
    codec::Table,
    pipeline::Pipeline,
    source::Pd,
    worker::{Control, Stopped},
};
use anyhow::{ensure, Context, Result};
use prost::Message;
use std::{collections::HashMap, future::Future};

// A bounded in-order buffer for Kafka Open Protocol and Pulsar. Kafka
// batches by partition; Pulsar pipelines receipts across these same groups.
#[derive(Default)]
struct BrokerBuffer {
    groups: Vec<(usize, Vec<Row>)>,
    rows: usize,
    bytes: usize,
}

impl BrokerBuffer {
    fn full_with(&self, rows: &[Row], limit: usize) -> bool {
        !self.groups.is_empty()
            && (self.rows.saturating_add(rows.len()) > 256
                || self
                    .bytes
                    .saturating_add(rows.iter().map(Message::encoded_len).sum::<usize>())
                    > limit)
    }
    fn push(&mut self, table: usize, rows: Vec<Row>) {
        self.rows += rows.len();
        self.bytes += rows.iter().map(Message::encoded_len).sum::<usize>();
        self.groups.push((table, rows));
    }
    fn take(&mut self) -> Vec<(usize, Vec<Row>)> {
        std::mem::take(self).groups
    }
}

pub(crate) async fn stream(
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut Pipeline,
    after: u64,
    end: u64,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<u64> {
    let started = std::time::Instant::now();
    control.sink_batch_bytes = 0;
    let result = deliver(tables, jobs, pipeline, after, end, control, pd).await;
    if !result.as_ref().is_err_and(|error| error.is::<Stopped>()) {
        if control.broker_sink {
            crate::ticdc_metrics::sink::record_broker(control, &pipeline.feed, &result);
        }
        control.stats.telemetry.record(
            "message_sink",
            started.elapsed(),
            result.is_ok(),
            result.as_ref().copied().unwrap_or(0),
            0,
        );
    }
    result
}

async fn deliver(
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut Pipeline,
    after: u64,
    end: u64,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<u64> {
    let mq = control.mq.clone().context("missing MQ sink")?;
    if mq.supports_rows_window() {
        let limit = control.sorter.batch_bytes();
        let buffer = std::sync::Arc::new(tokio::sync::Mutex::new(BrokerBuffer::default()));
        let applied = stream_with(
            tables,
            jobs,
            pipeline,
            after,
            end,
            control,
            pd,
            |index, rows| {
                let buffer = buffer.clone();
                let sink = mq.clone();
                async move {
                    let mut pending = buffer.lock().await;
                    if pending.full_with(&rows, limit) {
                        sink.rows_window(tables, pending.take()).await?;
                    }
                    pending.push(index, rows);
                    Ok(())
                }
            },
        )
        .await?;
        if control.stopped() {
            return Err(Stopped.into());
        }
        mq.rows_window(tables, buffer.lock().await.take()).await?;
        return Ok(applied);
    }
    stream_with(
        tables,
        jobs,
        pipeline,
        after,
        end,
        control,
        pd,
        move |index, rows| {
            let mq = mq.clone();
            async move { mq.rows(tables[index], &rows).await }
        },
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stream_with<F, Fut>(
    tables: &[&Table],
    jobs: &Table,
    pipeline: &mut Pipeline,
    mut after: u64,
    end: u64,
    control: &mut Control,
    pd: &mut Pd,
    mut emit: F,
) -> Result<u64>
where
    F: FnMut(usize, Vec<Row>) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    ensure!(after <= end, "MQ delivery window regressed");
    let physical = tables
        .iter()
        .enumerate()
        .flat_map(|(i, t)| t.physical.iter().map(move |id| (*id, i)))
        .collect::<HashMap<_, _>>();
    let limit = control.sorter.batch_bytes();
    let mut table = 0;
    let mut pending = Vec::<Row>::new();
    let mut bytes = 0usize;
    let mut applied = 0;
    while let Some(ts) = pipeline.store.next_stamp(after, end).await? {
        // Raw events and split deletes in T precede its deferred split inserts.
        // Finish both phases before considering any event in a later commit.
        let mut has_deferred = false;
        for phase in [false, true] {
            if phase && !has_deferred {
                break;
            }
            let mut cursor = Vec::new();
            loop {
                if control.stopped() {
                    return Err(Stopped.into());
                }
                control
                    .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                    .await?;
                let rows = pipeline.store.batch(ts, &cursor, None).await?;
                if rows.is_empty() {
                    break;
                }
                cursor = rows.last().unwrap().key.clone();
                let mut routed = Vec::with_capacity(rows.len());
                for row in &rows {
                    if row.key.starts_with(&jobs.prefix) {
                        continue;
                    }
                    ensure!(row.key.len() >= 11, "invalid record key");
                    let id = (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64;
                    let index = *physical
                        .get(&id)
                        .context("row is outside subscribed table spans")?;
                    routed.push((index, row));
                }
                let page = routed
                    .iter()
                    .map(|&(index, row)| (tables[index], row))
                    .collect::<Vec<_>>();
                let plans = control
                    .event_filter
                    .plan_page(
                        &page,
                        &mut pipeline.store,
                        &control.integrity,
                        &control.upstream,
                        control.output_raw_change_event,
                    )
                    .await?;
                for ((index, row), plan) in routed.into_iter().zip(plans) {
                    if !phase {
                        has_deferred |= plan.has_deferred();
                        if !plan.is_empty() {
                            control.synced_ts = control.synced_ts.max(row.commit_ts);
                        }
                        applied += plan.count();
                    }
                    if let Some(part) = plan.emitted(row, phase) {
                        let size = part.encoded_len();
                        control.sink_batch_bytes = control.sink_batch_bytes.saturating_add(size as u64);
                        if !pending.is_empty()
                            && (table != index
                                || pending.len() == 256
                                || bytes.saturating_add(size) > limit)
                        {
                            emit(table, std::mem::take(&mut pending)).await?;
                            if control.stopped() {
                                return Err(Stopped.into());
                            }
                            bytes = 0;
                        }
                        table = index;
                        pending.push(part.into_owned());
                        bytes = bytes.saturating_add(size);
                    }
                }
            }
        }
        after = ts;
    }
    if control.stopped() {
        return Err(Stopped.into());
    }
    if !pending.is_empty() {
        emit(table, pending).await?;
    }
    Ok(applied)
}

#[cfg(test)]
mod tests;
