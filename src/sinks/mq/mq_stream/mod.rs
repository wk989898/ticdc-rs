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
    after: u64,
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
    let mut window = crate::sorter::ScanWindow::new(Some(after), end);
    let mut buffered = Vec::<Row>::new().into_iter().peekable();
    loop {
        if buffered.peek().is_none() {
            let Some(rows) = window.next(&mut pipeline.store, None).await? else {
                break;
            };
            buffered = rows.into_iter().peekable();
        }
        let ts = buffered.peek().unwrap().commit_ts;
        // Raw events and split deletes in T precede its deferred split inserts.
        // Finish both phases before considering any event in a later commit.
        let mut has_deferred = false;
        for phase in [false, true] {
            if phase && !has_deferred {
                break;
            }
            let mut deferred = crate::sorter::ScanWindow::new(ts.checked_sub(1), ts);
            loop {
                if control.stopped() {
                    return Err(Stopped.into());
                }
                control
                    .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                    .await?;
                let rows = if phase {
                    let Some(rows) = deferred.next(&mut pipeline.store, None).await? else {
                        break;
                    };
                    rows
                } else {
                    if buffered.peek().is_none() {
                        let Some(rows) = window.next(&mut pipeline.store, None).await? else {
                            break;
                        };
                        buffered = rows.into_iter().peekable();
                    }
                    if buffered.peek().unwrap().commit_ts != ts {
                        break;
                    }
                    let mut rows = Vec::new();
                    while let Some(row) = buffered.next_if(|r| r.commit_ts == ts) {
                        rows.push(row);
                    }
                    rows
                };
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
                        control.sink_batch_bytes =
                            control.sink_batch_bytes.saturating_add(size as u64);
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
mod tests {
    use super::*;
    use crate::delivery::Plan;
    use std::future::ready;

    fn prefix(id: u64) -> Vec<u8> {
        let mut key = b"t".to_vec();
        key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
        key.extend_from_slice(b"_r");
        key
    }
    fn row(table: u64, key: u64, ts: u64) -> Row {
        let mut raw = prefix(table);
        raw.extend_from_slice(&key.to_be_bytes());
        Row {
            key: raw,
            start_ts: ts - 1,
            commit_ts: ts,
            r#type: 3,
            op_type: 1,
            value: vec![42; 96],
            old_value: vec![21],
            ..Default::default()
        }
    }
    struct Fixture {
        _wire: crate::source::tests::Wire,
        pd: Pd,
        pipeline: Pipeline,
        tables: Vec<Table>,
        jobs: Table,
        _stop: tokio::sync::watch::Sender<bool>,
        control: Control,
        root: std::path::PathBuf,
    }
    impl Fixture {
        async fn new(events: Vec<(Row, Plan)>) -> Self {
            let wire = crate::source::tests::wire().await;
            let pd = Pd::connect(&format!("http://{}", wire.address))
                .await
                .unwrap();
            let root = std::env::temp_dir().join(format!("mq-window-{}", uuid::Uuid::new_v4()));
            let mut pipeline = Pipeline::new(
                [1],
                5,
                "mq-window",
                &root,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
            pipeline
                .push(
                    1,
                    Row {
                        r#type: 5,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            pipeline.resolve(&[1], 100);
            let fixture: serde_json::Value = serde_json::from_str(include_str!(
                "../../../../tests/fixtures/sql-compaction-native.json"
            ))
            .unwrap();
            let tables = [1, 2, 99]
                .into_iter()
                .map(|id| {
                    let mut schema = fixture["table"].clone();
                    schema["id"] = id.into();
                    schema["name"] =
                        serde_json::json!({"O":format!("table{id}"),"L":format!("table{id}")});
                    Table::from_value(&schema, "mq", "table").unwrap()
                })
                .collect::<Vec<_>>();
            let jobs = tables[2].clone();
            pipeline.store.begin().await.unwrap();
            for (row, plan) in events {
                pipeline.store.received(&row).await.unwrap();
                pipeline
                    .store
                    .set_delivery_plan(&row, plan.bits())
                    .await
                    .unwrap();
            }
            pipeline.store.finish().await.unwrap();
            let (stop, control) = Control::new(String::new());
            Self {
                _wire: wire,
                pd,
                pipeline,
                tables,
                jobs,
                _stop: stop,
                control,
                root,
            }
        }
        async fn close(self) {
            let root = self.root.clone();
            drop(self);
            std::fs::remove_dir_all(root).unwrap();
        }
    }
    #[tokio::test]
    async fn windows_preserve_commit_phases_table_switches_and_source_metadata() {
        let mut f = Fixture::new(vec![
            (row(1, 1, 10), Plan::split(true, true)),
            (row(1, 2, 10), Plan::split(true, true)),
            (row(1, 4, 11), Plan::split(false, true)),
            (row(1, 1, 20), Plan::ORIGINAL),
            (row(2, 1, 30), Plan::ORIGINAL),
            (row(1, 1, 40), Plan::ORIGINAL),
            (row(1, 3, 40), Plan::SKIP),
        ])
        .await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        let mut output = Vec::new();
        let mut calls = Vec::new();
        let applied = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            40,
            &mut f.control,
            &mut f.pd,
            |table, rows| {
                calls.push((table, rows.len()));
                output.extend(rows.into_iter().map(|r| (table, r)));
                ready(Ok(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(applied, 8);
        assert_eq!(calls, [(0, 6), (1, 1), (0, 1)]);
        assert_eq!(
            output
                .iter()
                .map(|(i, r)| (*i, r.commit_ts, r.op_type))
                .collect::<Vec<_>>(),
            [
                (0, 10, 2),
                (0, 10, 2),
                (0, 10, 1),
                (0, 10, 1),
                (0, 11, 1),
                (0, 20, 1),
                (1, 30, 1),
                (0, 40, 1)
            ]
        );
        assert!(output
            .iter()
            .all(|(_, r)| r.start_ts + 1 == r.commit_ts && r.r#type == 3));
        assert!(output[0].1.value.is_empty() && !output[0].1.old_value.is_empty());
        assert!(!output[2].1.value.is_empty() && output[2].1.old_value.is_empty());
        assert_eq!(f.pipeline.checkpoint, 5);
        assert_eq!(f.pipeline.store.first(40).await.unwrap(), Some(10));
        f.close().await;
    }
    #[tokio::test]
    async fn byte_bounded_delivery_and_failed_send_retain_the_entire_unacknowledged_window() {
        let events = (0..300)
            .map(|key| (row(1, key, 10 + key / 100), Plan::ORIGINAL))
            .collect();
        let mut f = Fixture::new(events).await;
        f.control.sorter.memory_quota_bytes = 8192;
        let refs = f.tables[..1].iter().collect::<Vec<_>>();
        let mut calls = 0;
        let result = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            20,
            &mut f.control,
            &mut f.pd,
            |_, rows| {
                calls += 1;
                assert!(rows.len() <= 256);
                assert!(rows.iter().map(Message::encoded_len).sum::<usize>() <= 2048);
                ready(if calls == 2 {
                    Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe).into())
                } else {
                    Ok(())
                })
            },
        )
        .await;
        assert!(result.unwrap_err().is::<std::io::Error>());
        assert_eq!(calls, 2);
        assert_eq!(f.pipeline.checkpoint, 5);
        assert_eq!(f.pipeline.store.first(20).await.unwrap(), Some(10));
        let mut output = Vec::new();
        let applied = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            20,
            &mut f.control,
            &mut f.pd,
            |_, rows| {
                output.extend(rows);
                ready(Ok(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(applied, 300);
        assert_eq!(output.len(), 300);
        assert!(output
            .windows(2)
            .all(|pair| pair[0].commit_ts <= pair[1].commit_ts));
        assert_eq!(f.pipeline.checkpoint, 5);
        f.pipeline.acknowledge(20).await.unwrap();
        assert_eq!(f.pipeline.store.first(20).await.unwrap(), None);
        drop(refs);
        f.close().await;
    }
    #[tokio::test]
    async fn stopping_during_delivery_does_not_emit_the_rest_or_acknowledge_it() {
        let mut f = Fixture::new(
            (0..300)
                .map(|key| (row(1, key, 10), Plan::ORIGINAL))
                .collect(),
        )
        .await;
        f.control.sorter.memory_quota_bytes = 8192;
        let refs = f.tables[..1].iter().collect::<Vec<_>>();
        let stop = f._stop.clone();
        let mut calls = 0;
        let result = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            20,
            &mut f.control,
            &mut f.pd,
            |_, _| {
                calls += 1;
                stop.send(true).unwrap();
                ready(Ok(()))
            },
        )
        .await;
        assert!(result.unwrap_err().is::<Stopped>());
        assert_eq!(calls, 1);
        assert_eq!(f.pipeline.checkpoint, 5);
        assert_eq!(f.pipeline.store.first(20).await.unwrap(), Some(10));
        drop(refs);
        f.close().await;
    }

    #[test]
    fn open_buffer_bounds_raw_bytes_and_preserves_table_switch_sequence() {
        let mut buffer = BrokerBuffer::default();
        let first = row(1, 1, 10);
        let second = row(2, 2, 10);
        let last = row(1, 3, 20);
        let limit = first.encoded_len() + second.encoded_len();
        assert!(!buffer.full_with(std::slice::from_ref(&first), limit));
        buffer.push(0, vec![first.clone()]);
        assert!(!buffer.full_with(std::slice::from_ref(&second), limit));
        buffer.push(1, vec![second.clone()]);
        assert!(buffer.full_with(std::slice::from_ref(&last), limit));
        assert_eq!(buffer.take(), vec![(0, vec![first]), (1, vec![second])]);
        assert!(!buffer.full_with(std::slice::from_ref(&last), limit));
        buffer.push(0, vec![last.clone()]);
        assert_eq!(buffer.take(), vec![(0, vec![last])]);
        assert_eq!((buffer.rows, buffer.bytes), (0, 0));
    }

    #[tokio::test]
    async fn mq_window_crosses_intermediate_job_updates_but_never_completed_or_invalid_jobs() {
        let mut job: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/add-column-job.json"
        ))
        .unwrap();
        let job_row = |job: &serde_json::Value, ts: u64| {
            let bytes = serde_json::to_vec(job).unwrap();
            let mut value = vec![8, 10, 2]; // v1 column 5, compact bytes
            let mut len = 2 * bytes.len();
            while len >= 128 {
                value.push((len as u8) | 128);
                len >>= 7;
            }
            value.push(len as u8);
            value.extend_from_slice(&bytes);
            let mut row = row(99, ts, ts);
            row.value = value;
            row
        };
        job["state"] = 1.into();
        let intermediate = job_row(&job, 20);
        job["state"] = 4.into();
        let done = job_row(&job, 40);
        let mut deleted = row(99, 15, 15);
        deleted.op_type = 2;
        let malformed = row(99, 50, 50);
        let mut f = Fixture::new(vec![
            (row(1, 1, 10), Plan::ORIGINAL),
            (deleted, Plan::ORIGINAL),
            (intermediate.clone(), Plan::ORIGINAL),
            (row(2, 2, 25), Plan::ORIGINAL),
            (row(1, 3, 40), Plan::ORIGINAL),
            (done.clone(), Plan::ORIGINAL),
            (row(2, 4, 45), Plan::ORIGINAL),
            (malformed, Plan::ORIGINAL),
            (row(1, 5, 55), Plan::ORIGINAL),
        ])
        .await;
        let mut schema: serde_json::Value = serde_json::from_str(&f.jobs.fingerprint).unwrap();
        schema["cols"][1]["name"]["O"] = "job_meta".into();
        schema["cols"][1]["id"] = 5.into();
        f.jobs = Table::from_value(&schema, "mysql", "tidb_ddl_job").unwrap();
        assert!(crate::ddl::read_job(&intermediate, &f.jobs)
            .unwrap()
            .is_none());
        assert!(crate::ddl::read_job(&done, &f.jobs).unwrap().is_some());
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        assert_eq!(
            crate::dispatcher::mq_window_end(
                &refs,
                Some(&f.jobs),
                10,
                100,
                &mut f.pipeline.store,
                crate::dispatcher::MQ_LIMITS,
            )
            .await
            .unwrap(),
            39
        );
        assert_eq!(
            crate::dispatcher::mq_window_end(
                &refs,
                Some(&f.jobs),
                40,
                100,
                &mut f.pipeline.store,
                crate::dispatcher::MQ_LIMITS,
            )
            .await
            .unwrap(),
            40
        );
        assert_eq!(
            crate::dispatcher::mq_window_end(
                &refs,
                Some(&f.jobs),
                45,
                100,
                &mut f.pipeline.store,
                crate::dispatcher::MQ_LIMITS,
            )
            .await
            .unwrap(),
            49
        );
        drop(refs);
        f.close().await;
    }

    #[tokio::test]
    async fn kafka_catalog_window_keeps_interleaved_row_bytes_and_the_ddl_boundary() {
        let expected = [row(1, 1, 10), row(2, 2, 20), row(1, 3, 25)];
        let mut input = expected
            .iter()
            .cloned()
            .map(|r| (r, Plan::ORIGINAL))
            .collect::<Vec<_>>();
        input.push((row(99, 1, 30), Plan::ORIGINAL));
        let mut f = Fixture::new(input).await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        let end = crate::dispatcher::mq_window_end(
            &refs,
            None,
            10,
            100,
            &mut f.pipeline.store,
            crate::dispatcher::MQ_LIMITS,
        )
        .await
        .unwrap();
        assert_eq!(end, 29);
        let mut actual = Vec::new();
        let count = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            end,
            &mut f.control,
            &mut f.pd,
            |index, rows| {
                actual.extend(rows.into_iter().map(|r| (index, r)));
                ready(Ok(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(count, 3);
        assert_eq!(
            actual,
            vec![
                (0, expected[0].clone()),
                (1, expected[1].clone()),
                (0, expected[2].clone())
            ]
        );
        // Transport batching cannot acknowledge rows before the caller's durable
        // checkpoint, or consume the following DDL transaction.
        assert_eq!(f.pipeline.checkpoint, 5);
        assert_eq!(f.pipeline.store.first(100).await.unwrap(), Some(10));
        f.pipeline.acknowledge(end).await.unwrap();
        assert_eq!(f.pipeline.store.first(100).await.unwrap(), Some(30));
        drop(refs);
        f.close().await;
    }

    #[tokio::test]
    async fn storage_catalog_window_preserves_commit_phases_bytes_and_unacknowledged_input() {
        let first = row(1, 1, 10);
        let second = row(2, 2, 10);
        let later = row(1, 3, 20);
        let mut f = Fixture::new(vec![
            (first.clone(), Plan::split(true, true)),
            (second.clone(), Plan::ORIGINAL),
            (later.clone(), Plan::ORIGINAL),
            (row(99, 1, 30), Plan::ORIGINAL),
        ])
        .await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        let end = crate::dispatcher::mq_window_end(
            &refs,
            None,
            10,
            100,
            &mut f.pipeline.store,
            crate::dispatcher::MQ_LIMITS,
        )
        .await
        .unwrap();
        assert_eq!(end, 29);
        let mut emitted = Vec::new();
        let count = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            end,
            &mut f.control,
            &mut f.pd,
            |index, rows| {
                emitted.extend(rows.into_iter().map(|row| (index, row)));
                ready(Ok(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(count, 4);
        assert_eq!(
            emitted,
            vec![
                (0, Plan::part(&first, false)),
                (1, second),
                (0, Plan::part(&first, true)),
                (0, later),
            ]
        );
        // Storage may flush multiple files, but only the caller's durable
        // acknowledgement retires this source prefix. The DDL stays pending.
        assert_eq!(f.pipeline.checkpoint, 5);
        assert_eq!(f.pipeline.store.first(100).await.unwrap(), Some(10));
        f.pipeline.acknowledge(end).await.unwrap();
        assert_eq!(f.pipeline.store.first(100).await.unwrap(), Some(30));
        drop(refs);
        f.close().await;
    }

    #[tokio::test]
    async fn pulsar_catalog_window_preserves_cross_table_commits_and_stops_before_ddl() {
        let mut f = Fixture::new(vec![
            (row(1, 1, 10), Plan::ORIGINAL),
            (row(1, 2, 10), Plan::ORIGINAL),
            (row(2, 1, 20), Plan::ORIGINAL),
            (row(1, 3, 25), Plan::ORIGINAL),
            (row(99, 1, 30), Plan::ORIGINAL),
        ])
        .await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        let end = crate::dispatcher::mq_window_end(
            &refs,
            None,
            10,
            100,
            &mut f.pipeline.store,
            crate::dispatcher::MQ_LIMITS,
        )
        .await
        .unwrap();
        assert_eq!(end, 29);
        let mut emitted = Vec::new();
        let applied = stream_with(
            &refs,
            &f.jobs,
            &mut f.pipeline,
            5,
            end,
            &mut f.control,
            &mut f.pd,
            |table, rows| {
                emitted.extend(
                    rows.into_iter()
                        .map(|row| (table, row.commit_ts, *row.key.last().unwrap())),
                );
                ready(Ok(()))
            },
        )
        .await
        .unwrap();
        assert_eq!(applied, 4);
        assert_eq!(
            emitted,
            vec![(0, 10, 1), (0, 10, 2), (1, 20, 1), (0, 25, 3)]
        );
        assert_eq!(f.pipeline.checkpoint, 5);
        assert_eq!(f.pipeline.store.first(100).await.unwrap(), Some(10));
        drop(refs);
        f.close().await;
    }
    #[tokio::test]
    async fn pulsar_catalog_window_bounds_commits_and_bytes_without_splitting_a_large_commit() {
        let mut f = Fixture::new(
            (0..129)
                .map(|n| (row(1 + n % 2, n, 10 + n), Plan::ORIGINAL))
                .collect(),
        )
        .await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        assert_eq!(
            crate::dispatcher::mq_window_end(
                &refs,
                None,
                10,
                200,
                &mut f.pipeline.store,
                crate::dispatcher::MQ_LIMITS
            )
            .await
            .unwrap(),
            137
        );
        drop(refs);
        f.close().await;

        let mut big = row(1, 1, 10);
        big.value = vec![42; 600_000];
        let mut other = row(2, 1, 20);
        other.value = vec![43; 600_000];
        let mut f =
            Fixture::new(vec![(big.clone(), Plan::ORIGINAL), (other, Plan::ORIGINAL)]).await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        assert_eq!(
            crate::dispatcher::mq_window_end(
                &refs,
                None,
                10,
                100,
                &mut f.pipeline.store,
                crate::dispatcher::MQ_LIMITS
            )
            .await
            .unwrap(),
            19
        );
        drop(refs);
        f.close().await;

        let mut second = big.clone();
        second.key = row(1, 2, 10).key;
        let mut f = Fixture::new(vec![
            (big, Plan::ORIGINAL),
            (second, Plan::ORIGINAL),
            (row(2, 1, 20), Plan::ORIGINAL),
        ])
        .await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        assert_eq!(
            crate::dispatcher::mq_window_end(
                &refs,
                None,
                10,
                100,
                &mut f.pipeline.store,
                crate::dispatcher::MQ_LIMITS
            )
            .await
            .unwrap(),
            10
        );
        assert_eq!(f.pipeline.store.transaction_size(10).await.unwrap().0, 2);
        drop(refs);
        f.close().await;
    }
    #[tokio::test]
    async fn local_mq_windows_stop_before_foreign_tables_and_ddl_without_changing_sql_windows() {
        let mut f = Fixture::new(vec![
            (row(1, 1, 10), Plan::ORIGINAL),
            (row(2, 1, 20), Plan::ORIGINAL),
            (row(99, 1, 30), Plan::ORIGINAL),
        ])
        .await;
        let mut catalog = crate::catalog::Catalog {
            catalog_version: 1,
            filter: crate::filter::Spec {
                rules: vec!["*.*".into()],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
        };
        for table in &f.tables[..2] {
            catalog.add(table).unwrap();
        }
        let mut config = crate::worker::Config::from_env().unwrap();
        config.mq = Some(crate::mq::Spec::Kafka(Box::new(
            crate::kafka::Spec::parse("kafka://127.0.0.1:9092/events", vec![]).unwrap(),
        )));
        assert_eq!(
            crate::dispatcher::batch_end(
                &config,
                "mq-window",
                &catalog,
                None,
                10,
                100,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            19
        );
        assert_eq!(
            crate::dispatcher::batch_end(
                &config,
                "mq-window",
                &catalog,
                None,
                20,
                100,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            29
        );
        assert_eq!(
            crate::dispatcher::batch_end(
                &config,
                "mq-window",
                &catalog,
                None,
                30,
                100,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            30
        );
        assert_eq!(
            crate::dispatcher::batch_end(
                &config,
                "mq-window",
                &catalog,
                None,
                10,
                15,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            15
        );
        config.mq = None;
        assert_eq!(
            crate::dispatcher::batch_end(
                &config,
                "mq-window",
                &catalog,
                None,
                10,
                100,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            29
        );
        f.close().await;
    }

    // Included in mq_stream::tests to exercise its actual store and delivery window.
    async fn original_open_ack(root: &str, expected_rows: usize, expected_messages: usize) {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use serde_json::{json, Value};
        let observations = include_str!("../../../../tests/fixtures/original-open-contract.jsonl")
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .filter(|r| r["root"] == root)
            .collect::<Vec<_>>();
        let inputs = observations
            .iter()
            .filter(|r| r["kind"] == "append")
            .map(|r| &r["data"]["input"])
            .collect::<Vec<_>>();
        assert_eq!(inputs.len(), expected_rows);
        let original_id = inputs[0]["table_info"]["id"].as_i64().unwrap();
        let ts = inputs[0]["commit_ts"].as_u64().unwrap();
        assert!(inputs
            .iter()
            .all(|r| r["commit_ts"].as_u64() == Some(ts) && r["before"].is_null()));
        let mut schema = inputs[0]["table_info"].clone();
        schema["id"] = json!(1);
        let table = Table::from_value_mode(
            &schema,
            inputs[0]["source_schema"].as_str().unwrap(),
            inputs[0]["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let events = inputs
            .iter()
            .map(|source| {
                let mut key = table.prefix.clone();
                key.extend_from_slice(
                    &(source["after"]["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes(),
                );
                (
                    Row {
                        key,
                        start_ts: ts - 1,
                        commit_ts: ts,
                        r#type: 3,
                        op_type: 1,
                        value: STANDARD
                            .decode(source["after"]["row_v2"].as_str().unwrap())
                            .unwrap(),
                        ..Default::default()
                    },
                    Plan::ORIGINAL,
                )
            })
            .collect::<Vec<_>>();
        let built = observations.iter().find(|r| r["kind"] == "build").unwrap()["data"]["messages"]
            .as_array()
            .unwrap();
        assert_eq!(built.len(), expected_messages);
        let cfg = &observations
            .iter()
            .find(|r| r["kind"] == "new_encoder")
            .unwrap()["data"]["config"];
        let max_bytes = cfg["MaxMessageBytes"].as_u64().unwrap() as usize;
        let max_batch = cfg["MaxBatchSize"].as_u64().unwrap() as usize;
        for fail_last in [false, true] {
            let mut fixture = Fixture::new(events.clone()).await;
            fixture.tables[0] = table.clone();
            fixture.pipeline.resolve(&[1], ts);
            assert_eq!(fixture.pipeline.checkpoint, 5);
            let refs = fixture.tables[..1].iter().collect::<Vec<_>>();
            let (sent, mut sent_rx) = tokio::sync::mpsc::unbounded_channel();
            let (confirm, confirm_rx) =
                tokio::sync::mpsc::unbounded_channel::<std::result::Result<(), std::io::Error>>();
            let confirmations = std::sync::Arc::new(tokio::sync::Mutex::new(confirm_rx));
            let delivery_table = table.clone();
            let mut operation = Box::pin(stream_with(
                &refs,
                &fixture.jobs,
                &mut fixture.pipeline,
                5,
                ts,
                &mut fixture.control,
                &mut fixture.pd,
                move |_, rows| {
                    let sent = sent.clone();
                    let confirmations = confirmations.clone();
                    let table = delivery_table.clone();
                    async move {
                        // This is the same row encoder and packet batcher used by MQ.
                        let frames = rows
                            .iter()
                            .map(|r| crate::open::row(&table, r, None))
                            .collect::<Result<Vec<_>>>()?
                            .into_iter()
                            .flatten()
                            .collect();
                        let packets = crate::open::packets(frames, max_bytes, max_batch)?;
                        for packet in packets {
                            sent.send((packet.key, packet.value)).unwrap();
                            confirmations
                                .lock()
                                .await
                                .recv()
                                .await
                                .expect("confirmation channel")?;
                        }
                        Ok(())
                    }
                },
            ));
            for (number, expected) in built.iter().enumerate() {
                let (key, value) = tokio::select! {
                    outcome=&mut operation=>panic!("delivery returned before acknowledgement: {outcome:?}"),
                    packet=sent_rx.recv()=>packet.unwrap(),
                };
                assert_eq!(
                    key,
                    STANDARD.decode(expected["key"].as_str().unwrap()).unwrap()
                );
                assert_eq!(
                    value,
                    STANDARD
                        .decode(expected["value"].as_str().unwrap())
                        .unwrap()
                );
                // The production stream cannot report applied rows while its send
                // future is awaiting this packet's transport confirmation.
                assert!(
                    tokio::time::timeout(std::time::Duration::from_millis(5), &mut operation)
                        .await
                        .is_err()
                );
                confirm
                    .send(if fail_last && number + 1 == expected_messages {
                        Err(std::io::ErrorKind::BrokenPipe.into())
                    } else {
                        Ok(())
                    })
                    .unwrap();
            }
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(3), &mut operation)
                .await
                .unwrap();
            drop(operation);
            assert_eq!(fixture.pipeline.checkpoint, 5);
            assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), Some(ts));
            if fail_last {
                assert!(outcome.unwrap_err().is::<std::io::Error>());
            } else {
                assert_eq!(outcome.unwrap(), expected_rows as u64);
                fixture.pipeline.acknowledge(ts).await.unwrap();
                assert_eq!(fixture.pipeline.checkpoint, ts);
                assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), None);
            }
            println!(
                "OPEN_ACK_CONTRACT {}",
                json!({"root":root,"rows":expected_rows,"messages":expected_messages,"fail_last":fail_last,"original_source_table_id":original_id,"owned_source_table_id":1,"commit_ts":ts,"exact_original_packets":true,"delivery_waited_for_every_confirmation":true,"unacknowledged_window_preserved":true,"durable_checkpoint_advanced":!fail_last})
            );
            fixture.close().await;
        }
    }

    #[tokio::test]
    async fn original_open_one_message_completion_fences_the_native_source_window() {
        original_open_ack("TestEncoderOneMessage", 1, 1).await;
    }
    #[tokio::test]
    async fn original_open_multiple_message_completion_fences_the_native_source_window() {
        original_open_ack("TestEncoderMultipleMessage", 3, 2).await;
    }

    #[tokio::test]
    async fn original_csv_callback_waits_for_durable_file_metadata_and_preserves_failed_windows() {
        use crate::storage::csv::decoder::tests as csv;
        use base64::{engine::general_purpose::STANDARD, Engine};
        use serde_json::json;
        let root = "TestCSVAppendRowChangedEventWithCallback";
        let records = csv::observations(root);
        let input = &records.iter().find(|r| r["kind"] == "append_txn").unwrap()["data"]["input"];
        let (_, source_values) = csv::source(input);
        assert_eq!(source_values.len(), 1);
        let expected = &records
            .iter()
            .find(|r| r["kind"] == "build" && !r["data"]["messages"].as_array().unwrap().is_empty())
            .unwrap()["data"]["messages"][0];
        let ts = input["commit_ts"].as_u64().unwrap();
        let original_id = input["physical_table_id"].as_i64().unwrap();
        let mut schema = input["table_info"].clone();
        schema["id"] = json!(1);
        let table = Table::from_value_mode(&schema, "test", "table1", true).unwrap();
        let native = &input["rows"][0]["after"];
        let mut key = table.prefix.clone();
        key.extend_from_slice(
            &(native["handle"].as_i64().unwrap() as u64 ^ (1 << 63)).to_be_bytes(),
        );
        let row = Row {
            key,
            start_ts: ts - 1,
            commit_ts: ts,
            r#type: 3,
            op_type: 1,
            value: csv::bytes(&native["row_v2"]),
            ..Default::default()
        };
        for fail_publication in [false, true] {
            let mut fixture = Fixture::new(vec![(row.clone(), Plan::ORIGINAL)]).await;
            fixture.tables[0] = table.clone();
            fixture.pipeline.resolve(&[1], ts);
            let directory = fixture.root.join("csv-original");
            let sink = csv::file_sink(&directory, &table).await;
            sink.rows(&table, &[]).await.unwrap();
            assert!(csv::csv_files(&directory).is_empty());
            assert_eq!(fixture.pipeline.checkpoint, 5);
            assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), Some(ts));
            let refs = fixture.tables[..1].iter().collect::<Vec<_>>();
            let output = sink.clone();
            let destination = table.clone();
            let applied = stream_with(
                &refs,
                &fixture.jobs,
                &mut fixture.pipeline,
                5,
                ts,
                &mut fixture.control,
                &mut fixture.pd,
                move |_, rows| {
                    let output = output.clone();
                    let table = destination.clone();
                    async move { output.rows(&table, &rows).await }
                },
            )
            .await
            .unwrap();
            assert_eq!(applied, 1);
            assert!(csv::csv_files(&directory).is_empty());
            assert_eq!(fixture.pipeline.checkpoint, 5);
            if fail_publication {
                csv::invalidate_metadata(&sink).await;
                assert!(sink.resolved(ts).await.is_err());
                assert_eq!(fixture.pipeline.checkpoint, 5);
                assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), Some(ts));
                let written = csv::csv_files(&directory);
                assert_eq!(written.len(), 1);
                assert_eq!(written[0].1, csv::bytes(&expected["value"]));
                std::fs::remove_file(directory.join("metadata")).unwrap();
                sink.resolved(ts).await.unwrap();
                assert_eq!(csv::csv_files(&directory), written);
            } else {
                sink.resolved(ts).await.unwrap();
            }
            let files = csv::csv_files(&directory);
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].1, csv::bytes(&expected["value"]));
            let published: serde_json::Value =
                serde_json::from_slice(&std::fs::read(directory.join("metadata")).unwrap())
                    .unwrap();
            assert_eq!(published["checkpoint-ts"], ts);
            assert_eq!(fixture.pipeline.checkpoint, 5);
            fixture.pipeline.acknowledge(ts).await.unwrap();
            assert_eq!(fixture.pipeline.checkpoint, ts);
            assert_eq!(fixture.pipeline.store.first(ts).await.unwrap(), None);
            println!(
                "CSV_CALLBACK_CONTRACT {}",
                json!({"root":root,"fail_publication":fail_publication,"original_dynamic_assertions":records.iter().filter(|r|r["kind"]=="assertion").count(),"source_native_fields_checked":source_values.len(),"original_source_table_id":original_id,"owned_source_table_id":1,"commit_ts":ts,"rows":applied,"exact_original_file_bytes":true,"file_value":STANDARD.encode(&files[0].1),"published_metadata":published,"empty_batch_emitted_no_data":true,"buffered_delivery_did_not_acknowledge":true,"durable_metadata_preceded_source_ack":true,"failed_window_retained_and_recovered_without_rewriting":fail_publication})
            );
            drop(sink);
            fixture.close().await;
        }
    }
}
