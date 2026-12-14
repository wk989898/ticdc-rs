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
            let fixture: serde_json::Value =
                serde_json::from_str(include_str!("../../../../tests/fixtures/sql-compaction-native.json"))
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
        assert!(!buffer.full_with(&[first.clone()], limit));
        buffer.push(0, vec![first.clone()]);
        assert!(!buffer.full_with(&[second.clone()], limit));
        buffer.push(1, vec![second.clone()]);
        assert!(buffer.full_with(&[last.clone()], limit));
        assert_eq!(buffer.take(), vec![(0, vec![first]), (1, vec![second])]);
        assert!(!buffer.full_with(&[last.clone()], limit));
        buffer.push(0, vec![last.clone()]);
        assert_eq!(buffer.take(), vec![(0, vec![last])]);
        assert_eq!((buffer.rows, buffer.bytes), (0, 0));
    }

    #[tokio::test]
    async fn mq_window_crosses_intermediate_job_updates_but_never_completed_or_invalid_jobs() {
        let mut job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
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
            crate::dispatcher::pulsar_window_end(
                &refs,
                Some(&f.jobs),
                10,
                100,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            39
        );
        assert_eq!(
            crate::dispatcher::pulsar_window_end(
                &refs,
                Some(&f.jobs),
                40,
                100,
                &mut f.pipeline.store
            )
            .await
            .unwrap(),
            40
        );
        assert_eq!(
            crate::dispatcher::pulsar_window_end(
                &refs,
                Some(&f.jobs),
                45,
                100,
                &mut f.pipeline.store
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
        let expected = vec![row(1, 1, 10), row(2, 2, 20), row(1, 3, 25)];
        let mut input = expected
            .iter()
            .cloned()
            .map(|r| (r, Plan::ORIGINAL))
            .collect::<Vec<_>>();
        input.push((row(99, 1, 30), Plan::ORIGINAL));
        let mut f = Fixture::new(input).await;
        let refs = f.tables[..2].iter().collect::<Vec<_>>();
        let end = crate::dispatcher::pulsar_window_end(&refs, None, 10, 100, &mut f.pipeline.store)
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
        let end = crate::dispatcher::pulsar_window_end(&refs, None, 10, 100, &mut f.pipeline.store)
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
        let end = crate::dispatcher::pulsar_window_end(&refs, None, 10, 100, &mut f.pipeline.store)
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
            crate::dispatcher::pulsar_window_end(&refs, None, 10, 200, &mut f.pipeline.store)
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
            crate::dispatcher::pulsar_window_end(&refs, None, 10, 100, &mut f.pipeline.store)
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
            crate::dispatcher::pulsar_window_end(&refs, None, 10, 100, &mut f.pipeline.store)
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
        config.mq = Some(crate::mq::Spec::Kafka(
            crate::kafka::Spec::parse("kafka://127.0.0.1:9092/events", vec![]).unwrap(),
        ));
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
    include!("open_ack_contract_tests.rs");
    include!("csv_ack_contract_tests.rs");
