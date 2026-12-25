    use super::*;

    #[tokio::test]
    async fn parallel_head_page_commits_once_and_preserves_conflict_history() {
        let root = directory();
        let mut store = Store::open(&root, "head-page", Spec::default(), Arc::default())
            .await
            .unwrap();
        let before = store.transactions;
        assert!(store.replace_heads([b"a", b"b"], 10).await.unwrap().is_empty());
        assert_eq!(store.transactions - before, 1);
        assert_eq!(store.replace_heads([b"b", b"c"], 20).await.unwrap(), vec![10]);
        assert_eq!(store.transactions - before, 2);
        store.remove_heads(10).await.unwrap();
        assert_eq!(store.replace_heads([b"a", b"b", b"c"], 30).await.unwrap(), vec![20, 20]);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn native_event_store_order_survives_read_boundaries_and_prefix_scans() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
        let fixture = &fixture["event_order"];
        let root = directory();
        let mut store = Store::open(&root, "native-order", Spec::default(), Arc::default())
            .await
            .unwrap();
        let bytes = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<u8>>()
        };
        let mut keys = Vec::new();
        for value in fixture["rows"].as_array().unwrap() {
            let key = bytes(&value["key"]);
            keys.push(key.clone());
            store
                .committed(&EventRow {
                    key,
                    op_type: value["op"].as_i64().unwrap() as i32,
                    old_value: bytes(&value["old"]),
                    value: bytes(&value["value"]),
                    start_ts: value["start"].as_u64().unwrap(),
                    commit_ts: 200,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let expected = fixture["expected"]
            .as_array()
            .unwrap()
            .iter()
            .map(|index| keys[index.as_u64().unwrap() as usize].clone())
            .collect::<Vec<_>>();
        for prefix in [None, Some(&keys[0][..11])] {
            let mut after = Vec::new();
            let mut actual = Vec::new();
            let mut batches = 0;
            loop {
                let rows = store.batch(200, &after, prefix).await.unwrap();
                if rows.is_empty() {
                    break;
                }
                assert!(rows.len() <= 256);
                batches += 1;
                after = rows.last().unwrap().key.clone();
                actual.extend(rows.into_iter().map(|row| row.key));
            }
            assert!(batches >= 2);
            assert_eq!(
                actual,
                expected
                    .iter()
                    .filter(|key| prefix.is_none_or(|p| key.starts_with(p)))
                    .cloned()
                    .collect::<Vec<_>>()
            );
        }
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn span_reads_preserve_native_order_selected_pages_and_retired_cursors() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/sql-batch-native.json")).unwrap();
        let fixture = &fixture["event_order"];
        let root = directory();
        let mut store = Store::open(&root, "span-order", Spec::default(), Arc::default())
            .await
            .unwrap();
        let bytes = |value: &serde_json::Value| {
            value
                .as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut keys = Vec::new();
        for value in fixture["rows"].as_array().unwrap() {
            let key = bytes(&value["key"]);
            keys.push(key.clone());
            store
                .committed(&EventRow {
                    key,
                    op_type: value["op"].as_i64().unwrap() as i32,
                    old_value: bytes(&value["old"]),
                    value: bytes(&value["value"]),
                    start_ts: value["start"].as_u64().unwrap(),
                    commit_ts: 200,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let prefix = &keys[0][..11];
        let mut end = prefix.to_vec();
        *end.last_mut().unwrap() += 1;
        let span = crate::source::Span {
            table_id: crate::codec::Table::record_table_id(prefix).unwrap(),
            start: crate::codec::comparable(prefix),
            end: crate::codec::comparable(&end),
        };
        let expected = fixture["expected"]
            .as_array()
            .unwrap()
            .iter()
            .map(|index| keys[index.as_u64().unwrap() as usize].clone())
            .filter(|key| span.contains(key))
            .collect::<Vec<_>>();
        let mut reader = store.reader(1 << 20).await.unwrap();
        assert_eq!(
            reader.span_stamps(None, 200, &span).await.unwrap(),
            vec![200]
        );
        let mut actual = Vec::new();
        let mut after = Vec::new();
        let mut batches = 0;
        loop {
            let rows = reader.batch_span(200, &after, &span).await.unwrap();
            if rows.is_empty() {
                break;
            }
            assert!(rows.len() <= 256);
            batches += 1;
            after = rows.last().unwrap().key.clone();
            actual.extend(rows.into_iter().map(|row| row.key));
            if batches == 1 {
                let mut next = after.clone();
                next.push(0);
                let retired = crate::source::Span {
                    table_id: crate::codec::Table::record_table_id(prefix).unwrap(),
                    start: crate::codec::comparable(&after),
                    end: crate::codec::comparable(&next),
                };
                store.acknowledge_span(&retired, 200, |_| {}).await.unwrap();
            }
        }
        assert!(batches >= 2);
        assert_eq!(actual, expected);
        assert_eq!(
            reader
                .entries(vec![0]..vec![255], usize::MAX)
                .unwrap()
                .into_iter()
                .filter(|(key, _)| key.starts_with(&events::key(false, &EventRow {
                    key: prefix.to_vec(),
                    commit_ts: 200,
                    ..Default::default()
                })[..17]))
                .count(),
            expected.len() - 1
        );
        drop(reader);
        drop(store);
        let mut store = Store::open(&root, "selected-pages", Spec::default(), Arc::default())
            .await
            .unwrap();
        for ts in 1..=450 {
            store
                .committed(&EventRow {
                    key: b"x".to_vec(),
                    commit_ts: ts,
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        store.select(vec![400]);
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(b"x"),
            end: crate::codec::comparable(b"y"),
        };
        assert_eq!(
            store.span_stamps(None, 450, &span).await.unwrap(),
            vec![400]
        );
        assert!(store
            .span_stamps(Some(400), 450, &span)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(store.batch_span(400, &[], &span).await.unwrap().len(), 1);
        let empty = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(b"z"),
            end: crate::codec::comparable(b"zz"),
        };
        assert!(store
            .span_stamps(None, 450, &empty)
            .await
            .unwrap()
            .is_empty());
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }

    fn directory() -> PathBuf {
        std::env::temp_dir().join(format!(
            "ticdc-rs-store-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
    #[tokio::test]
    async fn range_acknowledgement_does_not_remove_another_readers_scan_cursor() {
        let root = directory();
        let mut store = Store::open(&root, "shared-cursor", Spec::default(), Arc::default())
            .await
            .unwrap();
        for key in 1_u64..=4 {
            store.committed(&row(20, key, 100)).await.unwrap();
        }
        let mut reader = store.reader(64).await.unwrap();
        let mut after = Vec::new();
        for key in 1_u64..=4 {
            let rows = reader.batch(20, &after, None).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].key, key.to_be_bytes());
            after = rows[0].key.clone();
            // A different sender has committed this range while our reader
            // still scans the same source transaction for its own range.
            store
                .acknowledge_span(
                    &crate::source::Span {
                        table_id: 1,
                        start: crate::codec::comparable(&key.to_be_bytes()),
                        end: crate::codec::comparable(&(key + 1).to_be_bytes()),
                    },
                    20,
                    |_| {},
                )
                .await
                .unwrap();
        }
        assert!(reader.batch(20, &after, None).await.unwrap().is_empty());
        drop(reader);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    fn row(ts: u64, n: u64, size: usize) -> EventRow {
        EventRow {
            key: n.to_be_bytes().to_vec(),
            commit_ts: ts,
            value: vec![b'x'; size],
            op_type: 1,
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn retirement_stamp_uses_actual_span_rows_and_full_unsigned_timestamps() {
        let root = directory();
        let mut store = Store::open(&root, "retirement-stamp", Spec::default(), Arc::default())
            .await
            .unwrap();
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&2u64.to_be_bytes()),
            end: crate::codec::comparable(&4u64.to_be_bytes()),
        };
        store
            .acknowledge_span(&span, u64::MAX, |_| panic!("empty span retired"))
            .await
            .unwrap();
        for (ts, key) in [(20, 1), (21, 2), (i64::MAX as u64 + 7, 3), (u64::MAX, 4)] {
            store.committed(&row(ts, key, 1)).await.unwrap();
        }
        store
            .acknowledge_span(&span, 20, |_| panic!("outside span retired"))
            .await
            .unwrap();
        let mut retired = Vec::new();
        store
            .acknowledge_span(&span, 21, |ts| retired.push(ts))
            .await
            .unwrap();
        assert_eq!(retired, vec![21]);
        store
            .acknowledge_span(&span, u64::MAX, |ts| retired.push(ts))
            .await
            .unwrap();
        assert_eq!(retired, vec![21, i64::MAX as u64 + 7]);
        store
            .acknowledge_span(&span, u64::MAX, |_| panic!("already retired"))
            .await
            .unwrap();
        assert_eq!(store.batch(u64::MAX, &[], None).await.unwrap().len(), 1);
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn span_retirement_reports_each_batch_even_when_a_later_delete_fails() {
        let root = directory();
        let mut store = Store::open(&root, "span-retirement", Spec::default(), Arc::default())
            .await
            .unwrap();
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&0u64.to_be_bytes()),
            end: crate::codec::comparable(&300u64.to_be_bytes()),
        };
        store.begin().await.unwrap();
        for key in 0..260 {
            store.committed(&row(key + 10, key, 1)).await.unwrap();
        }
        store.committed(&row(270, 1, 1)).await.unwrap();
        store.finish().await.unwrap();

        store.fail_cleanup_after(1);
        let mut reported = Vec::new();
        assert!(store
            .acknowledge_span(&span, 269, |ts| reported.push(ts))
            .await
            .is_err());
        assert_eq!(reported, vec![265, 269]);
        assert_eq!(store.first(270).await.unwrap(), Some(266));
        store.cleanup_batches_until_failure = None;
        store.acknowledge_span(&span, 269, |_| {}).await.unwrap();
        assert_eq!(store.first(270).await.unwrap(), Some(270));

        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn acknowledged_range_retires_only_its_exact_committed_prefix() {
        let root = directory();
        let mut store = Store::open(&root, "ranges", Spec::default(), Arc::default())
            .await
            .unwrap();
        let span = crate::source::Span {
            table_id: 1,
            start: crate::codec::comparable(&2_u64.to_be_bytes()),
            end: crate::codec::comparable(&4_u64.to_be_bytes()),
        };
        for ts in [20, 30] {
            for key in 1..=4 {
                store.committed(&row(ts, key, 100)).await.unwrap();
            }
        }
        store
            .prewrite(
                7,
                &EventRow {
                    start_ts: 10,
                    ..row(0, 2, 100)
                },
            )
            .await
            .unwrap();
        let mut reader = store.reader(4096).await.unwrap();
        assert!(reader.acknowledge_span(&span, 20, |_| {}).await.is_err());
        store.acknowledge_span(&span, 20, |_| {}).await.unwrap();
        assert_eq!(
            reader
                .batch(20, &[], None)
                .await
                .unwrap()
                .iter()
                .map(|r| r.key.clone())
                .collect::<Vec<_>>(),
            vec![1_u64.to_be_bytes().to_vec(), 4_u64.to_be_bytes().to_vec()]
        );
        assert_eq!(reader.batch(30, &[], None).await.unwrap().len(), 4);
        assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 6);
        assert_eq!(store.prewrite_count().unwrap(), 1);
        // PD may return an encoded prefix rather than a complete encoded
        // record key. Range retirement compares those bytes directly.
        let prefix = crate::source::Span {
            start: span.start[..span.start.len() - 1].to_vec(),
            ..span
        };
        store.acknowledge_span(&prefix, 30, |_| {}).await.unwrap();
        assert_eq!(reader.batch(30, &[], None).await.unwrap().len(), 2);
        drop(reader);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn parallel_readers_share_cached_plans_without_mutating_or_releasing_the_session() {
        let root = directory();
        let spec = Spec::default();
        let mut store = Store::open(&root, "parallel", spec.clone(), Arc::default())
            .await
            .unwrap();
        let first = row(100, 1, 10);
        store.committed(&first).await.unwrap();
        store.set_delivery_plan(&first, 3).await.unwrap();
        let session = store._files.standalone.as_ref().unwrap().path.clone();
        let mut reader = store.reader(4096).await.unwrap();
        assert_eq!(reader.delivery_plan(&first).await.unwrap(), Some(3));
        let second = row(200, 2, 10);
        store.committed(&second).await.unwrap();
        assert_eq!(
            reader.batch(200, &[], None).await.unwrap()[0].key,
            second.key
        );
        assert!(reader.set_delivery_plan(&first, 0).await.is_err());
        assert!(reader.acknowledge(100).await.is_err());
        assert_eq!(store.delivery_plan(&first).await.unwrap(), Some(3));
        let third = row(300, 3, 10);
        store.committed(&third).await.unwrap();
        reader.select(vec![100, 300]);
        assert_eq!(reader.first(u64::MAX).await.unwrap(), Some(100));
        assert_eq!(reader.next_stamp(100, u64::MAX).await.unwrap(), Some(300));
        assert!(reader.batch(200, &[], None).await.is_err());
        assert_eq!(
            reader.batch(300, &[], None).await.unwrap()[0].key,
            third.key
        );
        reader.select(Vec::new());
        assert_eq!(reader.next_stamp(0, u64::MAX).await.unwrap(), None);
        reader.select(vec![100]);
        drop(store);
        assert!(session.exists());
        assert_eq!(reader.batch(100, &[], None).await.unwrap().len(), 1);
        assert!(Store::open(&root, "parallel", spec.clone(), Arc::default())
            .await
            .is_err());
        drop(reader);
        assert!(!session.exists());
        let mut fresh = Store::open(&root, "parallel", spec, Arc::default())
            .await
            .unwrap();
        assert!(fresh.batch(100, &[], None).await.unwrap().is_empty());
        drop(fresh);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn disk_sorting_batches_unsigned_timestamps_and_deduplicates_without_acknowledging() {
        let root = directory();
        let stats = Arc::new(Stats::default());
        let spec = Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 16 << 20,
        };
        let mut store = Store::open(&root, "feed", spec.clone(), stats.clone())
            .await
            .unwrap();
        let ts = (1u64 << 63) + 11;
        store.begin().await.unwrap();
        for n in (0..700).rev() {
            store.committed(&row(ts, n, 4096)).await.unwrap();
        }
        store.committed(&row(ts, 5, 4096)).await.unwrap();
        store.committed(&row(u64::MAX, 1, 1)).await.unwrap();
        store.finish().await.unwrap();
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 701);
        assert_eq!(store.first(ts - 1).await.unwrap(), None);
        assert_eq!(store.first(u64::MAX).await.unwrap(), Some(ts));
        let mut after = Vec::new();
        let mut all = Vec::new();
        loop {
            let batch = store.batch(ts, &after, None).await.unwrap();
            if batch.is_empty() {
                break;
            }
            assert!(batch.iter().map(Message::encoded_len).sum::<usize>() <= spec.batch_bytes());
            after = batch.last().unwrap().key.clone();
            all.extend(batch.into_iter().map(|r| timestamp(&r.key).unwrap()));
        }
        assert_eq!(all, (0..700).collect::<Vec<_>>());
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 701);
        store.acknowledge(ts).await.unwrap();
        assert_eq!(store.first(u64::MAX).await.unwrap(), Some(u64::MAX));
        assert_eq!(stats.pending_rows.load(Ordering::Relaxed), 1);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn cleanup_rescans_older_replays_and_discarded_transactions() {
        let root = directory();
        let mut store = Store::open(&root, "feed", Spec::default(), Arc::default())
            .await
            .unwrap();
        store.committed(&row(10, 1, 100)).await.unwrap();
        store.committed(&row(20, 2, 100)).await.unwrap();
        store.acknowledge(10).await.unwrap();
        assert_eq!(store.first(20).await.unwrap(), Some(20));

        store.committed(&row(7, 3, 100)).await.unwrap();
        store.begin().await.unwrap();
        store.acknowledge(20).await.unwrap();
        store.tx = None;
        assert_eq!(store.first(20).await.unwrap(), Some(7));

        store.acknowledge(10).await.unwrap();
        assert_eq!(store.first(20).await.unwrap(), Some(20));
        store.acknowledge(20).await.unwrap();
        assert_eq!(store.first(20).await.unwrap(), None);
        assert_eq!(store.usage.live, 0);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(not(feature = "sorter-btree"))]
    #[tokio::test]
    async fn range_retirement_preserves_the_uncommitted_page_at_the_same_tso() {
        let root = directory();
        let mut store = Store::open(&root, "feed", Spec::default(), Arc::default())
            .await
            .unwrap();
        store.begin().await.unwrap();
        for n in 0..260 {
            store.committed(&row(10, n, 32)).await.unwrap();
        }
        store.committed(&row(11, 0, 32)).await.unwrap();
        store.finish().await.unwrap();

        store.fail_cleanup_after(1);
        assert!(store.acknowledge(10).await.is_err());
        let keys: Vec<_> = store.batch(10, &[], None).await.unwrap()
            .iter().map(|row| timestamp(&row.key).unwrap()).collect();
        assert_eq!(keys, [256, 257, 258, 259]);
        assert_eq!(store.pending_count(), 5);
        store.cleanup_batches_until_failure = None;
        store.acknowledge(10).await.unwrap();
        assert_eq!(store.first(11).await.unwrap(), Some(11));
        assert_eq!(store.pending_count(), 1);
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn quota_failure_keeps_other_feeds_isolated_and_discarded_cache_is_never_a_checkpoint() {
        let root = directory();
        let spec = Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 1 << 20,
        };
        let mut store = Store::open(&root, "feed", spec.clone(), Arc::default())
            .await
            .unwrap();
        assert!(Store::open(&root, "feed", spec.clone(), Arc::default())
            .await
            .is_err());
        let other = Store::open(&root, "other", spec.clone(), Arc::default())
            .await
            .unwrap();
        let mut failure = None;
        // Keep each record below the compression threshold so these bounded
        // writes still exhaust the sorter admission quota.
        for n in 0..100 {
            if let Err(e) = store.committed(&row(100, n, 32 << 10)).await {
                failure = Some(e);
                break;
            }
        }
        let failure = failure.expect("disk quota must reject further writes");
        assert!(failure.is::<Fatal>());
        assert!(format!("{failure}").contains("database or disk is full"));
        drop(store);
        let mut fresh = Store::open(&root, "feed", spec, Arc::default())
            .await
            .unwrap();
        assert_eq!(fresh.first(u64::MAX).await.unwrap(), None);
        fresh.committed(&row(101, 1, 100)).await.unwrap();
        assert_eq!(fresh.first(u64::MAX).await.unwrap(), Some(101));
        drop(fresh);
        drop(other);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn disk_sampling_skips_empty_batches_and_checks_near_quota() {
        let root = directory();
        let spec = Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 4 << 20,
        };
        let mut store = Store::open(&root, "sample", spec.clone(), Arc::default())
            .await
            .unwrap();
        store.begin().await.unwrap();
        store.finish().await.unwrap();
        let sample = Instant::now() + Duration::from_secs(5);
        store.disk_sample.as_mut().unwrap().measured_at = sample;
        store.begin().await.unwrap();
        store.finish().await.unwrap();
        assert_eq!(store.disk_sample.as_ref().unwrap().measured_at, sample);

        // Make the next write consume the remaining measured headroom.
        store.disk_sample.as_mut().unwrap().allocated_bytes = spec.disk_quota_bytes - 128;
        store.begin().await.unwrap();
        store.committed(&row(100, 1, 256)).await.unwrap();
        store.finish().await.unwrap();
        assert_ne!(store.disk_sample.as_ref().unwrap().measured_at, sample);

        // A periodic check sees filesystem growth even with no new logical rows.
        let large = store._files.standalone.as_ref().unwrap().path.join("external-allocation");
        fs::write(large, vec![1; spec.disk_quota_bytes as usize]).unwrap();
        store.disk_sample.as_mut().unwrap().measured_at -= DISK_SAMPLE_INTERVAL;
        assert!(store.refresh().await.unwrap_err().is::<Fatal>());
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
