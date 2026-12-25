use super::*;

fn record(table: u64, ts: u64, handle: u64) -> EventRow {
    let mut key = vec![b't'];
    key.extend_from_slice(&(table ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(&handle.to_be_bytes());
    EventRow {
        key,
        op_type: 1,
        start_ts: ts - 1,
        commit_ts: ts,
        value: vec![7; 64],
        ..Default::default()
    }
}

async fn open(root: &Path, name: &str) -> Result<Store> {
    Store::open(root, name, Spec::default(), Arc::default()).await
}

#[tokio::test]
async fn node_build_selects_indexes_for_shared_writers_and_readers() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let node = Node::start(&root.join("engine"))?;
    let mut store = Store::open_on(
        &root,
        "source",
        Spec::default(),
        Arc::default(),
        None,
        Some(node),
    )
    .await?;
    let row = record(15, 21, 1);
    store.begin().await?;
    store.committed(&row).await?;
    store.finish().await?;
    let mut reader = store.reader(4096).await?;
    let txn = cfg!(feature = "sorter-txn");
    for db in [&mut store, &mut reader] {
        assert_eq!(db.transaction_order, txn);
        let entries = db.entries(vec![0]..vec![255], 10)?;
        assert_eq!(entries.len(), 1);
        let mut expected = vec![Index::Event as u8];
        if !txn {
            expected.extend_from_slice(&15u64.to_be_bytes());
        }
        expected.extend_from_slice(&21u64.to_be_bytes());
        expected.extend_from_slice(&20u64.to_be_bytes());
        expected.push(2);
        expected.extend_from_slice(&row.key);
        assert_eq!(entries[0].0.as_ref(), expected);
        assert_eq!(db.decode_row(&entries[0].1[8..])?, row);
    }
    drop((store, reader));
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn transaction_pages_cross_commits_and_resume_inside_a_commit() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut indexed = open(&root, "indexed").await?;
    let mut ordered = open(&root, "ordered").await?;
    ordered.use_transaction_order()?;
    // Reuse the same record keys at different TSOs, including the page break.
    let expected = (20..=22)
        .flat_map(|ts| (1..=2).flat_map(move |table| (0..75).map(move |id| record(table, ts, id))))
        .collect::<Vec<_>>();
    for store in [&mut indexed, &mut ordered] {
        store.begin().await?;
        for row in expected.iter().rev() {
            store.committed(row).await?;
        }
        store.committed(&expected[0]).await?;
        store.finish().await?;
    }
    assert!(indexed.use_transaction_order().is_err());
    assert!(indexed.transaction_page(20, 22, &[]).await.is_err());
    let (stamps, independent) = ordered.transaction_window(20, 22, b"jobs", true)?;
    assert_eq!(stamps, [21, 22]);
    assert!(independent.unwrap().disjoint_tables([21, 22]).is_none());
    assert_eq!(ordered.usage.rows, expected.len() as u64);
    assert!(ordered.usage.live < indexed.usage.live);
    assert_eq!(
        ordered.ordered_digest(19, 22, b"jobs")?,
        indexed.ordered_digest(19, 22, b"jobs")?
    );
    let mut reader = ordered.reader(1 << 20).await?;
    let first = reader.transaction_page(19, 22, &[]).await?;
    assert_eq!(first, expected[..256]);
    let last = first.last().unwrap();
    assert_eq!(last.commit_ts, 21);
    assert_eq!(
        reader
            .transaction_page(last.commit_ts, 22, &last.key)
            .await?,
        expected[256..]
    );
    // No cached cursor on the writer. The metadata seek must resume identically.
    assert_eq!(
        ordered.transaction_page(21, 21, &last.key).await?,
        expected[256..300]
    );
    ordered.acknowledge(21).await?;
    assert_eq!(reader.transaction_page(20, 22, &[]).await?, expected[300..]);
    ordered.acknowledge(22).await?;
    assert_eq!(ordered.usage.live, 0);
    drop((reader, ordered, indexed));
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn transaction_storage_finds_sparse_ddl_and_rejects_partial_retirement() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = open(&root, "ordered").await?;
    store.use_transaction_order()?;
    let ddl = record(90, 31, 1);
    let prefix = &ddl.key[..RECORD_PREFIX_LEN];
    let span = crate::source::Span {
        table_id: 90,
        start: crate::codec::comparable(prefix),
        end: crate::codec::comparable(&record(91, 32, 1).key[..RECORD_PREFIX_LEN]),
    };
    store.begin().await?;
    store.committed(&ddl).await?;
    for id in 0..600 {
        store.committed(&record(1, 30, id)).await?;
    }
    store.finish().await?;
    assert_eq!(store.entries(vec![0]..vec![255], 602)?.len(), 601);
    let (stamps, independent) = store.transaction_window(29, 31, prefix, true)?;
    assert_eq!(stamps, [30]);
    assert_eq!(
        store.transaction_window(29, 31, prefix, false)?,
        (vec![30], None)
    );
    assert_eq!(
        independent.unwrap().disjoint_tables([30]),
        Some(BTreeSet::from([1]))
    );
    assert_eq!(store.ordered_end(30, 31, Some(prefix))?, 30);
    assert_eq!(store.prefix_stamps(29, 31, prefix).await?, vec![31]);
    let mut reader = store.reader(1 << 20).await?;
    assert!(reader.span_has_rows(Some(29), 31, &span).await?);
    assert_eq!(reader.first_span_stamp(29, 31, &span).await?, Some(31));
    assert!(store
        .acknowledge_span(&span, 31, |_| panic!())
        .await
        .is_err());
    assert_eq!(reader.batch(31, &[], Some(prefix)).await?, vec![ddl]);
    store.acknowledge(31).await?;
    assert_eq!(store.usage.live, 0);
    drop((reader, store));
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn transaction_page_obeys_byte_budget_and_unsigned_commit_bounds() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = open(&root, "ordered").await?;
    store.use_transaction_order()?;
    let mut large = record(1, u64::MAX - 1, 1);
    large.value.resize(4096, 7);
    let last = record(1, u64::MAX, 1);
    store.received_batch(&[large.clone(), last.clone()]).await?;
    let mut reader = store.reader(4096).await?;
    assert_eq!(
        reader.transaction_page(1, u64::MAX, &[]).await?,
        vec![large.clone()]
    );
    assert_eq!(
        reader
            .transaction_page(large.commit_ts, u64::MAX, &large.key)
            .await?,
        vec![last.clone()]
    );
    assert!(reader
        .transaction_page(u64::MAX, u64::MAX, &last.key)
        .await?
        .is_empty());
    reader.select(vec![u64::MAX]);
    assert!(reader.transaction_page(1, u64::MAX, &[]).await.is_err());
    drop((reader, store));
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn window_keeps_all_stamps_when_dependency_tracking_exceeds_budget() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = open(&root, "ordered").await?;
    store.use_transaction_order()?;
    store.begin().await?;
    for i in 1..=9 {
        store.committed(&record(i, 20 + i, 1)).await?;
    }
    store.finish().await?;
    assert_eq!(
        store
            .transaction_window(20, 28, b"jobs", true)?
            .1
            .unwrap()
            .disjoint_tables([22, 24, 26, 28])
            .unwrap()
            .len(),
        8
    );
    assert_eq!(
        store.transaction_window(20, 29, b"jobs", true)?,
        ((21..=29).collect(), None)
    );
    store.spec.memory_quota_bytes = 2 * 2048;
    assert_eq!(
        store.transaction_window(20, 23, b"jobs", true)?,
        (vec![21, 22, 23], None)
    );
    drop(store);
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn capture_namespaces_share_one_backend_and_retire_independently() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let path = root.join("event-store");
    let node = Node::start_with_layout(&path, false)?;
    let open = |name| {
        Store::open_on(
            &root,
            name,
            Spec::default(),
            Arc::default(),
            None,
            Some(node.clone()),
        )
    };
    let mut a = open("a").await?;
    let mut b = open("b").await?;
    assert!(b.use_transaction_order().is_err());
    assert!(!a.transaction_order && !b.transaction_order);
    assert!(Arc::ptr_eq(a.db.node().unwrap(), b.db.node().unwrap()));
    assert_eq!(node.snapshot()["active_namespaces"], 2);
    // No backend writer is held between begin and finish, even on redb.
    a.begin().await?;
    b.begin().await?;
    for ts in 2..310 {
        let mut row = record(1, ts, 1);
        a.committed(&row).await?;
        row.value[0] = 8;
        b.committed(&row).await?;
    }
    b.finish().await?;
    a.finish().await?;
    let mut reader = b.reader(1 << 20).await?;
    a.acknowledge(309).await?;
    assert_eq!(a.first(309).await?, None);
    assert_eq!(b.first(309).await?, Some(2));
    drop(b);
    assert!(open("b").await.is_err());
    assert_eq!(reader.batch(309, &[], None).await?[0].value[0], 8);
    assert_eq!(node.snapshot()["active_namespaces"], 2);
    drop(reader);
    assert_eq!(node.snapshot()["active_namespaces"], 1);
    let mut replacement = open("b").await?;
    assert_eq!(replacement.first(u64::MAX).await?, None);
    drop((a, replacement));
    assert_eq!(node.snapshot()["live_bytes"], 0);
    assert_eq!(node.snapshot()["active_namespaces"], 0);
    assert_eq!(std::fs::read_dir(&path)?.count(), 1);
    drop(node);
    let previous = std::fs::read_dir(&path)?.next().unwrap()?.path();
    let new = Node::start_with_layout(&path, false)?;
    assert!(!previous.exists());
    drop(new);
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn local_dispatch_views_keep_plans_and_span_boundaries_private() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let node = Node::start_with_layout(&root.join("engine"), false)?;
    let mut source = Store::open_on(
        &root,
        "source",
        Spec::default(),
        Arc::default(),
        None,
        Some(node.clone()),
    )
    .await?;
    let row = record(2, 10, 1);
    for tab in 1..=3 {
        source.committed(&record(tab, 10, 1)).await?;
    }
    source.committed(&record(2, 11, 2)).await?;
    source.set_delivery_plan(&row, 2).await?;
    let span = crate::source::Span {
        table_id: 2,
        start: crate::codec::comparable(&row.key),
        end: crate::codec::comparable(&record(3, 10, 1).key),
    };
    let mut a = source.reader(1 << 20).await?;
    let mut b = source.reader(1 << 20).await?;
    a.dispatch_view(Some(span), b"jobs".to_vec(), vec![10])?;
    b.dispatch_view(None, record(1, 10, 1).key, vec![10])?;
    let page = a.batch(10, &[], None).await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].key, row.key);
    assert_eq!(b.batch(10, &[], None).await?.len(), 2);
    assert_eq!(a.next_stamp(10, 11).await?, None);
    assert!(a.batch(11, &[], None).await.is_err());
    assert_eq!(a.delivery_plan(&row).await?, None);
    a.set_delivery_plan(&row, 1).await?;
    b.set_delivery_plan(&row, 0).await?;
    let mut child = a.reader(4096).await?;
    assert_eq!(child.delivery_plan(&row).await?, Some(1));
    assert!(child.set_delivery_plan(&row, 4).await.is_err());
    assert_eq!(b.delivery_plan(&row).await?, Some(0));
    assert_eq!(source.delivery_plan(&row).await?, Some(2));
    assert!(a.acknowledge(10).await.is_err());
    assert!(a.check_local_row(&record(2, 10, 2)).is_err());
    drop((a, b, child, source));
    assert_eq!(node.snapshot()["live_bytes"], 0);
    drop(node);
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn capture_counts_shared_spill_once_and_honors_explicit_writer_quota() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let spec = Spec {
        disk_quota_bytes: 2 << 20,
        ..Default::default()
    };
    let node = Node::start_with_layout(&root.join("engine"), false)?;
    assert!(node.snapshot().get("disk_quota_bytes").is_none());
    let mut cache = payloads::Cache::open(&root.join("payloads"))?;
    Arc::get_mut(&mut cache).unwrap().bind_node(node.clone());
    let bytes = vec![3; 1 << 20];
    let hash = Sha256::digest(&bytes).into();
    let x = cache.put(hash, &bytes)?;
    let y = cache.put(hash, &bytes)?;
    assert_eq!(node.snapshot()["spill_bytes"], x.bytes);
    let mut a = Store::open_on(&root, "a", spec, Arc::default(), None, Some(node.clone())).await?;
    let mut row = record(1, 10, 1);
    row.value = vec![4; 1100 << 10];
    a.event_store_compression(Default::default());
    let before = node.snapshot()["live_bytes"].as_u64().unwrap();
    // A spill in another namespace cannot consume this feed's disk budget.
    a.committed(&row).await?;
    let live = node.snapshot()["live_bytes"].as_u64().unwrap();
    assert!(live > a.spec.disk_quota_bytes);
    row.commit_ts = 11;
    assert!(a.committed(&row).await.is_err());
    assert_eq!(a.first(11).await?, Some(10));
    assert!(a.batch(11, &[], None).await?.is_empty());
    assert_eq!(node.snapshot()["live_bytes"], live);
    drop(x);
    assert_eq!(node.snapshot()["live_bytes"], live);
    drop(y);
    assert_eq!(node.snapshot()["live_bytes"], live - before);
    a.acknowledge(10).await?;
    assert_eq!(node.snapshot()["live_bytes"], 0);
    drop((a, cache, node));
    fs::remove_dir_all(root)?;
    Ok(())
}

fn span(table: u64) -> crate::source::Span {
    crate::source::Span {
        table_id: table as i64,
        start: crate::codec::comparable(&record(table, 2, 0).key),
        end: crate::codec::comparable(&record(table + 1, 2, 0).key),
    }
}

#[tokio::test]
async fn local_subscribers_share_raw_indexes_but_own_retirement_and_delivery() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let node = Node::start_with_layout(&root, false)?;
    let open = |name| {
        Store::open_on(
            &root,
            name,
            Spec::default(),
            Arc::default(),
            None,
            Some(node.clone()),
        )
    };
    let mut producer = open("source").await?;
    assert!(!producer.transaction_order);
    let mut a = open("a").await?;
    let mut b = open("b").await?;
    assert!(b.use_transaction_order().is_err());
    assert!(!a.transaction_order && !b.transaction_order);
    producer.begin().await?;
    for t in [1, 2, 3] {
        for ts in 10..=12 {
            producer.committed(&record(t, ts, 1)).await?;
        }
    }
    producer.finish().await?;
    let reader = producer.reader(4096).await?;
    let before = node.snapshot()["live_bytes"].clone();
    for (feed, after) in [(&mut a, 9), (&mut b, 10)] {
        let interval = reader
            .resolved_interval(&[span(2), span(1)], after, 12, ())?
            .unwrap();
        feed.attach_interval(interval, after).await?;
        assert_eq!(feed.usage.live, 0);
        assert!(feed.entries(vec![0]..vec![255], 1)?.is_empty());
    }
    assert_eq!(node.snapshot()["live_bytes"], before);
    assert_eq!(node.snapshot()["local_source_rows"], 10);
    assert_eq!(a.first(12).await?, Some(10));
    assert_eq!(b.first(12).await?, Some(11));
    assert_eq!(a.span_stamps(None, 12, &span(1)).await?, vec![10, 11, 12]);
    assert!(!a.span_has_rows(None, 12, &span(3)).await?);
    let mut slow = b.reader(4096).await?;
    let row = record(1, 11, 1);
    a.set_delivery_plan(&row, 1).await?;
    b.set_delivery_plan(&row, 2).await?;
    assert_eq!(a.delivery_plan(&row).await?, Some(1));
    assert_eq!(b.delivery_plan(&row).await?, Some(2));
    assert_eq!(producer.delivery_plan(&row).await?, None);
    b.acknowledge(12).await?;
    assert_eq!(b.first(12).await?, None);
    assert_eq!(slow.batch(11, &[], None).await?.len(), 2);
    a.acknowledge_span(&span(1), 11, |_| {}).await?;
    let page = a.batch(11, &[], None).await?;
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].key, record(2, 11, 1).key);
    assert_eq!(a.span_stamps(None, 12, &span(1)).await?, vec![12]);
    assert_eq!(a.stats.pending_rows.load(Ordering::Relaxed), 4);
    assert_eq!(reader.db.node().unwrap().snapshot()["live_bytes"], before);
    drop((producer, reader));
    assert_eq!(slow.batch(12, &[], None).await?.len(), 2);
    a.acknowledge(12).await?;
    drop(slow);
    assert_eq!(node.snapshot()["live_bytes"], 0);
    drop((a, b, node));
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn read_mixed_sources_in_order_and_trim_replayed_intervals() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let node = Node::start_with_layout(&root, true)?;
    let open = |name| {
        Store::open_on(
            &root,
            name,
            Spec::default(),
            Arc::default(),
            None,
            Some(node.clone()),
        )
    };
    let mut feed = open("feed").await?;
    assert!(feed.transaction_order);
    let mut a = open("one").await?;
    let mut b = open("two").await?;
    let mut reference = open("reference").await?;
    for db in [&mut a, &mut b, &mut feed, &mut reference] {
        assert!(db.transaction_order);
        db.begin().await?;
    }
    for ts in 5..10 {
        for handle in 0..60 {
            for (t, db) in [(1, &mut a), (2, &mut feed), (3, &mut b)] {
                let row = record(t, ts, handle);
                db.committed(&row).await?;
                reference.committed(&row).await?;
            }
        }
    }
    for db in [&mut a, &mut b, &mut feed, &mut reference] {
        db.finish().await?;
    }
    let ar = a.reader(4096).await?;
    let br = b.reader(4096).await?;
    for (reader, t) in [(&br, 3), (&ar, 1)] {
        for (start, through, consumed) in [(4, 6, 4), (5, 9, 6)] {
            let part = reader
                .resolved_interval(&[span(t)], start, through, ())?
                .unwrap();
            feed.attach_interval(part, consumed).await?;
        }
    }
    assert_eq!(
        feed.ordered_proof(4, 9, b"jobs")?,
        reference.ordered_proof(4, 9, b"jobs")?
    );
    assert_eq!(
        feed.transaction_size(6).await?,
        reference.transaction_size(6).await?
    );
    let mut page = feed.transaction_page(5, 9, &[]).await?;
    let mut rows = 0;
    while let Some(row) = page.last() {
        rows += page.len();
        page = feed.transaction_page(row.commit_ts, 9, &row.key).await?;
    }
    assert_eq!(rows, 900);
    assert!(!feed.retain_through(8)?);
    feed.acknowledge(8).await?;
    assert_eq!(feed.first(9).await?, Some(9));
    assert_eq!(feed.batch(9, &[], None).await?.len(), 180);
    feed.acknowledge(9).await?;
    assert_eq!(feed.first(9).await?, None);
    drop((feed, reference, ar, br, a, b, node));
    fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn managed_event_store_has_no_implicit_disk_cap_and_preserves_feed_limits() {
    let managed = Spec::managed();
    managed.validate().unwrap();
    assert_eq!(managed.memory_quota_bytes, 1 << 30);
    assert_eq!(managed.disk_budget(), u64::MAX);
    assert_eq!(managed.replay_budget(), 10 << 30);
    assert_eq!(managed.limited_by(&managed), managed);
    let old = Spec::default();
    assert_eq!(old.disk_budget(), 10 << 30);
    assert_eq!(old.limited_by(&managed), old);
    assert_eq!(managed.limited_by(&old), old);
    assert_eq!(
        serde_json::from_str::<Spec>(&serde_json::to_string(&managed).unwrap()).unwrap(),
        managed
    );
}

#[tokio::test]
async fn physical_layout_preserves_cross_table_identity_and_replay() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    for txn in [false, true] {
        let mut store = open(&root, if txn { "tx" } else { "table" }).await?;
        if txn {
            store.use_transaction_order()?;
        }
        let insert = record(1, 20, 5);
        let mut delete = record(2, 20, 5);
        delete.op_type = 2;
        let earlier = record(2, 19, 5);
        for row in [&insert, &delete, &earlier] {
            store.committed(row).await?;
        }
        let rows = store.entries(vec![0]..vec![255], 10)?;
        assert_eq!(rows.len(), 3);
        let expected = if txn {
            [&earlier, &delete, &insert]
        } else {
            [&insert, &earlier, &delete]
        };
        for ((key, value), expected) in rows.iter().zip(expected) {
            assert_eq!(key.as_ref(), events::key(txn, expected));
            assert_eq!(store.decode_row(&value[8..])?, *expected);
        }
        let mut replacement = insert.clone();
        replacement.start_ts -= 1;
        replacement.old_value = vec![1];
        assert!(store.received(&replacement).await.is_err());
        store.committed(&replacement).await?;
        assert_eq!(store.usage.rows, 3);
        assert_eq!(store.batch_span(20, &[], &span(1)).await?, [replacement]);
        assert_eq!(store.batch_span(20, &[], &span(2)).await?, [delete]);
        store.acknowledge(19).await?;
        assert_eq!(store.first(20).await?, Some(20));
        store.acknowledge(20).await?;
        assert_eq!(store.usage.live, 0);
    }
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn table_merge_pages_wide_rows_at_the_same_commit_without_skips() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = open(&root, "merge").await?;
    store.memory_budget(4096).await?;
    let rows = (1..=5)
        .map(|table| {
            let mut row = record(table, 42, 1);
            row.value = (0..800).map(|v| (v + table) as u8).collect();
            row
        })
        .collect::<Vec<_>>();
    store.begin().await?;
    for row in rows.iter().rev() {
        store.committed(row).await?;
    }
    assert_eq!(store.transaction_size(42).await?.0, rows.len());
    assert_eq!(store.batch(42, &[], None).await?, rows[..1]);
    store.finish().await?;
    let mut after = Vec::new();
    for expected in &rows {
        // Reopen the cursor to exercise an exact-key seek without a cached position.
        let mut reader = store.reader(4096).await?;
        assert_eq!(
            reader.batch(42, &after, None).await?,
            std::slice::from_ref(expected)
        );
        after.clone_from(&expected.key);
    }
    assert!(store.batch(42, &after, None).await?.is_empty());
    store.acknowledge_span(&span(3), 42, |_| {}).await?;
    assert_eq!(store.transaction_size(42).await?.0, 4);
    store.acknowledge(42).await?;
    assert_eq!(store.usage.live, 0);
    drop(store);
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test]
async fn replay_accounts_for_replaced_values_and_retires_plans_and_wide_rows() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    for txn in [false, true] {
        let mut store = open(&root, if txn { "tx" } else { "table" }).await?;
        if txn {
            store.use_transaction_order()?;
        }
        let mut row = record(1, 10, 1);
        store.committed(&row).await?;
        let original = store.usage.live;
        store.set_delivery_plan(&row, 1).await?;
        store.begin().await?;
        row.value = vec![42; 256 << 10];
        store.committed(&row).await?;
        assert_eq!(store.delivery_plan(&row).await?, None);
        store.committed(&row).await?;
        let pending = store.db.view(store.tx.as_mut())?;
        let (key, prefix, len) = store
            .db
            .range_with_len(&pending, vec![0]..vec![255], 49)?
            .next()
            .unwrap()?;
        assert_eq!(prefix.len(), 49);
        assert!(len > prefix.len());
        drop(pending);
        store.finish().await?;
        assert_eq!(store.usage.rows, 1);
        assert_eq!(store.usage.live, (key.len() + len + 32) as u64);
        row.value = vec![7; 64];
        store.committed(&row).await?;
        assert_eq!(store.usage.live, original);
        store.set_delivery_plan(&row, 2).await?;
        row.old_value = vec![42; 256 << 10];
        store.committed(&row).await?;
        assert_eq!(store.delivery_plan(&row).await?, None);
        assert_eq!(store.batch(10, &[], None).await?, [row]);
        store.acknowledge(10).await?;
        assert_eq!(store.usage.live, 0);
        assert!(store.entries(vec![0]..vec![255], 1)?.is_empty());
    }
    fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn span_candidates_keep_all_fragments_and_fall_back_for_control_keys() {
    use crate::source::Span;
    let key = record(4, 11, 7).key;
    let split = crate::codec::comparable(&key);
    let mut left = span(4);
    let mut right = left.clone();
    left.end.clone_from(&split);
    right.start = split;
    let ranges = [span(1), left, right, span(9)];
    let matching = Span::candidates(&ranges, &key, |s| s.table_id);
    assert_eq!(matching, &ranges[1..3]);
    assert!(!matching[0].contains(&key));
    assert!(matching[1].contains(&key));
    for id in [2, 5, 10] {
        assert!(Span::candidates(&ranges, &record(id, 11, 7).key, |s| s.table_id).is_empty());
    }
    assert_eq!(
        Span::candidates(&ranges, b"control", |s| s.table_id),
        &ranges
    );
}

#[tokio::test]
async fn repeated_keys_only_block_overlap_across_the_actual_range_boundary() -> Result<()> {
    let root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
    let mut store = open(&root, "cuts").await?;
    store.use_transaction_order()?;
    store.begin().await?;
    for (ts, key) in [
        (10, 1),
        (11, 2),
        (12, 1),
        (12, 2),
        (13, 3),
        (14, 4),
        (15, 5),
    ] {
        store.committed(&record(1, ts, key)).await?;
    }
    store.finish().await?;
    for (end, allowed) in [(10, false), (11, false), (12, true), (13, true)] {
        let (stamps, index) = store.transaction_window(9, 15, b"jobs", true)?;
        assert_eq!(stamps, [10, 11, 12, 13, 14, 15]);
        assert_eq!(index.unwrap().disjoint_tables([end, 15]).is_some(), allowed);
    }
    drop(store);
    fs::remove_dir_all(root)?;
    Ok(())
}
