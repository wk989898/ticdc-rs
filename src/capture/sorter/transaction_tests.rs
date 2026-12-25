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
    assert!(independent.is_none());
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
    assert!(store
        .entries(Store::span_bounds(&span.start, &span.end), 1)?
        .is_empty());
    let (stamps, independent) = store.transaction_window(29, 31, prefix, true)?;
    assert_eq!(stamps, [30]);
    assert_eq!(
        store.transaction_window(29, 31, prefix, false)?,
        (vec![30], None)
    );
    assert_eq!(independent, Some(BTreeSet::from([1])));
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
