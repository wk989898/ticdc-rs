use super::*;

fn directory() -> PathBuf {
    std::env::temp_dir().join(format!(
        "ticdc-rs-range-presence-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn span(start: u64, end: u64) -> crate::source::Span {
    crate::source::Span {
        table_id: 1,
        start: crate::codec::comparable(&start.to_be_bytes()),
        end: crate::codec::comparable(&end.to_be_bytes()),
    }
}

fn row(key: u64, ts: u64) -> EventRow {
    EventRow {
        key: key.to_be_bytes().to_vec(),
        value: vec![b'x'; 16],
        op_type: 1,
        commit_ts: ts,
        ..Default::default()
    }
}

#[tokio::test]
async fn range_presence_matches_stamps_and_respects_selection() {
    let root = directory();
    let mut store = Store::open(&root, "presence", Spec::default(), Arc::default())
        .await
        .unwrap();
    for (key, ts) in [(10, 100), (20, 200), (40, 300), (80, u64::MAX)] {
        store.committed(&row(key, ts)).await.unwrap();
    }
    for selected in [
        None,
        Some(vec![]),
        Some(vec![200]),
        Some(vec![300, u64::MAX]),
    ] {
        store.selection = selected.map(Arc::new);
        for range in [
            span(0, 100),
            span(20, 80),
            span(80, 81),
            span(21, 40),
            span(80, 20),
        ] {
            for after in [
                None,
                Some(0),
                Some(199),
                Some(200),
                Some(300),
                Some(u64::MAX),
            ] {
                for upper in [0, 100, 199, 200, 300, u64::MAX] {
                    let expected = !store
                        .span_stamps(after, upper, &range)
                        .await
                        .unwrap()
                        .is_empty();
                    assert_eq!(
                        store.span_has_rows(after, upper, &range).await.unwrap(),
                        expected
                    );
                }
            }
        }
    }
    store.selection = None;
    let range = span(500, 501);
    let mut reader = store.reader(1 << 20).await.unwrap();
    assert!(!reader.span_has_rows(None, u64::MAX, &range).await.unwrap());
    store.committed(&row(500, u64::MAX)).await.unwrap();
    assert!(reader.span_has_rows(None, u64::MAX, &range).await.unwrap());
    assert!(!reader
        .span_has_rows(Some(u64::MAX), u64::MAX, &range)
        .await
        .unwrap());
    drop(reader);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn stamp_scan_preserves_the_cutover_timestamp_and_batches_in_order() {
    let root = directory();
    let mut store = Store::open(&root, "stamps", Spec::default(), Arc::default())
        .await
        .unwrap();
    store.begin().await.unwrap();
    // The time scan reaches its budget in the middle of commit 512. Its last
    // matching range row must be found by the fallback index.
    for ts in 1..=512 {
        store.committed(&row(1, ts)).await.unwrap();
    }
    for ts in 512..=700 {
        store.committed(&row(100, ts)).await.unwrap();
    }
    store.finish().await.unwrap();
    let range = span(100, 101);
    assert_eq!(
        store.first_span_stamp(0, 700, &range).await.unwrap(),
        Some(512)
    );
    assert_eq!(
        store.span_stamps(Some(0), 700, &range).await.unwrap(),
        (512..640).collect::<Vec<_>>(),
    );
    assert_eq!(
        store.span_stamps(Some(639), 700, &range).await.unwrap(),
        (640..=700).collect::<Vec<_>>(),
    );
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn a_page_of_delivery_plans_commits_once() {
    let root = directory();
    let mut store = Store::open(&root, "plans", Spec::default(), Arc::default())
        .await
        .unwrap();
    let first = row(1, 100);
    let second = row(2, 100);
    store.begin().await.unwrap();
    store.committed(&first).await.unwrap();
    store.committed(&second).await.unwrap();
    store.finish().await.unwrap();

    let before = store.transactions;
    store
        .set_delivery_plans(&[(&first, 1), (&second, 4)])
        .await
        .unwrap();
    assert_eq!(store.transactions - before, 1);
    assert_eq!(store.delivery_plan(&first).await.unwrap(), Some(1));
    assert_eq!(store.delivery_plan(&second).await.unwrap(), Some(4));
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn range_presence_stops_after_one_matching_row() {
    let root = directory();
    let mut store = Store::open(&root, "presence-budget", Spec::default(), Arc::default())
        .await
        .unwrap();
    for key in 1..=512 {
        store.committed(&row(key, key + 100)).await.unwrap();
    }
    let present = store
        .span_has_rows(None, 1000, &span(0, 1000))
        .await
        .unwrap();
    assert_eq!(
        store.range_presence_steps, 1,
        "presence check walked more than one matching record"
    );
    drop(store);
    fs::remove_dir_all(root).unwrap();
    assert!(present);
}

#[tokio::test]
async fn range_presence_uses_the_time_index_for_an_empty_window() {
    let root = directory();
    let mut store = Store::open(&root, "presence-empty", Spec::default(), Arc::default())
        .await
        .unwrap();
    store.begin().await.unwrap();
    for key in 1..=1024 {
        store.committed(&row(key, 100)).await.unwrap();
    }
    store.committed(&row(2048, 200)).await.unwrap();
    store.finish().await.unwrap();
    assert!(!store.span_has_rows(Some(100), 200, &span(0, 1025)).await.unwrap());
    assert!(store.range_presence_steps < 100);
    store.committed(&row(1024, 200)).await.unwrap();
    assert!(store.span_has_rows(Some(100), 200, &span(0, 1025)).await.unwrap());
    drop(store);
    fs::remove_dir_all(root).unwrap();
}
