use super::*;

pub(super) fn row(id: u64) -> EventRow {
    let mut state = id + 73;
    let alphabet = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    EventRow {
        key: id.to_be_bytes().to_vec(),
        start_ts: 10,
        commit_ts: 20,
        r#type: 2,
        op_type: 1,
        value: (0..2 << 20)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                alphabet[((state >> 32) as usize) % 52]
            })
            .collect(),
        ..Default::default()
    }
}
pub(super) fn root() -> PathBuf {
    std::env::temp_dir().join(format!("shared-source-payloads-{}", uuid::Uuid::new_v4()))
}
pub(super) fn allocated(root: &Path) -> u64 {
    if !root.exists() {
        return 0;
    }
    let mut size = 0;
    for entry in fs::read_dir(root).unwrap() {
        let p = entry.unwrap().path();
        let m = fs::symlink_metadata(&p).unwrap();
        assert!(!m.file_type().is_symlink());
        if m.is_dir() {
            size += allocated(&p)
        } else {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                size += m.blocks() * 512;
            }
            #[cfg(not(unix))]
            {
                size += m.len();
            }
        }
    }
    size
}
pub(super) async fn open(
    root: &Path,
    name: &str,
    cache: Arc<payloads::Cache>,
    spec: Spec,
) -> Store {
    Store::open_shared(&root.join(name), "feed", spec, Arc::default(), Some(cache))
        .await
        .unwrap()
}
#[tokio::test]
async fn handoff_shares_large_values_without_retiring_any_part_of_the_producer_tso() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
    let mut producer = open(&root, "producer", cache.clone(), Spec::default()).await;
    let mut receiver = open(&root, "receiver", cache.clone(), Spec::default()).await;
    let rows: Vec<_> = (0..12).map(row).collect();
    for value in &rows {
        producer.committed(value).await.unwrap();
    }
    let one_copy = allocated(&root);
    for value in &rows {
        let mut delivered = value.clone();
        delivered.r#type = 3;
        receiver.received(&delivered).await.unwrap();
    }
    producer.refresh().await.unwrap();
    receiver.refresh().await.unwrap();
    assert_eq!(producer.stats.pending_rows.load(Ordering::Relaxed), 12);
    assert_eq!(receiver.stats.pending_rows.load(Ordering::Relaxed), 12);
    assert_eq!(producer.first(20).await.unwrap(), Some(20));
    assert_eq!(
        producer.transaction_size(20).await.unwrap().1,
        rows.iter().map(Message::encoded_len).sum::<usize>()
    );
    let both = allocated(&root);
    println!(
        "SHARED_PAYLOAD_HANDOFF {}",
        json!({"producer_rows":12,"receiver_rows":12,"one_copy_bytes":one_copy,"both_caches_bytes":both,"partial_tso_not_retired":true})
    );
    assert!(
        both <= one_copy + (1 << 20),
        "duplicated live source payloads: one={one_copy}, both={both}"
    );
    drop(receiver);
    drop(producer);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn retiring_one_owner_keeps_other_rows_readable_and_last_ack_releases_payload_files() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
    let mut producer = open(&root, "producer", cache.clone(), Spec::default()).await;
    let mut receiver = open(&root, "receiver", cache.clone(), Spec::default()).await;
    let value = row(9);
    let mut delivered = value.clone();
    delivered.r#type = 3;
    producer.committed(&value).await.unwrap();
    receiver.received(&delivered).await.unwrap();
    producer.acknowledge(20).await.unwrap();
    drop(producer);
    assert_eq!(
        receiver.batch(20, &[], None).await.unwrap(),
        vec![delivered]
    );
    receiver.acknowledge(20).await.unwrap();
    receiver.refresh().await.unwrap();
    assert_eq!(receiver.stats.pending_rows.load(Ordering::Relaxed), 0);
    let bytes = allocated(&root);
    println!(
        "SHARED_PAYLOAD_LAST_ACK {}",
        json!({"allocated_bytes":bytes})
    );
    assert!(
        bytes < 1 << 20,
        "retired source payload remains allocated: {bytes}"
    );
    drop(receiver);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn per_owner_disk_quota_failure_does_not_remove_another_owners_shared_value() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
    let value = row(31);
    let mut good = open(
        &root,
        "good",
        cache.clone(),
        Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 8 << 20,
        },
    )
    .await;
    good.committed(&value).await.unwrap();
    let mut bad = open(
        &root,
        "bad",
        cache.clone(),
        Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 1 << 20,
        },
    )
    .await;
    let error = bad
        .committed(&value)
        .await
        .expect_err("owner quota must include payload bytes");
    assert!(error.is::<Fatal>());
    drop(bad);
    assert_eq!(good.batch(20, &[], None).await.unwrap(), vec![value]);
    drop(good);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn live_stream_releases_retired_payloads_while_later_commits_remain_pending() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("payloads")).unwrap();
    let mut store = open(
        &root,
        "stream",
        cache.clone(),
        Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 8 << 20,
        },
    )
    .await;
    for id in 0..24 {
        if id >= 4 {
            store.acknowledge(20 + id - 4).await.unwrap();
        }
        let mut value = row(id);
        value.commit_ts = 20 + id;
        store.committed(&value).await.unwrap();
        store.refresh().await.unwrap();
        assert!(
            allocated(&root) <= 8 << 20,
            "retired payload leases accumulated in a live stream"
        );
    }
    assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 4);
    drop(store);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
