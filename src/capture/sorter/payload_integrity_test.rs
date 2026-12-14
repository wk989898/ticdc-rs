use super::*;
fn value() -> EventRow {
    EventRow {
        key: b"key".to_vec(),
        start_ts: 10,
        commit_ts: 20,
        r#type: 3,
        op_type: 1,
        value: (0..2 << 20)
            .map(|n| ((n * 73 + n / 103) % 251) as u8)
            .collect(),
        ..Default::default()
    }
}
fn root() -> PathBuf {
    std::env::temp_dir().join(format!("payload-integrity-{}", uuid::Uuid::new_v4()))
}
fn random_value() -> EventRow {
    let mut r = value();
    let mut state = 93_u64;
    for byte in &mut r.value {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        *byte = (state >> 32) as u8;
    }
    r
}
fn file(root: &Path) -> PathBuf {
    for e in fs::read_dir(root).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            if let Some(found) = find(&p) {
                return found;
            }
        }
    }
    panic!("missing spilled source payload")
}
fn find(root: &Path) -> Option<PathBuf> {
    for e in fs::read_dir(root).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            if let Some(f) = find(&p) {
                return Some(f);
            }
        } else if p.extension().is_some_and(|e| e == "value") {
            return Some(p);
        }
    }
    None
}
async fn open(root: &Path, cache: Arc<payloads::Cache>) -> Store {
    Store::open_shared(
        &root.join("rows"),
        "feed",
        Spec::default(),
        Arc::default(),
        Some(cache),
    )
    .await
    .unwrap()
}
#[tokio::test]
async fn corrupt_and_oversized_shared_files_fail_before_advancing_the_read_cursor() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("values")).unwrap();
    let mut store = open(&root, cache.clone()).await;
    let row = random_value();
    store.committed(&row).await.unwrap();
    let path = file(&root);
    let original = fs::read(&path).unwrap();
    fs::write(&path, b"corrupt").unwrap();
    assert!(store.batch(20, &[], None).await.is_err());
    assert!(store.cursor.is_none());
    let f = OpenOptions::new().write(true).open(&path).unwrap();
    f.set_len(row_storage::MAX_RAW as u64 + 33).unwrap();
    drop(f);
    assert!(store.batch(20, &[], None).await.is_err());
    assert!(store.cursor.is_none());
    fs::write(&path, original).unwrap();
    assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row]);
    drop(store);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn shared_reference_length_and_metadata_remain_bound_to_original_logical_row() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("values")).unwrap();
    let mut store = open(&root, cache.clone()).await;
    let row = random_value();
    store.committed(&row).await.unwrap();
    let mut raw = store
        .get(&Store::row_key(Index::Pending, row.commit_ts, &row.key))
        .unwrap()
        .unwrap()
        .to_vec();
    assert!(payloads::is_reference(&raw));
    let original = raw.clone();
    raw[5..9].copy_from_slice(&((row.encoded_len() - 1) as u32).to_le_bytes());
    store
        .mutate(|db, tx, quota| {
            db.put(
                tx,
                Store::row_key(Index::Pending, row.commit_ts, &row.key),
                raw,
                quota,
            )
        })
        .await
        .unwrap();
    assert!(store.batch(20, &[], None).await.is_err());
    store
        .mutate(|db, tx, quota| {
            db.put(
                tx,
                Store::row_key(Index::Pending, row.commit_ts, &row.key),
                original,
                quota,
            )
        })
        .await
        .unwrap();
    assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row]);
    drop(store);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn active_store_keeps_process_cache_ownership_after_the_callers_handle_is_dropped() {
    let root = root();
    let path = root.join("values");
    let cache = payloads::Cache::open(&path).unwrap();
    let mut store = open(&root, cache.clone()).await;
    let row = random_value();
    store.committed(&row).await.unwrap();
    drop(cache);
    assert!(payloads::Cache::open(&path).is_err());
    assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![row]);
    drop(store);
    assert!(payloads::Cache::open(&path).is_ok());
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn reference_metadata_corruption_is_rejected() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("values")).unwrap();
    let mut store = open(&root, cache.clone()).await;
    let row = random_value();
    store.committed(&row).await.unwrap();
    let raw = store
        .get(&Store::row_key(Index::Pending, row.commit_ts, &row.key))
        .unwrap()
        .unwrap()
        .to_vec();
    assert!(payloads::is_reference(&raw));
    let mut metadata = EventRow::decode(&raw[payloads::HEADER..]).unwrap();
    metadata.key[0] ^= 1;
    let mut changed = raw[..payloads::HEADER].to_vec();
    changed.extend(metadata.encode_to_vec());
    assert_eq!(changed.len(), raw.len());
    store
        .mutate(|db, tx, quota| {
            db.put(
                tx,
                Store::row_key(Index::Pending, row.commit_ts, &row.key),
                changed,
                quota,
            )
        })
        .await
        .unwrap();
    assert!(
        store.batch(20, &[], None).await.is_err(),
        "corrupt reference metadata accepted"
    );
    assert!(store.cursor.is_none());
    drop(store);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn ignored_large_prewrites_do_not_reserve_additional_payload_quota() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("values")).unwrap();
    let mut store = Store::open_shared(
        &root.join("rows"),
        "feed",
        Spec {
            memory_quota_bytes: 1 << 20,
            disk_quota_bytes: 4 << 20,
        },
        Arc::default(),
        Some(cache.clone()),
    )
    .await
    .unwrap();
    let mut original = random_value();
    original.commit_ts = 0;
    original.generation = 10;
    original.r#type = crate::cdcpb::event::LogType::Prewrite as i32;
    store.prewrite(7, &original).await.unwrap();
    store.refresh().await.unwrap();
    let mut stale = original.clone();
    stale.generation = 9;
    stale.value[0] ^= 1;
    store
        .prewrite(7, &stale)
        .await
        .expect("ignored prewrite consumed payload quota");
    let mut heartbeat = original.clone();
    heartbeat.old_value = std::mem::take(&mut heartbeat.value);
    store
        .prewrite(7, &heartbeat)
        .await
        .expect("ignored heartbeat consumed payload quota");
    let committed = store
        .commit(
            7,
            EventRow {
                key: original.key.clone(),
                start_ts: 10,
                commit_ts: 20,
                r#type: 2,
                op_type: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        committed.value == original.value,
        "ignored prewrite changed the assembled value"
    );
    drop(store);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn handed_reference_survives_owner_acknowledgement_until_reader_decodes_it() {
    let root = root();
    let cache = payloads::Cache::open(&root.join("values")).unwrap();
    let mut owner = open(&root, cache.clone()).await;
    let row = random_value();
    owner.committed(&row).await.unwrap();
    let mut reader = owner.reader(1 << 20).await.unwrap();
    let arrived = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    *reader._files.read_pause.lock().unwrap() = Some((arrived.clone(), resume.clone()));
    let task = tokio::spawn(async move { reader.batch(20, &[], None).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), arrived.notified())
        .await
        .unwrap();
    let ack = tokio::time::timeout(std::time::Duration::from_secs(5), owner.acknowledge(20)).await;
    resume.notify_one();
    let result = task.await.unwrap();
    assert!(
        matches!(ack, Ok(Ok(()))),
        "reader test did not reach concurrent retirement"
    );
    let rows = result.expect("in-flight reader lost shared payload");
    assert!(
        rows.len() == 1 && rows[0] == row,
        "row changed across concurrent retirement"
    );
    owner.refresh().await.unwrap();
    drop(owner);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn read_only_cache_rejects_writes_before_allocating_value_files() {
    fn count(root: &Path) -> usize {
        fs::read_dir(root)
            .unwrap()
            .map(|e| {
                let p = e.unwrap().path();
                if p.is_dir() {
                    count(&p)
                } else {
                    usize::from(p.extension().is_some_and(|ext| ext == "value"))
                }
            })
            .sum()
    }
    let root = root();
    let cache = payloads::Cache::open(&root.join("values")).unwrap();
    let mut owner = open(&root, cache.clone()).await;
    let mut row = random_value();
    owner.committed(&row).await.unwrap();
    let before = count(&root);
    assert_eq!(before, 1);
    let mut reader = owner.reader(1 << 20).await.unwrap();
    row.value[0] ^= 1;
    assert!(reader.committed(&row).await.is_err());
    assert_eq!(
        count(&root),
        before,
        "read-only cache operation allocated a payload"
    );
    drop(reader);
    drop(owner);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
