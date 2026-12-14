use super::*;

fn row(id: u64, bytes: usize, alphabet: bool) -> EventRow {
    let mut state = id + 17;
    let letters = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let value = (0..bytes)
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let byte = (state >> 32) as u8;
            if alphabet {
                letters[usize::from(byte) % 52]
            } else {
                byte
            }
        })
        .collect();
    EventRow {
        key: id.to_be_bytes().to_vec(),
        value,
        start_ts: 10,
        commit_ts: 20,
        op_type: 1,
        ..Default::default()
    }
}
fn frame(row: &EventRow) -> Vec<u8> {
    let raw = row.encode_to_vec();
    let mut compressor = zstd::bulk::Compressor::new(1).unwrap();
    compressor.include_checksum(true).unwrap();
    let compressed = compressor.compress(&raw).unwrap();
    let mut bytes = row_storage::PREFIX.to_vec();
    bytes.push(1);
    bytes.extend((raw.len() as u32).to_le_bytes());
    bytes.extend(compressed);
    bytes
}
async fn store() -> (PathBuf, Store) {
    let root = std::env::temp_dir().join(format!("source-row-budget-{}", uuid::Uuid::new_v4()));
    let store = Store::open(&root, "feed", Spec::default(), Arc::default())
        .await
        .unwrap();
    (root, store)
}
async fn insert(store: &mut Store, row: &EventRow, raw: Vec<u8>, size: Option<i64>) {
    store
        .write_encoded_pending(
            row,
            false,
            row_storage::Encoded {
                bytes: raw,
                logical_size: size,
            },
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn large_prewrite_and_initialization_records_are_lossless_and_compact() {
    let expected = row(1, 15_000_000, true);
    let (root, mut store) = store().await;
    store.prewrite(7, &expected).await.unwrap();
    let key = Store::region_key(Index::Prewrite, 7, &expected);
    let bytes = store.get(&key).unwrap().unwrap().len();
    assert!(
        bytes * 5 <= expected.encoded_len() * 4,
        "uncompressed source prewrite: {bytes}"
    );
    let mut commit = expected.clone();
    commit.value.clear();
    assert_eq!(
        store.commit(7, commit.clone()).await.unwrap().unwrap(),
        expected
    );
    store.prewrite(7, &expected).await.unwrap();
    store.remember("commits", 7, &commit).await.unwrap();
    assert!(store
        .initialize_admitted(7, 0, &mut || async { true })
        .await
        .unwrap());
    assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![expected]);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn compact_pending_storage_keeps_logical_totals_transaction_sizes_and_acknowledgement() {
    let rows: Vec<_> = (1..=3).map(|id| row(id, 512 << 10, true)).collect();
    let logical: usize = rows.iter().map(EventRow::encoded_len).sum();
    let (root, mut store) = store().await;
    for row in &rows {
        store.committed(row).await.unwrap();
    }
    store.refresh().await.unwrap();
    assert_eq!(store.transaction_size(20).await.unwrap(), (3, logical));
    assert_eq!(
        store.stats.pending_bytes.load(Ordering::Relaxed),
        logical as u64
    );
    let prefix = storage::key(Index::Pending, &[]);
    let stored: usize = store
        .entries(prefix.clone()..storage::end(prefix), usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(_, raw)| raw.len())
        .sum();
    assert!(
        stored * 5 <= logical * 4,
        "uncompressed pending source records: {stored}"
    );
    store.acknowledge(20).await.unwrap();
    assert_eq!(store.stats.pending_rows.load(Ordering::Relaxed), 0);
    assert_eq!(store.stats.pending_bytes.load(Ordering::Relaxed), 0);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn compressed_batches_use_original_sizes_and_reject_corrupt_size_metadata() {
    let rows: Vec<_> = (1..=8).map(|id| row(id, 400 << 10, true)).collect();
    let (root, mut store) = store().await;
    for row in &rows {
        insert(&mut store, row, frame(row), Some(row.encoded_len() as i64)).await;
    }
    let mut actual = Vec::new();
    let mut after = Vec::new();
    loop {
        let batch = store.batch(20, &after, None).await.unwrap();
        if batch.is_empty() {
            break;
        }
        assert_eq!(batch.len(), 2);
        assert!(batch.iter().map(EventRow::encoded_len).sum::<usize>() <= store.spec.batch_bytes());
        after = batch.last().unwrap().key.clone();
        actual.extend(batch);
    }
    assert_eq!(actual, rows);
    assert_eq!(store.stats.max_batch_rows.load(Ordering::Relaxed), 2);
    assert_eq!(
        store.stats.max_batch_bytes.load(Ordering::Relaxed),
        (rows[0].encoded_len() * 2) as u64
    );
    let first = &rows[0];
    let order = Store::row_key(Index::Order, first.commit_ts, &order_key(first));
    store
        .mutate(|db, tx, quota| {
            db.put(
                tx,
                order,
                [&1u64.to_be_bytes()[..], &first.key].concat(),
                quota,
            )
        })
        .await
        .unwrap();
    assert!(store.batch(20, &[], None).await.is_err());
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn legacy_small_and_incompressible_protobuf_records_remain_compatible() {
    for row in [row(1, 16, true), row(2, row_storage::MIN_RAW * 2, false)] {
        let raw = row.encode_to_vec();
        let encoded = row_storage::encode(&row);
        assert_eq!(encoded.bytes, raw);
        assert_eq!(encoded.logical_size, None);
        assert_eq!(row_storage::logical_len(&raw).unwrap(), raw.len());
        assert_eq!(row_storage::decode(&raw).unwrap(), row);
    }
    let legacy = row(3, 1 << 20, true);
    assert_eq!(
        row_storage::decode(&legacy.encode_to_vec()).unwrap(),
        legacy
    );
}

#[tokio::test]
async fn configured_event_store_writes_use_native_threshold_and_decode_all_versions() {
    let original = row(1, 32, false);
    let (root, mut store) = store().await;
    let mut policy = event_store_options::Spec {
        compression_threshold: (40
            + original.key.len()
            + original.value.len()
            + original.old_value.len()) as i64,
        enable_zstd_compression: true,
        ..Default::default()
    };
    store.event_store_compression(policy);
    let plain = store.encode_row(&original).await.unwrap();
    assert_eq!(plain.bytes, original.encode_to_vec());
    policy.compression_threshold -= 1;
    store.event_store_compression(policy);
    let compressed = store.encode_row(&original).await.unwrap();
    assert_eq!(&compressed.bytes[..5], b"\xffSRC\x03");
    assert_eq!(compressed.logical_size, Some(original.encoded_len() as i64));
    assert_eq!(row_storage::decode(&compressed.bytes).unwrap(), original);
    store.committed(&original).await.unwrap();
    assert_eq!(
        store.batch(20, &[], None).await.unwrap(),
        vec![original.clone()]
    );
    policy.enable_zstd_compression = false;
    store.event_store_compression(policy);
    let large = row(2, row_storage::MIN_RAW * 2, true);
    assert_eq!(
        store.encode_row(&large).await.unwrap().bytes,
        large.encode_to_vec()
    );
    let legacy = row_storage::encode(&large);
    assert_eq!(&legacy.bytes[..5], b"\xffSRC\x01");
    assert_eq!(row_storage::decode(&legacy.bytes).unwrap(), large);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compressed_cache_frames_check_version_length_checksum_and_single_frame_bounds() {
    let row = row(1, row_storage::MIN_RAW, true);
    let good = frame(&row);
    assert_eq!(row_storage::decode(&good).unwrap(), row);
    assert_eq!(row_storage::logical_len(&good).unwrap(), row.encoded_len());
    let mut cases = vec![good[..good.len() - 1].to_vec()];
    let mut bad = good.clone();
    bad[4] = 2;
    cases.push(bad);
    let mut bad = good.clone();
    bad[5..9].copy_from_slice(&((row_storage::MAX_RAW + 1) as u32).to_le_bytes());
    cases.push(bad);
    let mut bad = good.clone();
    bad[5..9].copy_from_slice(&((row.encoded_len() - 1) as u32).to_le_bytes());
    cases.push(bad);
    let mut bad = good.clone();
    let at = bad.len() / 2;
    bad[at] ^= 0x40;
    cases.push(bad);
    let mut bad = good.clone();
    bad.push(0);
    cases.push(bad);
    let mut bad = good.clone();
    bad.extend(&good[9..]);
    cases.push(bad);
    for (index, bad) in cases.iter().enumerate() {
        assert!(row_storage::decode(bad).is_err(), "bad frame {index}");
    }
}

#[tokio::test]
async fn logical_duplicates_keep_delivery_plans_across_encodings_and_real_changes_reset_them() {
    let original = row(1, row_storage::MIN_RAW * 2, true);
    let (root, mut store) = store().await;
    insert(&mut store, &original, original.encode_to_vec(), None).await;
    store.set_delivery_plan(&original, 2).await.unwrap();
    store.committed(&original).await.unwrap();
    assert_eq!(store.delivery_plan(&original).await.unwrap(), Some(2));
    store.committed(&original).await.unwrap();
    assert_eq!(store.delivery_plan(&original).await.unwrap(), Some(2));
    let mut changed = original.clone();
    changed.value.extend(b"different");
    store.committed(&changed).await.unwrap();
    assert_eq!(store.delivery_plan(&changed).await.unwrap(), None);
    assert!(store.received(&changed).await.is_err());
    store.refresh().await.unwrap();
    assert_eq!(
        store.stats.pending_bytes.load(Ordering::Relaxed),
        changed.encoded_len() as u64
    );
    assert_eq!(store.batch(20, &[], None).await.unwrap(), vec![changed]);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "requires a frozen native source protobuf row; storage evidence only"]
async fn native_source_record_storage_profile() {
    let raw = fs::read(std::env::var("TICDC_NATIVE_SOURCE_ROW").unwrap()).unwrap();
    let row = EventRow::decode(raw.as_slice()).unwrap();
    assert!(row.value.len() >= 15_000_000);
    let encoded = row_storage::encode(&row);
    assert_eq!(row_storage::decode(&encoded.bytes).unwrap(), row);
    let (root, mut store) = store().await;
    store.prewrite(7, &row).await.unwrap();
    store.refresh().await.unwrap();
    println!(
        "SOURCE_RECORD_PROFILE {}",
        json!({"raw_protobuf_bytes":raw.len(),"encoded_bytes":encoded.bytes.len(),"physical_cache_bytes":store.stats.disk_bytes.load(Ordering::Relaxed),"wire_values_unchanged":true})
    );
    drop(store);
    fs::remove_dir_all(root).unwrap();
}
