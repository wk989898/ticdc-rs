use super::payload_budget_test::{allocated, open, root, row};
use super::*;

async fn rows(store: &mut Store, until: u64, expected: usize) -> Vec<EventRow> {
    let mut result = Vec::new();
    let mut after = Vec::new();
    for _ in 0..=expected {
        let batch = store.batch(until, &after, None).await.unwrap();
        if batch.is_empty() {
            return result;
        }
        after = batch.last().unwrap().key.clone();
        result.extend(batch);
        assert!(result.len() <= expected, "source pagination repeated rows");
    }
    panic!("source pagination did not finish within the expected row count")
}

fn value_files(root: &Path) -> usize {
    fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_dir())
        .flat_map(|p| fs::read_dir(p).unwrap())
        .filter(|p| {
            p.as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|s| s == "value")
        })
        .count()
}
#[tokio::test]
async fn shared_resident_values_keep_both_complete_transactions_until_the_last_ack() {
    let root = root();
    let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
    let mut producer = open(&root, "producer", cache.clone(), Spec::default()).await;
    let mut receiver = open(&root, "receiver", cache.clone(), Spec::default()).await;
    let values: Vec<_> = (0..4).map(row).collect();
    for row in &values {
        producer.committed(row).await.unwrap();
    }
    producer.refresh().await.unwrap();
    let one = cache.resident_bytes();
    for row in &values {
        receiver.received(row).await.unwrap();
    }
    println!(
        "RESIDENT_PAYLOAD_HANDOFF {}",
        json!({"rows_per_owner":4,"memory_limit":8<<20,"single_owner_resident_bytes":one,"two_owners_resident_bytes":cache.resident_bytes(),"allocated_bytes":allocated(&root),"value_files":value_files(&root.join("values"))})
    );
    assert!(one > 0 && one <= 8 << 20, "resident cache is unused");
    assert_eq!(
        one,
        cache.resident_bytes(),
        "handoff duplicates resident bodies"
    );
    assert_eq!(
        value_files(&root.join("values")),
        0,
        "resident values were also spilled"
    );
    assert!(allocated(&root) < 1 << 20);
    assert_eq!(producer.first(20).await.unwrap(), Some(20));
    assert_eq!(producer.transaction_size(20).await.unwrap().0, 4);
    assert_eq!(receiver.transaction_size(20).await.unwrap().0, 4);
    assert_eq!(
        producer.stats.disk_bytes.load(Ordering::Relaxed),
        allocated(&root.join("producer"))
    );
    producer.acknowledge(20).await.unwrap();
    drop(producer);
    assert_eq!(cache.resident_bytes(), one);
    assert_eq!(rows(&mut receiver, 20, values.len()).await, values);
    receiver.acknowledge(20).await.unwrap();
    println!(
        "RESIDENT_PAYLOAD_LAST_ACK {}",
        json!({"resident_bytes":cache.resident_bytes(),"allocated_bytes":allocated(&root)})
    );
    assert_eq!(cache.resident_bytes(), 0);
    drop(receiver);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[test]
fn full_memory_budget_spills_new_values_and_reuses_capacity_after_the_last_holder() {
    let root = root();
    let path = root.join("values");
    let cache = payloads::Cache::with_memory(&path, 3 << 20).unwrap();
    let a = vec![31; 2 << 20];
    let b = vec![47; 2 << 20];
    let first = cache.put(Sha256::digest(&a).into(), &a).unwrap();
    let duplicate = cache.put(Sha256::digest(&a).into(), &a).unwrap();
    let spilled = cache.put(Sha256::digest(&b).into(), &b).unwrap();
    assert_eq!(
        cache.resident_bytes(),
        2 << 20,
        "bounded resident admission is unused"
    );
    assert_eq!(value_files(&path), 1);
    drop(first);
    assert_eq!(cache.resident_bytes(), 2 << 20);
    drop(duplicate);
    assert_eq!(cache.resident_bytes(), 0);
    let third = vec![59; 2 << 20];
    let admitted = cache.put(Sha256::digest(&third).into(), &third).unwrap();
    assert_eq!(cache.resident_bytes(), 2 << 20);
    assert_eq!(value_files(&path), 1);
    drop(spilled);
    drop(admitted);
    assert_eq!(cache.resident_bytes(), 0);
    assert_eq!(value_files(&path), 0);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[test]
fn concurrent_distinct_values_share_one_process_budget() {
    let root = root();
    let path = root.join("values");
    let cache = payloads::Cache::with_memory(&path, 4 << 20).unwrap();
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let tasks: Vec<_> = (0..8)
        .map(|i| {
            let cache = cache.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let bytes = vec![i; 2 << 20];
                barrier.wait();
                cache.put(Sha256::digest(&bytes).into(), &bytes).unwrap()
            })
        })
        .collect();
    let blobs: Vec<_> = tasks.into_iter().map(|p| p.join().unwrap()).collect();
    assert_eq!(
        cache.resident_bytes(),
        4 << 20,
        "process budget is unused or overcommitted"
    );
    assert_eq!(value_files(&path), 6);
    drop(blobs);
    assert_eq!(cache.resident_bytes(), 0);
    assert_eq!(value_files(&path), 0);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn each_owner_reserves_the_full_value_even_when_the_body_is_resident() {
    let root = root();
    let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
    let value = row(31);
    let mut good = open(&root, "good", cache.clone(), Spec::default()).await;
    good.committed(&value).await.unwrap();
    let before = cache.resident_bytes();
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
        .expect_err("resident data bypassed owner quota");
    assert!(error.is::<Fatal>());
    drop(bad);
    assert_eq!(before, cache.resident_bytes());
    assert_eq!(good.batch(20, &[], None).await.unwrap(), vec![value]);
    drop(good);
    assert_eq!(cache.resident_bytes(), 0);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn buffered_reader_keeps_resident_values_after_the_last_owner_ack() {
    let root = root();
    let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
    let mut store = open(&root, "owner", cache.clone(), Spec::default()).await;
    let value = row(44);
    store.committed(&value).await.unwrap();
    let held = cache.resident_bytes();
    assert!(held > 0, "resident reader path is unused");
    let mut reader = store.reader(1 << 20).await.unwrap();
    let arrived = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    *reader._files.read_pause.lock().unwrap() = Some((arrived.clone(), resume.clone()));
    let task = tokio::spawn(async move { reader.batch(20, &[], None).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), arrived.notified())
        .await
        .unwrap();
    let ack = tokio::time::timeout(std::time::Duration::from_secs(5), store.acknowledge(20)).await;
    let still_held = cache.resident_bytes();
    resume.notify_one();
    assert!(
        matches!(ack, Ok(Ok(()))),
        "resident reader did not overlap acknowledgement"
    );
    assert_eq!(still_held, held);
    assert_eq!(task.await.unwrap().unwrap(), vec![value]);
    assert_eq!(cache.resident_bytes(), 0);
    drop(store);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn read_only_and_stale_updates_do_not_allocate_resident_values() {
    let root = root();
    let cache = payloads::Cache::with_memory(&root.join("values"), 8 << 20).unwrap();
    let mut store = open(&root, "owner", cache.clone(), Spec::default()).await;
    let mut value = row(51);
    value.commit_ts = 0;
    value.generation = 10;
    store.prewrite(7, &value).await.unwrap();
    let held = cache.resident_bytes();
    assert!(held > 0, "resident update path is unused");
    let mut old = value.clone();
    old.generation = 9;
    old.value[0] ^= 1;
    store.prewrite(7, &old).await.unwrap();
    assert_eq!(cache.resident_bytes(), held);
    let mut reader = store.reader(1 << 20).await.unwrap();
    assert!(reader.committed(&row(52)).await.is_err());
    assert_eq!(cache.resident_bytes(), held);
    drop(reader);
    drop(store);
    assert_eq!(cache.resident_bytes(), 0);
    drop(cache);
    fs::remove_dir_all(root).unwrap();
}
