use super::*;

fn ddl(ts: u64) -> Record {
    Record::ddl(
        "db",
        "t",
        1,
        ts,
        18,
        "ALTER TABLE t COMMENT='gc'",
        Default::default(),
    )
    .unwrap()
}
async fn archive(stamps: &[u64]) -> (PathBuf, Writer) {
    let root = std::env::temp_dir().join(format!("native-gc-budget-{}", unique_id().unwrap()));
    let mut writer = Writer::open(
        &root,
        Some(Meta::new(10, serde_json::json!({})).unwrap()),
        16 << 20,
    )
    .await
    .unwrap();
    for &ts in stamps {
        writer.begin().await.unwrap();
        writer.append(vec![ddl(ts)]).await.unwrap();
        writer.commit(serde_json::json!({}), ts, 10).await.unwrap();
    }
    (root, writer)
}
async fn count(writer: &mut Writer) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM segments")
        .fetch_one(&mut writer.db)
        .await
        .unwrap()
}
#[tokio::test]
async fn native_gc_keeps_checkpoint_equality_and_mixed_segments_after_restart() {
    let (root, mut writer) = archive(&[20]).await;
    writer.begin().await.unwrap();
    writer.append(vec![ddl(25), ddl(30)]).await.unwrap();
    writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
    writer.begin().await.unwrap();
    writer.append(vec![ddl(40)]).await.unwrap();
    writer.commit(serde_json::json!({}), 40, 10).await.unwrap();
    let retired: String = sqlx::query_scalar("SELECT name FROM segments WHERE max_ts=?")
        .bind(stamp(20))
        .fetch_one(&mut writer.db)
        .await
        .unwrap();
    writer.native_gc = true;
    writer.checkpoint(30).await.unwrap();
    println!(
        "NATIVE_GC_BOUNDARY {}",
        serde_json::json!({"checkpoint":writer.meta.checkpoint,"floor":writer.meta.floor(),"segments":count(&mut writer).await})
    );
    assert_eq!(
        writer.meta.floor(),
        29,
        "native GC must retire the delivered strict prefix"
    );
    assert!(!root.join(retired).exists());
    assert_eq!(count(&mut writer).await, 2);
    let native = root.join(format!(
        "ticdc-rs_default_{}_meta_{}.meta",
        writer.meta.id, writer.meta.id
    ));
    assert_eq!(fs::read(&native).unwrap(), codec::meta(30, 40).unwrap());
    let mut reader = Reader::open(&root).await.unwrap();
    assert_eq!(reader.first(29, 40).await.unwrap(), Some(30));
    assert_eq!(reader.batch(25, 0, 1024).await.unwrap().len(), 1);
    drop(reader);
    drop(writer);
    let mut writer = Writer::open(&root, None, 16 << 20).await.unwrap();
    assert_eq!(writer.meta.floor(), 29);
    writer.native_gc = true;
    writer.checkpoint(40).await.unwrap();
    assert_eq!(writer.meta.floor(), 39);
    assert_eq!(count(&mut writer).await, 1);
    assert_eq!(fs::read(native).unwrap(), codec::meta(40, 40).unwrap());
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn native_gc_retries_replay_pins_and_bounded_batches_without_new_checkpoint() {
    let stamps: Vec<_> = (11..=270).collect();
    let (root, mut writer) = archive(&stamps).await;
    writer.native_gc = true;
    let pin = replay_lock(&root).unwrap();
    pin.try_lock_shared().unwrap();
    writer.checkpoint(270).await.unwrap();
    assert_eq!(writer.meta.floor(), 10);
    assert_eq!(count(&mut writer).await, 260);
    drop(pin);
    writer.native_gc_at = None;
    writer.checkpoint(270).await.unwrap();
    assert_eq!(writer.meta.floor(), 269);
    assert_eq!(
        count(&mut writer).await,
        4,
        "native GC should retire at most 256 segments per pass"
    );
    // Repeat immediately: unchanged delivery must not cause a tight GC loop.
    writer.checkpoint(270).await.unwrap();
    assert_eq!(count(&mut writer).await, 4);
    writer.native_gc_at = None;
    writer.checkpoint(270).await.unwrap();
    assert_eq!(
        count(&mut writer).await,
        1,
        "retry must finish an interrupted bounded pass"
    );
    let mut reader = Reader::open(&root).await.unwrap();
    assert_eq!(reader.first(269, 270).await.unwrap(), Some(270));
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}
#[tokio::test]
async fn standalone_default_retention_stays_independent_of_native_gc() {
    let (root, mut writer) = archive(&[20, 30, 40]).await;
    writer.checkpoint(30).await.unwrap();
    assert_eq!(writer.meta.floor(), 10);
    assert_eq!(count(&mut writer).await, 3);
    writer.retention_seconds = Some(0);
    writer.checkpoint(30).await.unwrap();
    assert_eq!(writer.meta.floor(), 30);
    assert_eq!(count(&mut writer).await, 1);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}
