use super::*;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("redo-private-cleanup-{}", unique_id().unwrap())))
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
        let _ = fs::remove_dir_all(self.0.with_extension("saved"));
    }
}
async fn committed(root: &Path) -> Writer {
    let mut writer = Writer::open(
        root,
        Some(Meta::new(10, serde_json::json!({})).unwrap()),
        1 << 20,
    )
    .await
    .unwrap();
    writer.begin().await.unwrap();
    writer
        .append(vec![codec::Record::ddl(
            "db",
            "items",
            1,
            20,
            18,
            "ALTER TABLE items COMMENT='committed'",
            Default::default(),
        )
        .unwrap()])
        .await
        .unwrap();
    writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
    writer
}
async fn prefix(root: &Path) {
    let mut reader = Reader::open(root).await.unwrap();
    assert_eq!(reader.meta().await.unwrap().resolved, 20);
    assert_eq!(reader.first(10, 30).await.unwrap(), Some(20));
    let records = reader.batch(20, 0, 1 << 20).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1.ts().unwrap(), 20);
    assert!(reader.batch(30, 0, 1 << 20).await.unwrap().is_empty());
    reader.close().await.unwrap();
}
#[tokio::test]
async fn private_cleanup_disappearing_orphan_does_not_interrupt_abort_or_retire_committed_data() {
    let root = Directory::new();
    let mut writer = committed(&root.0).await;
    let public = fs::read_dir(&root.0)
        .unwrap()
        .map(|entry| entry.unwrap())
        .find(|e| e.file_name().to_string_lossy().ends_with(".meta"))
        .unwrap()
        .path();
    let before = fs::read(&public).unwrap();
    writer.begin().await.unwrap();
    writer
        .append(vec![codec::Record::ddl(
            "db",
            "items",
            1,
            30,
            18,
            "ALTER TABLE items COMMENT='unpublished'",
            Default::default(),
        )
        .unwrap()])
        .await
        .unwrap();
    let disappeared = root.0.join(format!(
        "ticdc-rs_default_{}_row_30_{}.log.pending",
        writer.meta.id,
        unique_id().unwrap()
    ));
    fs::write(&disappeared, b"unpublished range attempt").unwrap();
    let remaining = root.0.join("ticdc-rs_live_orphan.tmp");
    fs::write(&remaining, b"unpublished local write").unwrap();
    let foreign = root.0.join("foreign.pending");
    fs::write(&foreign, b"unrelated bytes").unwrap();
    let known = sqlx::query_scalar::<_, String>("SELECT name FROM segments")
        .fetch_all(&mut writer.db)
        .await
        .unwrap()
        .into_iter()
        .collect::<HashSet<_>>();
    let entries = fs::read_dir(&root.0).unwrap().collect::<Vec<_>>();
    assert!(entries
        .iter()
        .any(|e| e.as_ref().unwrap().path() == disappeared));
    // A second cleanup wins after enumeration. No sleeps or repeated racing
    // attempts are needed to exercise the exact stale directory entry.
    let erased = disappeared.clone();
    std::thread::spawn(move || fs::remove_file(erased).unwrap())
        .join()
        .unwrap();
    let result = cleanup_unindexed(entries.into_iter(), &known);
    writer.abort().await.unwrap();
    writer.abort().await.unwrap();
    assert!(!disappeared.exists() && !remaining.exists());
    assert_eq!(fs::read(foreign).unwrap(), b"unrelated bytes");
    assert_eq!(fs::read(public).unwrap(), before);
    prefix(&root.0).await;
    assert!(
        result.is_ok(),
        "already-absent unindexed cleanup must be idempotent: {:#}",
        result.unwrap_err()
    );
}
#[tokio::test]
async fn private_cleanup_does_not_hide_a_missing_indexed_segment() {
    let root = Directory::new();
    let mut writer = committed(&root.0).await;
    let name = sqlx::query_scalar::<_, String>("SELECT name FROM segments")
        .fetch_one(&mut writer.db)
        .await
        .unwrap();
    let path = root.0.join(name);
    let bytes = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    writer.abort().await.unwrap();
    let mut reader = Reader::open(&root.0).await.unwrap();
    let error = reader.batch(20, 0, 1 << 20).await.unwrap_err();
    assert!(error.is::<std::io::Error>(), "{error:#}");
    reader.close().await.unwrap();
    fs::write(path, bytes).unwrap();
    prefix(&root.0).await;
}
#[tokio::test]
async fn private_cleanup_does_not_hide_a_missing_archive_directory() {
    let root = Directory::new();
    let mut writer = committed(&root.0).await;
    let saved = root.0.with_extension("saved");
    fs::rename(&root.0, &saved).unwrap();
    let result = writer.abort().await;
    fs::rename(saved, &root.0).unwrap();
    assert!(
        result.is_err(),
        "a missing archive directory must not become a successful cleanup"
    );
    prefix(&root.0).await;
}
