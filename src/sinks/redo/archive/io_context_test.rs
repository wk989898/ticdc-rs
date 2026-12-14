use super::*;
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("redo-io-context-{}", unique_id().unwrap())))
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
#[test]
fn redo_io_context_private_creation_names_the_missing_parent() {
    let root = Directory::new();
    let path = root.0.join("segment.tmp");
    let error = secure_file(&path).unwrap_err();
    assert!(error.is::<std::io::Error>());
    let text = format!("{error:#}");
    assert!(
        text.contains("create private redo file") && text.contains(&path.display().to_string()),
        "{text}"
    );
}
#[test]
fn redo_io_context_directory_sync_names_the_missing_directory() {
    let root = Directory::new();
    let error = sync_dir(&root.0).unwrap_err();
    assert!(error.is::<std::io::Error>());
    let text = format!("{error:#}");
    assert!(
        text.contains("sync redo directory") && text.contains(&root.0.display().to_string()),
        "{text}"
    );
}
#[tokio::test]
async fn redo_io_context_staged_rename_names_the_unpublished_segment() {
    let root = Directory::new();
    let mut writer = Writer::open(
        &root.0,
        Some(Meta::new(10, serde_json::json!({})).unwrap()),
        1 << 20,
    )
    .await
    .unwrap();
    writer.begin().await.unwrap();
    writer
        .append(vec![codec::Record::ddl(
            "db",
            "t",
            1,
            20,
            18,
            "ALTER TABLE t COMMENT='context'",
            Default::default(),
        )
        .unwrap()])
        .await
        .unwrap();
    let name = writer.added[0].name.clone();
    fs::remove_file(root.0.join(&name)).unwrap();
    writer.staged.insert(name.clone());
    let error = writer
        .commit(serde_json::json!({}), 20, 10)
        .await
        .unwrap_err();
    assert!(error.is::<std::io::Error>());
    let text = format!("{error:#}");
    assert!(
        text.contains("publish staged redo segment") && text.contains(&format!("{name}.pending")),
        "{text}"
    );
    writer.abort().await.unwrap();
    assert_eq!(writer.meta.resolved, 10);
}
#[tokio::test]
async fn redo_io_context_abort_names_the_unremovable_private_entry() {
    let root = Directory::new();
    let mut writer = Writer::open(
        &root.0,
        Some(Meta::new(10, serde_json::json!({})).unwrap()),
        1 << 20,
    )
    .await
    .unwrap();
    let path = root.0.join("ticdc-rs_unindexed.log.pending");
    fs::create_dir(&path).unwrap();
    let error = writer.abort().await.unwrap_err();
    assert!(error.is::<std::io::Error>());
    let text = format!("{error:#}");
    assert!(
        text.contains("remove unindexed redo file") && text.contains(&path.display().to_string()),
        "{text}"
    );
    fs::remove_dir(path).unwrap();
    writer.abort().await.unwrap();
    assert_eq!(writer.meta.resolved, 10);
}
#[tokio::test]
async fn redo_io_context_metadata_failure_names_its_private_file() {
    let root = Directory::new();
    let writer = Writer::open(
        &root.0,
        Some(Meta::new(10, serde_json::json!({})).unwrap()),
        1 << 20,
    )
    .await
    .unwrap();
    let path = root.0.join(format!(
        "ticdc-rs_default_{}_meta_{}.meta.tmp",
        writer.meta.id, writer.meta.id
    ));
    fs::create_dir(&path).unwrap();
    let error = writer.publish_meta().await.unwrap_err();
    let text = format!("{error:#}");
    assert!(
        text.contains("create private redo file") && text.contains(&path.display().to_string()),
        "{text}"
    );
    assert_eq!(writer.meta.resolved, 10);
}
