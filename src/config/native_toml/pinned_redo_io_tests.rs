use super::*;

struct TemporaryConfig(std::path::PathBuf);
impl Drop for TemporaryConfig {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn reference(name: &str) -> Value {
    let rows: Vec<Value> = serde_json::from_str(include_str!(
        "../../../tests/fixtures/redo-io-options-native.json"
    ))
    .unwrap();
    rows.into_iter().find(|row| row["name"] == name).unwrap()
}

#[tokio::test]
async fn original_cli_config_skips_consistent_storage_io_check() {
    let temporary = TemporaryConfig(
        std::env::temp_dir().join(format!("redo-cli-{}.toml", uuid::Uuid::new_v4())),
    );
    let path = &temporary.0;
    let content = "[consistent]\nlevel = \"eventual\"\nstorage = \"s3:///test/prefix\"\n";
    let written = std::fs::write(&path, content);
    assert!(written.is_ok());
    let result = complete_create(
        replica(&std::fs::read_to_string(path).unwrap()).unwrap(),
        "blackhole://",
        "",
    )
    .await;
    assert!(result.is_ok());
    let adjusted = result.unwrap();
    assert_eq!(adjusted["consistent"]["level"], "eventual");
    assert_eq!(adjusted["consistent"]["storage"], "s3:///test/prefix");
    let row = json!({"name":"cli-skip","success":true,"code":null,"enabled":false,
                     "level":adjusted["consistent"]["level"],
                     "storage":adjusted["consistent"]["storage"]});
    let expected = reference("cli-skip");
    for (key, value) in row.as_object().unwrap() {
        assert_eq!(expected[key], *value, "{key}");
    }
    let serialized = adjusted.to_string();
    assert!(!serialized.contains("EnableRedoIOCheck"));
    assert!(!serialized.contains("enable_redo_io_check"));
    assert!(!serialized.contains("enable-redo-io-check"));
    println!("REDO_IO_WITNESS {}", row);
}

#[tokio::test]
async fn original_cli_config_still_validates_consistent_compression() {
    let temporary = TemporaryConfig(
        std::env::temp_dir().join(format!("redo-cli-{}.toml", uuid::Uuid::new_v4())),
    );
    let path = &temporary.0;
    let content = "[consistent]\nlevel = \"eventual\"\nstorage = \"nfs:///ticdc-cli-should-not-io-check\"\ncompression = \"snappy\"\n";
    let written = std::fs::write(&path, content);
    assert!(written.is_ok());
    let result = complete_create(
        replica(&std::fs::read_to_string(path).unwrap()).unwrap(),
        "blackhole://",
        "",
    )
    .await;
    assert!(result.is_err());
    let error = result.unwrap_err();
    assert!(error.to_string().contains("consistent.compression"));
    let row = json!({"name":"cli-invalid-compression","success":false,
                     "code":"CDC:ErrInvalidReplicaConfig"});
    let expected = reference("cli-invalid-compression");
    assert!(expected["error"]
        .as_str()
        .unwrap()
        .contains("consistent.compression"));
    for (key, value) in row.as_object().unwrap() {
        assert_eq!(expected[key], *value, "{key}");
    }
    println!("REDO_IO_WITNESS {}", row);
}
