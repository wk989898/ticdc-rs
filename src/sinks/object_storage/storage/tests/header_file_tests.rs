//! Original Go codec bytes through the real native file publication backend.
//! Schema versions are preloaded; SQL registration and KV mounting are outside this test.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use std::path::{Path as FsPath, PathBuf};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("ticdc-header-{}", uuid::Uuid::new_v4())))
    }
    fn path(&self) -> &FsPath {
        &self.0
    }
    fn remove(&self) {
        std::fs::remove_dir_all(&self.0).unwrap();
        assert!(!self.0.exists());
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn batch_cases() -> Vec<Value> {
    let observations: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/original-csv-header-go.json"
    ))
    .unwrap();
    let cases = observations
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "batch")
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(cases.len(), 3);
    cases
}

async fn native_file_sink(row: &Value, uri: &str) -> (Storage, Table) {
    let cfg = &row["config"];
    let request = json!({"sink_uri":uri,"replica_config":{"sink":{
        "protocol":"csv","terminator":cfg["terminator"],"date_separator":"none",
        "csv":{"delimiter":cfg["delimiter"],"quote":cfg["quote"],
            "include_commit_ts":cfg["include_commit_ts"],"output_old_value":cfg["output_old_value"],
            "output_field_header":cfg["output_field_header"]},
        "cloud_storage_config":{"file_size":1024}}}});
    let bound = crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
    let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
        .await
        .unwrap();
    crate::native_create::runtime_guard(&prepared.replica, uri)
        .await
        .unwrap();
    let mut sink = memory();
    sink.spec = Spec::native(uri, &prepared.replica).unwrap();
    sink.store = Backend::File(file::Store::open(&sink.spec.uri).await.unwrap());
    let table = Table::from_value(
        &row["table_info"],
        row["source_schema"].as_str().unwrap(),
        row["source_table"].as_str().unwrap(),
    )
    .unwrap();
    // Go's converter omits UpdateTS. Use its separately observed getter only
    // for the registry cache; leave every original table metadata byte intact.
    sink.session.lock().await.versions.insert(
        schema_identity(&table).unwrap(),
        row["table_update_ts"].as_u64().unwrap(),
    );
    (sink, table)
}

fn files(root: &FsPath, suffix: &str) -> Vec<(String, Vec<u8>)> {
    let mut pending = vec![PathBuf::from(root)];
    let mut out = Vec::new();
    let mut visited = 0;
    while let Some(directory) = pending.pop() {
        for item in std::fs::read_dir(directory).unwrap() {
            let item = item.unwrap();
            visited += 1;
            assert!(visited < 256, "owned fixture tree must remain bounded");
            let kind = item.file_type().unwrap();
            if kind.is_dir() {
                pending.push(item.path());
                continue;
            }
            assert!(kind.is_file(), "fixture must not contain symlinks");
            let path = item.path();
            let name = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .to_owned();
            assert!(!name.ends_with(".pending"));
            if name.ends_with(suffix) {
                assert!(item.metadata().unwrap().len() < 64 << 10);
                out.push((name, std::fs::read(path).unwrap()));
            }
        }
    }
    out.sort();
    out
}

async fn reopened_files(uri: &str, root: &FsPath) -> Vec<(String, Vec<u8>)> {
    let reopened = file::Store::open(uri).await.unwrap();
    let actual = files(root, ".csv");
    for (path, bytes) in &actual {
        assert_eq!(
            reopened.get(path, 64 << 10).await.unwrap().unwrap().0,
            *bytes
        );
    }
    actual
}

#[tokio::test]
async fn original_batch_header_bytes_match_go_after_native_file_reopen() {
    for row in batch_cases() {
        let directory = Directory::new();
        let uri = reqwest::Url::from_directory_path(directory.path())
            .unwrap()
            .to_string();
        let (sink, table) = native_file_sink(&row, &uri).await;
        let ts = row["commit_ts"].as_u64().unwrap();
        let mut encoded = Vec::new();
        if !row["row_types_empty"].as_bool().unwrap() {
            for values in row["input_rows"].as_array().unwrap() {
                encoded.push((
                    ts,
                    None,
                    sink.encode(&table, ts, Some(values.as_array().unwrap()), None)
                        .unwrap(),
                ));
            }
        }
        let rows_count = encoded.len();
        sink.messages(&table, encoded).await.unwrap();
        sink.resolved(ts).await.unwrap();
        let metadata = sink.get("metadata", 4096).await.unwrap().unwrap().0;
        assert_eq!(
            serde_json::from_slice::<Value>(&metadata).unwrap()["checkpoint-ts"],
            ts
        );
        drop(sink);
        let actual = reopened_files(&uri, directory.path()).await;
        let messages = row["messages"].as_array().unwrap();
        assert_eq!(actual.len(), messages.len());
        for ((_, bytes), message) in actual.iter().zip(messages) {
            let mut expected = if message["header"].is_null() {
                Vec::new()
            } else {
                STANDARD
                    .decode(message["header"].as_str().unwrap())
                    .unwrap()
            };
            expected.extend(STANDARD.decode(message["value"].as_str().unwrap()).unwrap());
            assert_eq!(*bytes, expected);
            assert_eq!(rows_count as u64, message["row_count"].as_u64().unwrap());
        }
        assert_eq!(files(directory.path(), ".index").len(), actual.len());
        directory.remove();
        println!(
            "CSV_HEADER_NATIVE_FILE {}",
            json!({"case":row["case"],
            "rows":rows_count,"reopened":true,"checkpoint":ts,"directory_removed":true,
            "files":actual.iter().map(|(path,bytes)| json!({"path":path,"bytes":STANDARD.encode(bytes)})).collect::<Vec<_>>()})
        );
    }
}

#[tokio::test]
async fn rolled_native_files_retain_exactly_one_header_and_a_persisted_final_index() {
    let row = batch_cases().remove(0);
    let directory = Directory::new();
    let uri = reqwest::Url::from_directory_path(directory.path())
        .unwrap()
        .to_string();
    let (sink, table) = native_file_sink(&row, &uri).await;
    let ts = row["commit_ts"].as_u64().unwrap();
    let rows = (1..=80)
        .map(|value| {
            (
                ts,
                None,
                sink.encode(&table, ts, Some(&[json!(value)]), None)
                    .unwrap(),
            )
        })
        .collect();
    sink.messages(&table, rows).await.unwrap();
    sink.resolved(ts).await.unwrap();
    drop(sink);
    let actual = reopened_files(&uri, directory.path()).await;
    assert!(actual.len() > 1);
    let header = STANDARD
        .decode(row["messages"][0]["header"].as_str().unwrap())
        .unwrap();
    let mut body = Vec::new();
    for (_, bytes) in &actual {
        assert!(bytes.starts_with(&header));
        assert_eq!(
            bytes
                .windows(header.len())
                .filter(|part| *part == header)
                .count(),
            1
        );
        body.extend_from_slice(&bytes[header.len()..]);
    }
    let expected = (1..=80)
        .map(|value| format!("\"I\",\"table1\",\"test\",{ts},{value}\n"))
        .collect::<String>();
    assert_eq!(body, expected.as_bytes());
    let index = files(directory.path(), ".index");
    assert_eq!(index.len(), 1);
    let last = FsPath::new(&actual.last().unwrap().0)
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    assert_eq!(index[0].1, format!("{last}\n").as_bytes());
    directory.remove();
    println!(
        "CSV_HEADER_NATIVE_ROLLOVER {}",
        json!({"rows":80,"reopened":true,"commit_ts":ts,
        "directory_removed":true,
        "files":actual.iter().map(|(path,bytes)| json!({"path":path,"bytes":STANDARD.encode(bytes)})).collect::<Vec<_>>(),
        "index":String::from_utf8(index[0].1.clone()).unwrap()})
    );
}
