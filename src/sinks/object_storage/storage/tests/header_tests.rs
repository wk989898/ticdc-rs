use super::*;

fn csv_memory() -> (Storage, Table) {
    let mut sink = memory();
    sink.spec.protocol = Protocol::Csv;
    sink.spec.csv.output_field_header = true;
    sink.spec.csv.include_commit_ts = true;
    sink.spec.date_separator = "none".into();
    sink.spec.terminator = "\n".into();
    let table = buffered_table(&sink);
    (sink, table)
}

fn values(table: &Table) -> Vec<Value> {
    table
        .columns
        .iter()
        .map(|column| if column.tp == 8 { json!(1) } else { json!("1") })
        .collect()
}

#[tokio::test]
async fn native_header_config_and_default_storage_identity_are_preserved() {
    let uri = "file:///tmp/csv-header?protocol=csv";
    let request = json!({"sink_uri":uri,"replica_config":{"sink":{
        "protocol":"csv","csv":{"output_field_header":true}}}});
    let bound = crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
    let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
        .await
        .unwrap();
    crate::native_create::runtime_guard(&prepared.replica, uri)
        .await
        .unwrap();
    assert!(
        Spec::native(uri, &prepared.replica)
            .unwrap()
            .csv
            .output_field_header
    );
    let disabled = Spec::native(
        &format!("{uri}&output-field-header=false"),
        &prepared.replica,
    )
    .unwrap();
    assert!(disabled.csv.output_field_header);
    let mut unconfigured = prepared.replica.clone();
    unconfigured["sink"]["csv"]["output_field_header"] = json!(false);
    assert!(
        !Spec::native(&format!("{uri}&output-field-header=true"), &unconfigured)
            .unwrap()
            .csv
            .output_field_header
    );
    assert!(
        Spec::native(
            &format!("{uri}&output-field-header=invalid"),
            &prepared.replica
        )
        .unwrap()
        .csv
        .output_field_header
    );
    let original = Spec::parse(uri).unwrap();
    let encoded = serde_json::to_value(&original).unwrap();
    assert!(encoded["csv"].get("output_field_header").is_none());
    assert_eq!(serde_json::from_value::<Spec>(encoded).unwrap(), original);
    let enabled = Spec::native(uri, &prepared.replica).unwrap();
    assert!(enabled.csv.output_field_header && !enabled.uri.contains("output-field-header"));
    assert_ne!(
        Storage::file_format(&original).unwrap(),
        Storage::file_format(&enabled).unwrap()
    );
    assert_eq!(
        serde_json::from_str::<Spec>(&serde_json::to_string(&enabled).unwrap()).unwrap(),
        enabled
    );
    assert!(Spec::parse("file:///tmp/csv-header?protocol=csv&output-field-header=true").is_err());
}

#[tokio::test]
async fn headers_are_once_per_rolled_partition_file_and_empty_batches_emit_nothing() {
    let (mut sink, table) = csv_memory();
    sink.spec.file_size = 1024;
    sink.messages(&table, Vec::new()).await.unwrap();
    assert!(objects(&sink, ".csv").await.is_empty());
    assert!(objects(&sink, ".index").await.is_empty());
    let mut expected = BTreeMap::<i64, Vec<u8>>::new();
    for part in [1, 2] {
        let rows = (20..60)
            .map(|ts| {
                let bytes = sink
                    .encode(&table, ts, Some(&values(&table)), None)
                    .unwrap();
                expected.entry(part).or_default().extend_from_slice(&bytes);
                (ts, Some(part), bytes)
            })
            .collect();
        sink.messages(&table, rows).await.unwrap();
    }
    {
        let session = sink.session.lock().await;
        assert_eq!(
            session.pending_bytes,
            session.pending.values().map(Vec::len).sum::<usize>()
        );
    }
    sink.resolved(60).await.unwrap();
    let header = sink.spec.csv.header(&table, "\n").unwrap();
    let files = objects(&sink, ".csv").await;
    for part in [1, 2] {
        let selected = files
            .iter()
            .filter(|(path, _)| path.contains(&format!("/123/{part}/")))
            .collect::<Vec<_>>();
        assert!(
            selected.len() >= 2,
            "the size threshold must roll each partition's files"
        );
        let mut actual = Vec::new();
        for (_, bytes) in selected {
            assert!(bytes.starts_with(&header));
            assert_eq!(
                bytes
                    .windows(header.len())
                    .filter(|chunk| *chunk == header)
                    .count(),
                1
            );
            actual.extend_from_slice(&bytes[header.len()..]);
        }
        assert_eq!(actual, expected[&part]);
    }
    let session = sink.session.lock().await;
    assert_eq!(session.pending_bytes, 0);
    assert!(session.pending.is_empty());
}

#[tokio::test]
async fn flush_and_schema_boundaries_publish_their_own_header() {
    let (sink, table) = csv_memory();
    let row = sink
        .encode(&table, 20, Some(&values(&table)), None)
        .unwrap();
    for ts in [20, 21] {
        sink.messages(&table, vec![(ts, None, row.clone())])
            .await
            .unwrap();
        sink.resolved(ts).await.unwrap();
    }
    let mut info: Value = serde_json::from_str(&table.fingerprint).unwrap();
    info["update_timestamp"] = json!(124);
    info["cols"].as_array_mut().unwrap().last_mut().unwrap()["name"] =
        json!({"O":"next","L":"next"});
    let changed = Table::from_value(&info, "db", "table").unwrap();
    sink.session
        .lock()
        .await
        .versions
        .insert(hash(changed.fingerprint.as_bytes()), 124);
    let next = sink
        .encode(&changed, 22, Some(&values(&changed)), None)
        .unwrap();
    sink.messages(&changed, vec![(22, None, next.clone())])
        .await
        .unwrap();
    sink.resolved(22).await.unwrap();
    let old_header = sink.spec.csv.header(&table, "\n").unwrap();
    let new_header = sink.spec.csv.header(&changed, "\n").unwrap();
    assert_ne!(old_header, new_header);
    let files = objects(&sink, ".csv").await;
    assert_eq!(files.len(), 3);
    for (path, bytes) in files {
        let (header, body) = if path.contains("/124/") {
            (&new_header, &next)
        } else {
            (&old_header, &row)
        };
        assert_eq!(bytes, [header.as_slice(), body.as_slice()].concat());
    }
}
