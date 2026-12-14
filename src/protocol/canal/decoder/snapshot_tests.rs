use super::*;
use serde_json::json;

fn compare(event: &DmlEvent, expected: &Value) -> usize {
    assert_eq!(event.table_id, expected["table_id"].as_i64().unwrap());
    assert_eq!(event.commit_ts, expected["commit_ts"].as_u64().unwrap());
    assert_eq!(event.schema, expected["schema"].as_str().unwrap());
    assert_eq!(event.table, expected["table"].as_str().unwrap());
    assert_eq!(event.table_info(), &expected["table_info"]);
    assert!(!event.partial);
    let kind = match event.kind {
        RowKind::Insert => 1,
        RowKind::Delete => 0,
        RowKind::Update => 2,
    };
    assert_eq!(Some(kind), expected["rows"][0]["row_type"].as_u64());
    let mut count = 0;
    for (side, columns) in [("after", &event.columns), ("before", &event.before)] {
        let expected = &expected["rows"][0][side];
        if expected.is_null() {
            assert!(columns.is_none());
            continue;
        }
        let expected = expected.as_array().unwrap();
        let columns = columns.as_ref().unwrap();
        assert_eq!(columns.len(), expected.len());
        for ((actual, expected), field) in columns.iter().zip(expected).zip(&event.metadata.fields)
        {
            assert_eq!(actual.name, expected["name"].as_str().unwrap());
            assert_eq!(Some(actual.mysql_type), expected["tp"].as_u64());
            assert_eq!(Some(actual.flags), expected["flags"].as_u64());
            assert_eq!(actual.handle_key, actual.flags & 2 != 0);
            assert_eq!(
                super::stream_tests::scalar(&actual.value, field.length),
                expected["value"],
                "{}",
                actual.name
            );
            count += 1;
        }
    }
    count
}

#[tokio::test]
async fn complete_snapshot_consumer_replays_native_driver_timelines_and_typed_events() {
    let fixture = snapshot::tests::fixture();
    let (mut accepted, mut rejected, mut fields) = (0, 0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        let (pool, task, trace) = snapshot::tests::setup(&case["input"]).await;
        let upstream = Arc::new(SnapshotSource::new(pool.clone(), 1 << 20).unwrap());
        let mut decoder = Decoder::with_sources(
            true,
            Compression::None,
            1 << 20,
            SharedTables::default(),
            None,
            Some(upstream),
        )
        .unwrap();
        decoder
            .add_key_value(&[], &snapshot::tests::packet(case))
            .unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(MessageType::Row));
        let message = decoder.next_dml_message().unwrap();
        assert_eq!(
            message.commit_ts,
            case["input"]["commit_ts"].as_u64().unwrap()
        );
        assert_eq!(decoder.has_next().unwrap(), None);
        assert!(trace.lock().unwrap().is_empty());
        if case["input"]["only_handle_key"] == true {
            assert!(message.materialize().is_err());
        }
        let result = message.materialize_async().await;
        assert_eq!(
            result.is_ok(),
            case["native"]["accepted"].as_bool().unwrap(),
            "{}: {:?}",
            case["input"]["label"],
            result.as_ref().err()
        );
        if let Ok(event) = result {
            fields += compare(&event, &case["native"]["event"]);
            accepted += 1
        } else {
            rejected += 1
        }
        assert_eq!(json!(*trace.lock().unwrap()), case["native"]["commands"]);
        snapshot::tests::finish(pool, task, case["input"]["only_handle_key"] == true).await;
    }
    assert_eq!((accepted, rejected, fields), (208, 30, 2044));
    println!("CANAL_NATIVE_SNAPSHOT_CONSUMER 238 cases;208 events;30 rejections;2044 fields;lazy cursor and uint64 timestamps preserved");
}

#[tokio::test]
async fn raw_and_wrapped_claims_reconstruct_inner_handle_keys_before_following_inner_claim() {
    use base64::{engine::general_purpose::STANDARD, Engine};
    let fixture = snapshot::tests::fixture();
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["input"]["label"] == "snapshot-before-claim-mysql-vector")
        .unwrap();
    let root = std::env::var_os("TMPDIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("snapshot-claim-{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir(&root).await.unwrap();
    for raw_value in [false, true] {
        let inner = snapshot::tests::packet(case);
        let bytes = if raw_value {
            inner.clone()
        } else {
            serde_json::to_vec(&json!({"key":null,"value":STANDARD.encode(&inner)})).unwrap()
        };
        tokio::fs::write(root.join("payload.bin"), bytes)
            .await
            .unwrap();
        let reader = Arc::new(
            crate::claim_check::Reader::open(
                crate::claim_check::Spec {
                    storage_uri: format!("file://{}", root.display()),
                    raw_value,
                },
                1 << 20,
            )
            .await
            .unwrap(),
        );
        let (pool, task, trace) = snapshot::tests::setup(&case["input"]).await;
        let upstream = Arc::new(SnapshotSource::new(pool.clone(), 1 << 20).unwrap());
        let mut decoder = Decoder::with_sources(
            true,
            Compression::None,
            1 << 20,
            SharedTables::default(),
            Some(reader),
            Some(upstream),
        )
        .unwrap();
        let mut outer: Value = serde_json::from_slice(&inner).unwrap();
        outer["_tidb"]["onlyHandleKey"] = json!(false);
        outer["_tidb"]["claimCheckLocation"] = json!("s3://ignored/payload.bin");
        outer["_tidb"]["commitTs"] = json!(100);
        decoder
            .add_key_value(&[], &serde_json::to_vec(&outer).unwrap())
            .unwrap();
        decoder.has_next().unwrap();
        let message = decoder.next_dml_message().unwrap();
        decoder.has_next().unwrap();
        assert_eq!(message.commit_ts, 100);
        let event = message.materialize_async().await.unwrap();
        assert_eq!(compare(&event, &case["native"]["event"]), 37);
        assert_eq!(json!(*trace.lock().unwrap()), case["native"]["commands"]);
        snapshot::tests::finish(pool, task, true).await;
    }
    tokio::fs::remove_dir_all(root).await.unwrap();
}
