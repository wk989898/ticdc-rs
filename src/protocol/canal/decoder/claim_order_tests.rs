use super::*;
use crate::claim_check::{Reader, Spec};
use serde_json::json;
use std::collections::BTreeMap;

#[tokio::test]
async fn native_inner_failures_preserve_allocator_cache_and_snapshot_io_order() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/canal-claim-order-native.json"
    ))
    .unwrap();
    let (mut stages, mut rejected, mut events, mut fields, mut queries) = (0, 0, 0, 0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        let input = &case["input"];
        let label = input["label"].as_str().unwrap();
        let root = std::env::temp_dir().join(format!("canal-claim-order-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir(&root).await.unwrap();
        for file in input["claim_files"].as_array().unwrap() {
            tokio::fs::write(
                root.join(file["name"].as_str().unwrap()),
                wire::tests::bytes(file["hex"].as_str().unwrap()),
            )
            .await
            .unwrap();
        }
        let reader = Arc::new(
            Reader::open(
                Spec {
                    storage_uri: format!("file://{}", root.display()),
                    raw_value: input["raw_value"].as_bool().unwrap(),
                },
                1 << 20,
            )
            .await
            .unwrap(),
        );
        let (mut pool, mut task, mut commands) = (None, None, None);
        let upstream = if input["upstream"] == true {
            let snapshot = json!({"columns":[{"name":"id","type":3,"flags":0,"charset":63,"length":11},{"name":"v","type":15,"flags":0,"charset":45,"length":20}],"rows":[["31","7265736f6c766564"]]});
            let (p, t, c) = snapshot::tests::setup(&json!({"snapshots":vec![snapshot;32]})).await;
            let source = Arc::new(SnapshotSource::new(p.clone(), 1 << 20).unwrap());
            pool = Some(p);
            task = Some(t);
            commands = Some(c);
            Some(source)
        } else {
            None
        };
        let mut decoder = Decoder::with_sources(
            input["extension"].as_bool().unwrap(),
            Compression::None,
            1 << 20,
            SharedTables::default(),
            Some(reader),
            upstream,
        )
        .unwrap();
        let mut captures = BTreeMap::new();
        for (action, expected) in input["actions"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["native"]["trace"].as_array().unwrap())
        {
            let op = action["op"].as_str().unwrap();
            let handle = action["handle"].as_str().unwrap_or("");
            assert_eq!(op, expected["op"].as_str().unwrap());
            let result: Result<Value> = match op {
                "add" => {let data=wire::tests::bytes(action["hex"].as_str().unwrap());decoder.add_key_value(&[],&data).map(|_|json!({"bytes":data.len()}))},
                "has" => decoder.has_next().map(|kind|json!({"type":match kind {None=>0,Some(MessageType::Row)=>1,Some(MessageType::Ddl)=>2,Some(MessageType::Resolved)=>3},"exists":kind.is_some()})),
                "dml" => decoder.next_dml_message().map(|message|{let result=json!({"table_id":message.table_id,"schema":message.schema,"table":message.table,"commit_ts":message.commit_ts,"row_type":wire::tests::row_type(message.kind)});captures.insert(handle.to_owned(),message);result}),
                "materialize" => captures.get(handle).unwrap().materialize_async().await.map(|event|json_tests::event(&event)),
                other=>panic!("unknown reference operation {other}"),
            };
            assert_eq!(
                result.is_ok(),
                expected["ok"].as_bool().unwrap(),
                "{label} {op} {handle}: {:?}",
                result.as_ref().err()
            );
            match result {
                Ok(value) => {
                    assert_eq!(value, expected["data"], "{label} {op} {handle}");
                    if op == "materialize" {
                        events += 1;
                        for side in ["after", "before"] {
                            fields += value["rows"][0][side].as_array().map_or(0, Vec::len);
                        }
                    }
                }
                Err(_) => rejected += 1,
            }
            stages += 1;
        }
        if let Some(pool) = pool {
            let observed = commands.unwrap();
            assert_eq!(
                json!(*observed.lock().unwrap()),
                case["native"]["commands"],
                "{label}"
            );
            queries += observed.lock().unwrap().len();
            snapshot::tests::finish(
                pool,
                task.unwrap(),
                !case["native"]["commands"].as_array().unwrap().is_empty(),
            )
            .await;
        }
        for file in input["claim_files"].as_array().unwrap() {
            assert_eq!(
                tokio::fs::read(root.join(file["name"].as_str().unwrap()))
                    .await
                    .unwrap(),
                wire::tests::bytes(file["hex"].as_str().unwrap())
            );
        }
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
    assert_eq!(
        (stages, rejected, events, fields, queries),
        (1236, 72, 237, 261, 32)
    );
    println!("CANAL_NATIVE_CLAIM_ORDER 103 cases;1236 stages;72 rejections;237 events;261 fields;32 queries;allocator and cache effects preserved");
}
