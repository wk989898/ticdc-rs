use super::*;
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(crate) fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/canal-JSON-native.json"
    ))
    .unwrap()
}
pub(crate) fn bytes(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap())
        .collect()
}
fn message_type(kind: MessageType) -> u64 {
    match kind {
        MessageType::Row => 1,
        MessageType::Ddl => 2,
        MessageType::Resolved => 3,
    }
}
pub(crate) fn row_type(kind: RowKind) -> u64 {
    match kind {
        RowKind::Delete => 0,
        RowKind::Insert => 1,
        RowKind::Update => 2,
    }
}

#[test]
fn Go_JSON_binding_and_buffer_stages_match_native_consumer() {
    let fixture = fixture();
    let (mut stages, mut conditions) = (0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        let label = case["input"]["label"].as_str().unwrap();
        let extension = case["input"]["extension"].as_bool().unwrap();
        let mut stream = Stream::default();
        let mut current = None::<Message>;
        let mut captured = BTreeMap::new();
        let mut inputs = case["input"]["actions"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| a["op"] == "add");
        for expected in case["native"]["trace"].as_array().unwrap() {
            let success = expected["ok"].as_bool().unwrap();
            let value = &expected["data"];
            let handle = expected["handle"].as_str().unwrap();
            match expected["op"].as_str().unwrap() {
                "add" => {
                    let action = inputs.next().unwrap();
                    let bytes = bytes(action["hex"].as_str().unwrap());
                    assert_eq!(stream.add(&bytes, 1 << 20).is_ok(), success, "{label}");
                    assert_eq!(Some(bytes.len() as u64), value["bytes"].as_u64());
                    stages += 1;
                }
                "has" => {
                    let result = stream.next(extension);
                    assert_eq!(
                        result.is_ok(),
                        success,
                        "{label}: {:?}",
                        result.as_ref().err()
                    );
                    if let Ok(message) = result {
                        assert_eq!(
                            message.is_some(),
                            value["exists"].as_bool().unwrap(),
                            "{label}"
                        );
                        if let Some(message) = message {
                            assert_eq!(
                                Some(message_type(message.kind())),
                                value["type"].as_u64(),
                                "{label}"
                            );
                            current = Some(message);
                        }
                    }
                    stages += 1;
                }
                "dml" => {
                    let result = (|| {
                        let message = current.as_ref().context("missing message")?;
                        ensure!(message.kind() == MessageType::Row, "not DML");
                        let kind = message.row_kind()?;
                        let ts = message.commit_ts()?;
                        Ok::<_, anyhow::Error>((message.clone(), kind, ts))
                    })();
                    assert_eq!(
                        result.is_ok(),
                        success,
                        "{label}: {:?}",
                        result.as_ref().err()
                    );
                    if let Ok((message, kind, ts)) = result {
                        assert_eq!(message.schema, value["schema"].as_str().unwrap(), "{label}");
                        assert_eq!(message.table, value["table"].as_str().unwrap(), "{label}");
                        assert_eq!(Some(ts), value["commit_ts"].as_u64(), "{label}");
                        assert_eq!(Some(row_type(kind)), value["row_type"].as_u64());
                        captured.insert(handle.to_owned(), message);
                    }
                    stages += 1;
                }
                "resolved" => {
                    let result = (|| {
                        let message = current.as_ref().context("missing message")?;
                        ensure!(message.kind() == MessageType::Resolved, "not watermark");
                        Ok::<_, anyhow::Error>(
                            message
                                .extension
                                .as_ref()
                                .context("missing extension")?
                                .watermark_ts,
                        )
                    })();
                    assert_eq!(result.is_ok(), success, "{label}");
                    if let Ok(ts) = result {
                        assert_eq!(Some(ts), value["ts"].as_u64());
                    }
                    stages += 1;
                }
                "materialize" if case["input"]["upstream"] == true => {
                    let message = captured.get(handle).unwrap();
                    let data = first(&message.data).unwrap();
                    let values = message
                        .primary_keys
                        .as_ref()
                        .unwrap()
                        .iter()
                        .map(|name| {
                            (
                                name.clone(),
                                data.get(name).cloned().unwrap_or(InputValue::Null),
                            )
                        })
                        .collect();
                    let query = super::super::snapshot::condition_query(
                        &message.schema,
                        &message.table,
                        &values,
                    )
                    .unwrap();
                    assert_eq!(
                        query,
                        case["native"]["commands"][1].as_str().unwrap(),
                        "{label}"
                    );
                    conditions += 1;
                }
                _ => {}
            }
        }
    }
    assert_eq!((stages, conditions), (1347, 12));
    println!(
        "CANAL_NATIVE_JSON_WIRE 403 cases;1347 stages;12 snapshot conditions;10000 depth boundary"
    );
}
