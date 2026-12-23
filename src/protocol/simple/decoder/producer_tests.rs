//! Re-encode the original producer inputs, using the original Go parser's packets.
use super::*;
use crate::{
    codec::Table,
    large_message::{Compression, Spec},
    simple,
};
use base64::{engine::general_purpose::STANDARD, Engine};

fn config(raw: &Value) -> Config {
    let large = &raw["LargeMessageHandle"];
    Config {
        encoding_format: raw["EncodingFormat"].as_str().unwrap().into(),
        checksum: raw["EnableRowChecksum"] == true,
        large_message: Some(Spec {
            compression: match large["large-message-handle-compression"].as_str().unwrap() {
                "none" => Compression::None,
                "snappy" => Compression::Snappy,
                "lz4" => Compression::Lz4,
                _ => unreachable!(),
            },
            handle_key_only: large["large-message-handle-option"] == "handle-key-only",
            claim_check: (large["large-message-handle-option"] == "claim-check").then(|| {
                crate::claim_check::Spec {
                    storage_uri: large["claim-check-storage-uri"].as_str().unwrap().into(),
                    raw_value: large["claim-check-raw-value"] == true,
                }
            }),
        }),
        ..Default::default()
    }
}
fn table(raw: &Value, version: &Value, routed: bool) -> Option<Table> {
    if raw.is_null() {
        return None;
    }
    let mut native = raw["table_info"].clone();
    for name in ["cols", "index_info"] {
        if native[name].is_null() {
            native[name] = json!([]);
        }
    }
    native["update_timestamp"] = version.as_u64().map_or(json!(0), |v| json!(v));
    let mut table = Table::from_value_mode(
        &native,
        raw["schema"].as_str().unwrap(),
        raw["table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    if routed {
        // These are the explicit CloneWithRouting arguments in the pinned
        // common.NewRoutedTableInfo4Test helper, independently of its output.
        table
            .set_target(crate::table_route::Name::new("target_db", "target_table"))
            .unwrap();
    }
    Some(table)
}
fn image(table: &Table, row: &Value) -> Option<Vec<Value>> {
    if row.is_null() {
        return None;
    }
    let mut key = table.prefix.clone();
    let handle = row["handle"].as_i64().unwrap();
    key.extend_from_slice(&((handle as u64) ^ (1u64 << 63)).to_be_bytes());
    Some(
        table
            .wire_values(
                &key,
                &STANDARD.decode(row["row_v2"].as_str().unwrap()).unwrap(),
            )
            .unwrap(),
    )
}
fn normalize(value: &mut Value) {
    match value {
        Value::Object(map) => {
            // The original tests compare the decoded timestamp, whose native
            // Simple consumer ignores the location label. The Go default is
            // Local; the Rust producer carries the explicit server zone name.
            if map.contains_key("location") && map.contains_key("value") {
                map.remove("location");
            }
            if let Some(Value::String(location)) = map.get_mut("claimCheckLocation") {
                if !location.is_empty() {
                    let name = location.rsplit('/').next().unwrap();
                    assert!(uuid::Uuid::parse_str(name.strip_suffix(".json").unwrap()).is_ok());
                    *location = "<generated-claim-location>".into();
                }
            }
            for value in map.values_mut() {
                normalize(value);
            }
        }
        Value::Array(values) => {
            for value in values {
                normalize(value);
            }
        }
        _ => {}
    }
}
fn difference(actual: &Value, expected: &Value, path: String) -> Option<String> {
    if actual == expected {
        return None;
    }
    match (actual, expected) {
        (Value::Object(a), Value::Object(b)) => {
            for (key, value) in a {
                if let Some(other) = b.get(key) {
                    if let Some(diff) = difference(value, other, format!("{path}.{key}")) {
                        return Some(diff);
                    }
                } else {
                    return Some(format!("{path}.{key}: extra encoded field"));
                }
            }
            for key in b.keys() {
                if !a.contains_key(key) {
                    return Some(format!("{path}.{key}: missing encoded field"));
                }
            }
        }
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                return Some(format!(
                    "{path}: {} encoded versus {} original elements",
                    a.len(),
                    b.len()
                ));
            }
            for (index, (a, b)) in a.iter().zip(b).enumerate() {
                if let Some(diff) = difference(a, b, format!("{path}[{index}]")) {
                    return Some(diff);
                }
            }
        }
        _ => {
            return Some(format!(
                "{path}: encoded {} original {}",
                actual.to_string().chars().take(120).collect::<String>(),
                expected.to_string().chars().take(120).collect::<String>()
            ))
        }
    }
    unreachable!()
}
fn check_case(case: &Value) {
    let root = case["root"].as_str().unwrap();
    let cfg = config(&case["config"]);
    let native = &case["native_decoded_message"];
    let build = native["buildTs"].as_i64().unwrap_or(0);
    let max = case["config"]["MaxMessageBytes"].as_u64().unwrap() as usize;
    let routed = root == "TestEncodeRoutedEventsUsesTargetNames";
    let result = match case["kind"].as_str().unwrap() {
        "encode_checkpoint" => simple::watermark(case["checkpoint"].as_u64().unwrap(), &cfg, build),
        "encode_ddl" => {
            let input = &case["input"];
            let current = table(
                &input["table_info"],
                &native["tableSchema"]["version"],
                routed,
            );
            let previous = table(
                &input["multiple_table_infos"][1],
                &native["preTableSchema"]["version"],
                routed,
            );
            if native["type"] == "BOOTSTRAP" {
                simple::bootstrap(current.as_ref().unwrap(), &cfg, max, build)
            } else {
                simple::ddl(
                    input["action"].as_u64().unwrap(),
                    input["query"].as_str().unwrap(),
                    input["commit_ts"].as_u64().unwrap(),
                    current.as_ref(),
                    previous.as_ref(),
                    &cfg,
                    max,
                    build,
                )
            }
        }
        "append_row" => {
            let input = &case["input"];
            let table = table(&input["table_info"], &native["schemaVersion"], routed).unwrap();
            let after = image(&table, &input["after"]);
            let before = image(&table, &input["before"]);
            let physical = input["physical_table_id"].as_i64().unwrap();
            let result = simple::row_values(
                &table,
                physical,
                input["commit_ts"].as_u64().unwrap(),
                after.as_deref(),
                before.as_deref(),
                None,
                &cfg,
                max,
                None,
                build,
            );
            // Kafka/Pulsar publish a claim before this shared production
            // guard rejects an oversized reference. No broker is needed
            // for the original test's typed size-error assertion.
            result.and_then(|message| {
                crate::canal::check_reference(&message, max)?;
                Ok(message)
            })
        }
        _ => unreachable!(),
    };
    if !case["native_error"].is_null() {
        let error = result
            .err()
            .unwrap_or_else(|| panic!("{root}:{} expected original size rejection", case["site"]));
        assert!(
            error.is::<crate::large_message::TooLarge>(),
            "{root}:{} {error:#}",
            case["site"]
        );
        return;
    }
    let actual = result.unwrap_or_else(|e| panic!("{root}:{} {e:#}", case["site"]));
    let expected_bytes = STANDARD
        .decode(case["native_packet"]["value"].as_str().unwrap())
        .unwrap();
    let mut expected = wire::parse(
        &wire::decompress(cfg.compression(), &expected_bytes, 64 << 20).unwrap(),
        cfg.encoding_format == "avro",
    )
    .unwrap();
    let mut encoded = wire::parse(
        &wire::decompress(cfg.compression(), &actual.value, 64 << 20).unwrap(),
        cfg.encoding_format == "avro",
    )
    .unwrap();
    normalize(&mut expected);
    normalize(&mut encoded);
    assert!(
        encoded == expected,
        "{root}:{} {}",
        case["site"],
        difference(&encoded, &expected, "".into()).unwrap()
    );
}
#[test]
fn original_producer_inputs_match_all_352_bound_native_cases() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/simple-original-producer-cases.json"
    ))
    .unwrap();
    let mut counts = [0; 3];
    let mut failures = Vec::new();
    for case in fixture["cases"].as_array().unwrap() {
        let index = match case["kind"].as_str().unwrap() {
            "encode_checkpoint" => 0,
            "encode_ddl" => 1,
            "append_row" => 2,
            _ => unreachable!(),
        };
        counts[index] += 1;
        if let Err(panic) =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| check_case(case)))
        {
            let message = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("non-string panic");
            failures.push(format!("{}:{} {message}", case["root"], case["sequence"]));
        }
    }
    assert_eq!(counts, [6, 246, 100]);
    assert!(
        failures.is_empty(),
        "{} original producer cases failed: {}",
        failures.len(),
        failures
            .iter()
            .take(12)
            .cloned()
            .collect::<Vec<_>>()
            .join("; ")
    );
}

#[derive(Debug)]
struct InjectedCodecFailure(std::sync::Arc<()>);
impl std::fmt::Display for InjectedCodecFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("injected codec failure")
    }
}
impl std::error::Error for InjectedCodecFailure {}
fn same_failure(error: anyhow::Error, marker: &std::sync::Arc<()>) {
    assert!(std::sync::Arc::ptr_eq(
        &error.downcast_ref::<InjectedCodecFailure>().unwrap().0,
        marker
    ));
}
#[test]
fn original_marshaller_failure_preserves_error_identity_and_pending_input() {
    let config = Config::default();
    assert!(config.validate().is_ok());
    let marker = std::sync::Arc::new(());
    let calls = std::cell::Cell::new(0);
    let fail = |_: &simple::Envelope, _: &Config| -> Result<Vec<u8>> {
        calls.set(calls.get() + 1);
        Err(anyhow::Error::new(InjectedCodecFailure(marker.clone())))
    };
    same_failure(
        simple::watermark_with(123, &config, 0, &fail)
            .err()
            .unwrap(),
        &marker,
    );
    assert_eq!(calls.get(), 1);
    same_failure(
        simple::ddl_with(0, "", 0, None, None, &config, usize::MAX, 0, &fail)
            .err()
            .unwrap(),
        &marker,
    );
    assert_eq!(calls.get(), 2);
    // Go's mock accepts an empty pointer-based RowEvent. Rust's row API
    // requires a borrowed table, so use one native input; the mock accepts
    // arbitrary arguments and the original assertion concerns the error.
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/simple-original-producer-cases.json"
    ))
    .unwrap();
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["kind"] == "append_row" && c["native_error"].is_null())
        .unwrap();
    let input = &case["input"];
    let table = table(
        &input["table_info"],
        &case["native_decoded_message"]["schemaVersion"],
        false,
    )
    .unwrap();
    let after = image(&table, &input["after"]);
    let before = image(&table, &input["before"]);
    same_failure(
        simple::row_values_with(
            &table,
            0,
            input["physical_table_id"].as_i64().unwrap(),
            input["commit_ts"].as_u64().unwrap(),
            after.as_deref(),
            before.as_deref(),
            None,
            &config,
            usize::MAX,
            None,
            0,
            &fail,
        )
        .err()
        .unwrap(),
        &marker,
    );
    assert_eq!(calls.get(), 3);
    let mut decoder = Decoder::new(config, 1024).unwrap();
    decoder.add_key_value(b"key", b"value").unwrap();
    // The Rust boundary returns Result rather than unwinding the caller.
    // Its exact injected failure and the original pending bytes survive.
    let error = decoder
        .has_next_with(|bytes, avro| {
            assert_eq!(bytes, b"value");
            assert!(!avro);
            Err(anyhow::Error::new(InjectedCodecFailure(marker.clone())))
        })
        .err()
        .unwrap();
    same_failure(error, &marker);
    assert_eq!(decoder.value.as_deref(), Some(&b"value"[..]));
    assert!(decoder.pending_message().is_none());
}
