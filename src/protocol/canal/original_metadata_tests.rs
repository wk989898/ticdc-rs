//! Original Canal DDL, checkpoint, and routed-name contracts, using captured Go inputs.
use super::{decoder, Config};
use crate::{codec::Table, large_message::Compression, message::Message};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

const LIMIT: usize = 10 << 20;

fn records(root: &str, kind: &str) -> Vec<Value> {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/canal-DDL-checkpoint-native.json"
    ))
    .unwrap();
    fixture["observations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|record| record["root"] == root && record["kind"] == kind)
        .map(|record| record["data"].clone())
        .collect()
}

fn config(record: &Value) -> Config {
    assert_eq!(record["config"]["Protocol"], 5);
    assert_eq!(record["error"], Value::Null);
    assert_eq!(record["returned_non_nil"], true);
    Config {
        enable_tidb_extension: record["config"]["EnableTiDBExtension"].as_bool().unwrap(),
        ..Default::default()
    }
}

fn encoder_config(root: &str, encoded: &Value) -> Config {
    let constructors = records(root, "new_row_encoder");
    let constructor = constructors
        .iter()
        .find(|record| record["object_id"] == encoded["encoder_id"])
        .unwrap();
    config(constructor)
}

fn document(value: &[u8]) -> Value {
    let mut value: Value = serde_json::from_slice(value).unwrap();
    // Both implementations use wall-clock milliseconds here, independently
    // from the exact commit TSO and its physical millisecond component.
    assert!(value["ts"].as_u64().unwrap() > 0);
    value.as_object_mut().unwrap().remove("ts");
    value
}

fn compare_packet(message: &Message, reference: &Value) -> Value {
    assert!(message.key.is_empty());
    assert!(reference["key"].is_null());
    let expected = STANDARD
        .decode(reference["value"].as_str().unwrap())
        .unwrap();
    let actual = document(&message.value);
    assert_eq!(actual, document(&expected));
    actual
}

fn decoder(config: &Config) -> decoder::Decoder {
    decoder::Decoder::new(config.enable_tidb_extension, Compression::None, LIMIT).unwrap()
}

fn encode_ddl(root: &str, encoded: &Value) -> (Config, Message) {
    assert!(encoded["error"].is_null());
    let config = encoder_config(root, encoded);
    let input = &encoded["input"];
    let message = super::ddl(
        input["target_schema"].as_str().unwrap(),
        input["target_table"].as_str().unwrap(),
        input["commit_ts"].as_u64().unwrap(),
        input["type"].as_u64().unwrap(),
        input["query"].as_str().unwrap(),
        &config,
        LIMIT,
    )
    .unwrap();
    compare_packet(&message, &encoded["message"]);
    (config, message)
}

#[test]
fn original_encode_checkpoint_event() {
    let root = "TestEncodeCheckpointEvent";
    let checkpoints = records(root, "encode_checkpoint");
    assert_eq!(checkpoints.len(), 2);
    for checkpoint in checkpoints {
        let config = encoder_config(root, &checkpoint);
        let ts = checkpoint["commit_ts"].as_u64().unwrap();
        assert_eq!(ts, 2333);
        assert!(checkpoint["error"].is_null());
        let message = super::resolved(ts, &config, LIMIT).unwrap();
        if !config.enable_tidb_extension {
            assert!(message.is_none());
            assert!(checkpoint["message"].is_null());
            // The original test continues here. Its later disabled-decoder
            // branch has no native observations and is not claimed executed.
            continue;
        }
        let message = message.unwrap();
        compare_packet(&message, &checkpoint["message"]);
        let mut decoder = decoder(&config);
        decoder.add_key_value(&message.key, &message.value).unwrap();
        assert_eq!(
            decoder.has_next().unwrap(),
            Some(decoder::MessageType::Resolved)
        );
        assert_eq!(decoder.next_resolved_event().unwrap(), ts);
        assert_eq!(decoder.has_next().unwrap(), None);
    }
}

#[test]
fn original_checkpoint_event_value_marshal() {
    let root = "TestCheckpointEventValueMarshal";
    let checkpoints = records(root, "encode_checkpoint");
    assert_eq!(checkpoints.len(), 1);
    let checkpoint = &checkpoints[0];
    let config = encoder_config(root, checkpoint);
    let ts = checkpoint["commit_ts"].as_u64().unwrap();
    assert_eq!(ts, 1024);
    let message = super::resolved(ts, &config, LIMIT).unwrap().unwrap();
    let value = compare_packet(&message, &checkpoint["message"]);
    assert_eq!(value["_tidb"]["watermarkTs"], ts);
    assert_eq!(value["type"], "TIDB_WATERMARK");
    assert_eq!(value["database"], "");
    assert_eq!(value["table"], "");
    assert_eq!(value["sql"], "");
    assert_eq!(value["isDdl"], false);
    assert_eq!(value["es"], 0);
    for name in ["data", "old", "sqlType", "mysqlType"] {
        assert!(value.as_object().unwrap().contains_key(name));
        assert!(value[name].is_null(), "{name}");
    }
}

#[test]
fn original_new_canal_json_message_from_ddl() {
    let root = "TestNewCanalJSONMessageFromDDL";
    let messages = records(root, "ddl_JSON");
    assert_eq!(messages.len(), 2);
    for encoded in messages {
        let config = encoder_config(root, &encoded);
        let input = &encoded["input"];
        let ts = input["commit_ts"].as_u64().unwrap();
        let message = super::ddl(
            input["target_schema"].as_str().unwrap(),
            input["target_table"].as_str().unwrap(),
            ts,
            input["type"].as_u64().unwrap(),
            input["query"].as_str().unwrap(),
            &config,
            LIMIT,
        )
        .unwrap();
        let value = document(&message.value);
        let mut expected = encoded["message"].clone();
        assert!(expected["ts"].as_u64().unwrap() > 0);
        expected.as_object_mut().unwrap().remove("ts");
        assert_eq!(value, expected);
        assert!(value.is_object());
        assert_eq!(value["es"], ts >> 18);
        assert_eq!(value["isDdl"], true);
        assert_eq!(value["database"], "test");
        assert_eq!(value["table"], "person");
        assert_eq!(value["sql"], input["query"]);
        assert_eq!(value["type"], "CREATE");
        if config.enable_tidb_extension {
            assert!(value["_tidb"].is_object());
            assert_eq!(value["_tidb"]["commitTs"], ts);
        } else {
            assert!(!value.as_object().unwrap().contains_key("_tidb"));
        }
    }
}

#[test]
fn original_ddl_event_with_extension() {
    let root = "TestDDLEventWithExtension";
    let messages = records(root, "encode_ddl");
    assert_eq!(messages.len(), 1);
    let encoded = &messages[0];
    let (config, message) = encode_ddl(root, encoded);
    assert!(config.enable_tidb_extension);
    let mut decoder = decoder(&config);
    decoder.add_key_value(&message.key, &message.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Ddl));
    let event = decoder.next_ddl_event().unwrap();
    let input = &encoded["input"];
    assert_eq!(event.query, input["query"].as_str().unwrap());
    assert_eq!(event.commit_ts, input["commit_ts"].as_u64().unwrap());
    assert_eq!(event.schema, input["schema"].as_str().unwrap());
    assert_eq!(event.table, input["table"].as_str().unwrap());
}

#[test]
fn original_encode_routed_ddl_event_uses_target_names() {
    let root = "TestEncodeRoutedDDLEventUsesTargetNames";
    let messages = records(root, "encode_ddl");
    assert_eq!(messages.len(), 1);
    let (config, message) = encode_ddl(root, &messages[0]);
    let mut decoder = decoder(&config);
    decoder.add_key_value(&message.key, &message.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Ddl));
    let event = decoder.next_ddl_event().unwrap();
    assert_eq!(event.schema, "target_db");
    assert_eq!(event.table, "target_table");
    assert!(event.query.contains("`target_db`.`target_table`"));
}

#[test]
fn original_encode_routed_dml_event_uses_target_names() {
    let root = "TestEncodeRoutedDMLEventUsesTargetNames";
    let appends = records(root, "append_row");
    assert_eq!(appends.len(), 1);
    let append = &appends[0];
    let config = encoder_config(root, append);
    let input = &append["input"];
    let mut table = Table::from_value_mode(
        &input["table_info"],
        input["source_schema"].as_str().unwrap(),
        input["source_table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    table
        .set_target(crate::table_route::Name::new("target_db", "target_table"))
        .unwrap();
    let native = &input["after"];
    assert_eq!(native["native_reencoded_same_chunk"], true);
    let mut key = vec![b't'];
    key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.extend_from_slice(&((native["handle"].as_i64().unwrap() as u64) ^ (1 << 63)).to_be_bytes());
    let values = table
        .wire_values(
            &key,
            &STANDARD.decode(native["row_v2"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
    let message = super::row(
        &table,
        input["commit_ts"].as_u64().unwrap(),
        Some(&values),
        None,
        &config,
        LIMIT,
    )
    .unwrap();
    let builds = records(root, "build");
    assert_eq!(builds.len(), 1);
    assert_eq!(builds[0]["messages"].as_array().unwrap().len(), 1);
    compare_packet(&message, &builds[0]["messages"][0]);
    let mut decoder = decoder(&config);
    decoder.add_key_value(&message.key, &message.value).unwrap();
    assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Row));
    let event = decoder.next_dml_message().unwrap().materialize().unwrap();
    assert_eq!(event.schema, "target_db");
    assert_eq!(event.table, "target_table");
    assert_eq!(event.table_info()["name"]["O"], "target_table");
    assert_eq!(event.commit_ts, 0);
}

#[test]
fn original_checkpoint_ts() {
    let root = "TestCheckpointTs";
    let checkpoints = records(root, "encode_checkpoint");
    assert_eq!(checkpoints.len(), 2);
    for checkpoint in checkpoints {
        let config = encoder_config(root, &checkpoint);
        let ts = checkpoint["commit_ts"].as_u64().unwrap();
        assert_eq!(ts, 179394);
        let message = super::resolved(ts, &config, LIMIT).unwrap();
        if !config.enable_tidb_extension {
            assert!(message.is_none());
            assert!(checkpoint["message"].is_null());
            continue;
        }
        let message = message.unwrap();
        compare_packet(&message, &checkpoint["message"]);
        let mut decoder = decoder(&config);
        decoder.add_key_value(&message.key, &message.value).unwrap();
        assert_eq!(
            decoder.has_next().unwrap(),
            Some(decoder::MessageType::Resolved)
        );
        assert_eq!(decoder.next_resolved_event().unwrap(), ts);
    }
}

#[test]
fn original_create_table_ddl() {
    let root = "TestCreateTableDDL";
    let messages = records(root, "encode_ddl");
    assert_eq!(messages.len(), 2);
    for encoded in messages {
        let (config, message) = encode_ddl(root, &encoded);
        let mut decoder = decoder(&config);
        decoder.add_key_value(&message.key, &message.value).unwrap();
        assert_eq!(decoder.has_next().unwrap(), Some(decoder::MessageType::Ddl));
        let event = decoder.next_ddl_event().unwrap();
        let input = &encoded["input"];
        assert_eq!(event.query, input["query"].as_str().unwrap());
        assert_eq!(event.action, input["type"].as_u64().unwrap());
        assert_eq!(
            serde_json::to_value(&event.blocked.influence).unwrap(),
            json!("normal")
        );
        assert_eq!(event.schema, input["schema"].as_str().unwrap());
        assert_eq!(event.table, input["table"].as_str().unwrap());
        if config.enable_tidb_extension {
            assert_eq!(event.commit_ts, input["commit_ts"].as_u64().unwrap());
        } else {
            assert_eq!(event.commit_ts, 0);
        }
    }
}
