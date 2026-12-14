use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
fn diff(a: &Value, b: &Value, path: &str) -> String {
    if let (Some(a), Some(b)) = (a.as_object(), b.as_object()) {
        for k in a.keys().chain(b.keys()) {
            let x = a.get(k).unwrap_or(&Value::Null);
            let y = b.get(k).unwrap_or(&Value::Null);
            if x != y || a.contains_key(k) != b.contains_key(k) {
                return diff(x, y, &format!("{path}/{k}"));
            }
        }
    }
    if let (Some(a), Some(b)) = (a.as_array(), b.as_array()) {
        if a.len() != b.len() {
            return format!("{path} lengths {} != {}", a.len(), b.len());
        }
        for (i, (a, b)) in a.iter().zip(b).enumerate() {
            if a != b {
                return diff(a, b, &format!("{path}/{i}"));
            }
        }
    }
    format!("{path}: {a:?} != {b:?}")
}

#[test]
fn native_all_types_schemas_old_values_controls_and_ddl_actions() {
    verify_native(
        include_str!("../../../tests/fixtures/debezium-native.json"),
        336,
        1024,
    );
}

#[test]
fn native_defaults_widths_temporal_precision_and_generated_columns() {
    verify_native(
        include_str!("../../../tests/fixtures/debezium-edge-native.json"),
        384,
        0,
    );
}

fn verify_native(text: &str, expected_cases: usize, expected_actions: usize) {
    let fixture: Value = serde_json::from_str(text).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), expected_cases);
    let ts = 470232271403876354;
    let mut checked = 0;
    for case in cases {
        let cfg = Config {
            extension: case["extension"].as_bool().unwrap(),
            disable_schema: case["disable_schema"].as_bool().unwrap(),
            old_value: case["old"].as_bool().unwrap(),
            cluster_id: "cluster.alpha".into(),
            ..Default::default()
        };
        let table = Table::from_value(&case["table_info"], "dbz.db", "items").unwrap();
        let text = case["raw"].as_str().unwrap();
        let raw = (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>();
        let mut key = table.prefix.clone();
        key.extend((1u64 ^ (1 << 63)).to_be_bytes());
        let values = table.wire_values(&key, &raw).unwrap();
        for expected in case["messages"].as_array().unwrap() {
            let kind = expected["kind"].as_str().unwrap();
            let packet = match kind {
                "watermark" => watermark(ts, &cfg, 0).unwrap(),
                "table-ddl" => ddl(
                    "dbz.db",
                    "items",
                    ts,
                    17,
                    "ALTER TABLE `dbz.db`.`items` COMMENT='native'",
                    Some(&case["table_info"]),
                    None,
                    &cfg,
                    0,
                )
                .unwrap(),
                "INSERT" | "UPDATE" | "DELETE" => Some(
                    row_values(
                        &table,
                        ts,
                        if kind != "DELETE" {
                            Some(&values)
                        } else {
                            None
                        },
                        if kind != "INSERT" {
                            Some(&values)
                        } else {
                            None
                        },
                        &cfg,
                        None,
                        0,
                    )
                    .unwrap(),
                ),
                _ => panic!("unknown native kind"),
            };
            if expected["omitted"] == true {
                assert!(packet.is_none());
                continue;
            }
            let packet = packet.unwrap();
            assert!(!packet.tombstone);
            let key: Value = serde_json::from_slice(&packet.key).unwrap();
            let value: Value = serde_json::from_slice(&packet.value).unwrap();
            assert!(
                key == expected["expected_key"],
                "key {} {kind} extension={} schema={} old={} {}",
                case["name"],
                cfg.extension,
                !cfg.disable_schema,
                cfg.old_value,
                diff(&key, &expected["expected_key"], "")
            );
            assert!(
                value == expected["expected_value"],
                "value {} {kind} extension={} schema={} old={} {}",
                case["name"],
                cfg.extension,
                !cfg.disable_schema,
                cfg.old_value,
                diff(&value, &expected["expected_value"], "")
            );
            checked += 1;
        }
    }
    assert_eq!(checked, expected_cases / 2 * 9);
    assert_eq!(fixture["ddls"].as_array().unwrap().len(), expected_actions);
    for expected in fixture["ddls"].as_array().unwrap() {
        let cfg = Config {
            extension: expected["extension"].as_bool().unwrap(),
            disable_schema: expected["disable_schema"].as_bool().unwrap(),
            cluster_id: "cluster.alpha".into(),
            ..Default::default()
        };
        let kind = expected["kind"].as_str().unwrap().parse::<u64>().unwrap();
        let actual = ddl(
            "dbz.db",
            "items",
            ts,
            kind,
            "ALTER TABLE `dbz.db`.`items` MODIFY v BIGINT",
            Some(&cases[0]["table_info"]),
            Some(("previous", "olditems")),
            &cfg,
            0,
        )
        .unwrap();
        if expected["omitted"] == true {
            assert!(actual.is_none(), "DDL {kind}");
            continue;
        }
        assert!(expected["error"].is_null());
        let actual = actual.unwrap();
        let key: Value = serde_json::from_slice(&actual.key).unwrap();
        let value: Value = serde_json::from_slice(&actual.value).unwrap();
        assert_eq!(key, expected["expected_key"], "DDL key {kind}");
        assert!(
            value == expected["expected_value"],
            "DDL value {kind} {}",
            diff(&value, &expected["expected_value"], "")
        );
        let native = STANDARD
            .decode(expected["value"].as_str().unwrap())
            .unwrap();
        assert!(!native.is_empty());
    }
}

#[test]
fn native_options_and_compression_cover_keys_values_and_controls() {
    for kind in [1, 2, 26] {
        assert_eq!(ddl_table_name("t", kind), "");
    }
    for kind in [3, 4, 14, 21, 24, 42] {
        assert_eq!(ddl_table_name("t", kind), "t");
    }
    let mut replica = crate::config_binding::replica_defaults();
    replica["sink"]["debezium_disable_schema"] = json!(true);
    replica["sink"]["debezium"]["output_old_value"] = json!(false);
    replica["sink"]["kafka_config"]["large_message_handle"] = json!({
        "large_message_handle_option":"none", "large_message_handle_compression":"snappy"
    });
    let spec = crate::mq::Spec::native(
        "kafka://broker/events?protocol=debezium&enable-tidb-extension=true&debezium-disable-schema=false",
        &replica,
    ).unwrap().with_cluster_id("custom-cluster");
    let crate::mq::Spec::Kafka(spec) = spec else {
        panic!("expected Kafka")
    };
    let cfg = spec.debezium.unwrap();
    assert!(!cfg.disable_schema);
    assert!(!cfg.old_value);
    assert!(cfg.extension);
    assert_eq!(cfg.cluster_id, "custom-cluster");
    assert_eq!(cfg.compression, crate::large_message::Compression::Snappy);
    for option in ["handle-key-only", "claim-check"] {
        replica["sink"]["kafka_config"]["large_message_handle"]["large_message_handle_option"] =
            json!(option);
        assert!(
            crate::mq::Spec::native("kafka://broker/events?protocol=debezium", &replica).is_err()
        );
    }
    for uri in [
        "kafka://broker/events?debezium-disable-schema=true",
        "kafka://broker/events?protocol=debezium&only-output-updated-columns=true",
    ] {
        assert!(crate::kafka::Spec::parse(uri, vec![]).is_err());
    }
    let fixture: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/debezium-native.json")).unwrap();
    let case = &fixture["cases"][0];
    let table = Table::from_value(&case["table_info"], "dbz.db", "items").unwrap();
    let plain = Config {
        extension: true,
        ..Default::default()
    };
    let messages = |cfg: &Config| {
        vec![
            row_values(
                &table,
                470232271403876354,
                Some(&[json!(1), json!(2)]),
                None,
                cfg,
                None,
                0,
            )
            .unwrap(),
            watermark(470232271403876354, cfg, 0).unwrap().unwrap(),
            ddl(
                "dbz.db",
                "items",
                470232271403876354,
                4,
                "DROP TABLE `dbz.db`.`items`",
                Some(&case["table_info"]),
                None,
                cfg,
                0,
            )
            .unwrap()
            .unwrap(),
        ]
    };
    let decode = |method, bytes: &[u8]| match method {
        crate::large_message::Compression::None => bytes.to_vec(),
        crate::large_message::Compression::Snappy => {
            snap::raw::Decoder::new().decompress_vec(bytes).unwrap()
        }
        crate::large_message::Compression::Lz4 => {
            use std::io::Read;
            let mut out = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .read_to_end(&mut out)
                .unwrap();
            out
        }
    };
    let expected = messages(&plain);
    for compression in [
        crate::large_message::Compression::None,
        crate::large_message::Compression::Snappy,
        crate::large_message::Compression::Lz4,
    ] {
        let cfg = Config {
            compression,
            ..plain.clone()
        };
        for (message, expected) in messages(&cfg).iter().zip(&expected) {
            assert_eq!(decode(compression, &message.key), expected.key);
            assert_eq!(decode(compression, &message.value), expected.value);
            assert!(!message.tombstone);
        }
    }
}

#[test]
fn native_view_exchange_and_primary_index_order_schemas() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-ddl-native.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 28);
    compare_native_ddl_schemas(cases);
}

#[test]
fn native_explicit_and_implicit_primary_key_schemas() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-primary-native.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 52);
    compare_native_ddl_schemas(cases);
}

#[test]
fn native_zero_invalid_and_nullable_timestamp_defaults() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-timestamp-default-native.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 40);
    for case in cases {
        let cfg = Config {
            extension: case["extension"].as_bool().unwrap(),
            ..Default::default()
        };
        let actual = case["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|column| schema::field(column, &cfg).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(json!(actual), case["expected_fields"], "{}", case["label"]);
    }
}

#[test]
fn native_sql_null_temporal_ddl_defaults() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/debezium-timestamp-default-native.json"
    ))
    .unwrap();
    let cases = fixture["ddl_cases"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    for case in cases {
        let cfg = Config {
            extension: case["extension"].as_bool().unwrap(),
            disable_schema: case["disable_schema"].as_bool().unwrap(),
            cluster_id: "cluster.alpha".into(),
            ..Default::default()
        };
        let packet = ddl(
            "test",
            "nullable_temporal",
            470232271403876354,
            3,
            case["query"].as_str().unwrap(),
            Some(&case["table_info"]),
            None,
            &cfg,
            0,
        )
        .unwrap()
        .unwrap();
        let key: Value = serde_json::from_slice(&packet.key).unwrap();
        let value: Value = serde_json::from_slice(&packet.value).unwrap();
        assert_eq!(key, case["expected_key"]);
        assert_eq!(value, case["expected_value"]);
    }
}

fn compare_native_ddl_schemas(cases: &[Value]) {
    for case in cases {
        let cfg = Config {
            extension: case["extension"].as_bool().unwrap(),
            disable_schema: case["disable_schema"].as_bool().unwrap(),
            cluster_id: "cluster.alpha".into(),
            ..Default::default()
        };
        let actual = ddl(
            case["db"].as_str().unwrap(),
            case["table"].as_str().unwrap(),
            470232271403876354,
            case["kind"].as_u64().unwrap(),
            case["query"].as_str().unwrap(),
            Some(&case["table_info"]),
            Some((
                case["previous_db"].as_str().unwrap(),
                case["previous_table"].as_str().unwrap(),
            )),
            &cfg,
            0,
        )
        .unwrap()
        .unwrap();
        let key: Value = serde_json::from_slice(&actual.key).unwrap();
        let value: Value = serde_json::from_slice(&actual.value).unwrap();
        assert_eq!(key, case["expected_key"], "{}", case["label"]);
        assert!(
            value == case["expected_value"],
            "{} {}",
            case["label"],
            diff(&value, &case["expected_value"], "")
        );
    }
}
