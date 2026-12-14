use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::json;
use std::io::Read;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../tests/fixtures/open-large-native.json")).unwrap()
}
fn decoded(bytes: &[u8], method: Compression) -> Vec<u8> {
    match method {
        Compression::None => bytes.to_vec(),
        Compression::Snappy => snap::raw::Decoder::new().decompress_vec(bytes).unwrap(),
        Compression::Lz4 => {
            let mut raw = Vec::new();
            lz4_flex::frame::FrameDecoder::new(bytes)
                .read_to_end(&mut raw)
                .unwrap();
            raw
        }
    }
}
fn frames(packet: &Packet, method: Compression) -> Value {
    assert_eq!(&packet.key[..8], &1u64.to_be_bytes());
    let mut keys = &packet.key[8..];
    let mut values = packet.value.as_slice();
    let mut messages = Vec::new();
    while !keys.is_empty() {
        let size = u64::from_be_bytes(keys[..8].try_into().unwrap()) as usize;
        let mut key: Value = serde_json::from_slice(&keys[8..8 + size]).unwrap();
        keys = &keys[8 + size..];
        let size = u64::from_be_bytes(values[..8].try_into().unwrap()) as usize;
        let value = if size == 0 {
            Value::Null
        } else {
            serde_json::from_slice(&decoded(&values[8..8 + size], method)).unwrap()
        };
        values = &values[8 + size..];
        if key["ccl"].is_string() {
            key["ccl"] = json!("$CLAIM");
        }
        messages.push(json!({"key":key,"value":value}));
    }
    assert!(values.is_empty());
    json!(messages)
}
#[test]
fn native_open_single_batch_objects_and_error_side_effect_order() {
    let fixture = fixture();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 756);
    for (serial, case) in fixture["cases"].as_array().unwrap().iter().enumerate() {
        let table = Table::from_value_mode(
            &fixture["tables"][case["mode"].as_str().unwrap()],
            "large",
            "items",
            true,
        )
        .unwrap();
        let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
        let max = case["limit"].as_u64().unwrap() as usize;
        let spec = Spec {
            compression: method,
            handle_key_only: case["policy"] == "handle-key-only",
            claim_check: if case["policy"] == "claim-check" {
                Some(crate::claim_check::Spec {
                    storage_uri: case["storage_uri"].as_str().unwrap().into(),
                    raw_value: false,
                })
            } else {
                None
            },
        };
        let mut prepared = Vec::new();
        let mut objects = Vec::new();
        let mut failed = false;
        for input in case["inputs"].as_array().unwrap() {
            let frame = Frame::row(
                &table,
                input["ts"].as_u64().unwrap(),
                None,
                input["after"].as_array().map(Vec::as_slice),
                input["before"].as_array().map(Vec::as_slice),
                None,
            )
            .unwrap();
            let pending = match frame.prepare(Some(&spec), max) {
                Ok(p) => p,
                Err(_) => {
                    failed = true;
                    break;
                }
            };
            if let Some(claim) = &pending.claim {
                let wrapper: Value = serde_json::from_slice(&claim.bytes).unwrap();
                let packet = Packet {
                    key: STANDARD.decode(wrapper["key"].as_str().unwrap()).unwrap(),
                    value: STANDARD.decode(wrapper["value"].as_str().unwrap()).unwrap(),
                    claim: None,
                    tombstone: false,
                    ..Default::default()
                };
                objects.push(frames(&packet, method));
                assert_eq!(
                    spec.claim_check
                        .as_ref()
                        .unwrap()
                        .location(&claim.name)
                        .unwrap(),
                    claim.location
                );
            }
            match pending.finish(max) {
                Ok(frame) => prepared.push(frame),
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        assert_eq!(failed, case["error"] == true, "error {serial}");
        let mut native_objects = case["objects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|o| o["expected"].clone())
            .collect::<Vec<_>>();
        objects.sort_by_key(|v| v[0]["key"]["ts"].as_u64().unwrap());
        native_objects.sort_by_key(|v| v[0]["key"]["ts"].as_u64().unwrap());
        assert_eq!(objects, native_objects, "publication before error {serial}");
        if failed {
            continue;
        }
        let packets = packets(prepared, max, case["batch"].as_u64().unwrap() as usize).unwrap();
        let expected = case["packets"].as_array().unwrap();
        assert_eq!(packets.len(), expected.len(), "batch count {serial}");
        for (packet, expected) in packets.iter().zip(expected) {
            assert_eq!(
                frames(packet, method),
                expected["expected"],
                "packet {serial}"
            );
            assert!(packet.key.len() + packet.value.len() + RECORD_OVERHEAD <= max);
            if method == Compression::None {
                assert_eq!(
                    packet.key.len() + packet.value.len() + RECORD_OVERHEAD,
                    expected["length"].as_u64().unwrap() as usize,
                    "length {serial}"
                );
            }
        }
    }
}
#[test]
fn native_open_control_framing_compression_and_size_exemption() {
    let fixture = fixture();
    assert_eq!(fixture["controls"].as_array().unwrap().len(), 9);
    for case in fixture["controls"].as_array().unwrap() {
        let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
        let frame = match case["kind"].as_str().unwrap() {
            "ddl" => Frame::ddl(
                "large",
                "items",
                470232271403876354,
                5,
                "ALTER TABLE large.items ADD n INT",
            ),
            "schema" => Frame::ddl(
                "large",
                "",
                470232271403876354,
                1,
                "ALTER TABLE large.items ADD n INT",
            ),
            _ => Frame::resolved(470232271403876354),
        }
        .unwrap();
        let packet = control(frame, method).unwrap();
        assert_eq!(frames(&packet, method), case["packet"]["expected"]);
        if method == Compression::Lz4 && case["kind"] != "resolved" {
            let native = STANDARD
                .decode(case["packet"]["value"].as_str().unwrap())
                .unwrap();
            assert_eq!(
                &packet.value[8..15],
                &native[8..15],
                "native LZ4 frame header"
            );
        }
        assert!(packet.key.len() + packet.value.len() > 1);
    }
}
