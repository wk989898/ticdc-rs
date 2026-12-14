use super::*;
use std::io::Read;
fn plain(bytes: &[u8], method: Compression) -> Vec<u8> {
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
fn json(bytes: &[u8], method: Compression) -> Value {
    super::avro_tests::read(&plain(bytes, method))
}
fn normalized(bytes: &[u8], method: Compression) -> Value {
    super::avro_tests::normalized(json(bytes, method))
}
fn at(v: &Value) -> &Value {
    super::avro_tests::payload(v)
}

fn stored(bytes: &[u8], raw_value: bool) -> Vec<u8> {
    if raw_value {
        bytes.to_vec()
    } else {
        let v: Value = serde_json::from_slice(bytes).unwrap();
        assert!(v["key"].is_null());
        STANDARD.decode(v["value"].as_str().unwrap()).unwrap()
    }
}
#[test]
fn native_avro_compression_handles_claim_objects_raw_value_and_error_order() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/simple-avro-large-native.json"
    ))
    .unwrap();
    assert_eq!(fixture["cases"].as_array().unwrap().len(), 1008);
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
        let raw_value = case["raw_value"] == true;
        let cfg = Config {
            encoding_format: "avro".into(),
            large_message: Some(Large {
                compression: method,
                handle_key_only: case["policy"] == "handle-key-only",
                claim_check: if case["policy"] == "claim-check" {
                    Some(crate::claim_check::Spec {
                        storage_uri: case["storage_uri"].as_str().unwrap().into(),
                        raw_value,
                    })
                } else {
                    None
                },
            }),
            ..Default::default()
        };
        let mut packets = Vec::new();
        let mut objects = Vec::new();
        let mut failed = false;
        let native_packets = case["packets"].as_array().unwrap();
        let native_objects = case["objects"].as_array().unwrap();
        for input in case["inputs"].as_array().unwrap() {
            let ts = input["ts"].as_u64().unwrap();
            let build = native_packets
                .iter()
                .map(|p| {
                    json(
                        &STANDARD.decode(p["value"].as_str().unwrap()).unwrap(),
                        method,
                    )
                })
                .chain(native_objects.iter().map(|o| {
                    json(
                        &stored(
                            &STANDARD.decode(o["bytes"].as_str().unwrap()).unwrap(),
                            raw_value,
                        ),
                        method,
                    )
                }))
                .find(|v| at(v)["commitTs"] == ts)
                .and_then(|v| at(&v)["buildTs"].as_i64())
                .unwrap_or(1793818000000);
            let packet = match row_values(
                &table,
                table.id,
                ts,
                input["after"].as_array().map(Vec::as_slice),
                input["before"].as_array().map(Vec::as_slice),
                None,
                &cfg,
                max,
                None,
                build,
            ) {
                Ok(p) => p,
                Err(_) => {
                    failed = true;
                    break;
                }
            };
            if let Some(claim) = &packet.claim {
                objects.push(normalized(&stored(&claim.bytes, raw_value), method));
                assert_eq!(
                    cfg.large_message
                        .as_ref()
                        .unwrap()
                        .claim_check
                        .as_ref()
                        .unwrap()
                        .location(&claim.name)
                        .unwrap(),
                    claim.location
                );
            }
            if check(&packet, max).is_err() {
                failed = true;
                break;
            }
            packets.push(packet);
        }
        assert_eq!(failed, case["error"] == true, "error {serial}");
        let mut expected_objects = native_objects
            .iter()
            .map(|o| o["expected"].clone())
            .collect::<Vec<_>>();
        objects.sort_by_key(|v| at(v)["commitTs"].as_u64().unwrap());
        expected_objects.sort_by_key(|v| at(v)["commitTs"].as_u64().unwrap());
        assert_eq!(
            objects, expected_objects,
            "objects published before errors {serial}"
        );
        if failed {
            continue;
        }
        assert_eq!(
            packets.len(),
            native_packets.len(),
            "one Simple row per message {serial}"
        );
        for (packet, expected) in packets.iter().zip(native_packets) {
            assert_eq!(
                normalized(&packet.value, method),
                expected["expected"],
                "record {serial}"
            );
            assert!(packet.key.is_empty());
            assert!(packet.value.len() + RECORD_OVERHEAD <= max);
        }
    }
}
#[test]
fn native_ddl_size_check_and_compressed_watermark_exemption() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/simple-avro-large-native.json"
    ))
    .unwrap();
    assert_eq!(fixture["controls"].as_array().unwrap().len(), 9);
    for case in fixture["controls"].as_array().unwrap() {
        let method: Compression = serde_json::from_value(case["compression"].clone()).unwrap();
        let cfg = Config {
            encoding_format: "avro".into(),
            large_message: Some(Large {
                compression: method,
                handle_key_only: false,
                claim_check: None,
            }),
            ..Default::default()
        };
        if case["kind"] == "resolved" {
            let native = STANDARD
                .decode(case["packet"]["value"].as_str().unwrap())
                .unwrap();
            let build = at(&json(&native, method))["buildTs"].as_i64().unwrap();
            let packet = watermark(470232271403876354, &cfg, build).unwrap();
            assert_eq!(
                normalized(&packet.value, method),
                case["packet"]["expected"]
            );
            assert!(packet.value.len() + RECORD_OVERHEAD > 1);
        } else {
            assert!(case["error"] == true);
            assert!(ddl(
                if case["kind"] == "ddl" { 5 } else { 1 },
                "ALTER TABLE large.items ADD n INT",
                470232271403876354,
                None,
                None,
                &cfg,
                1,
                1793818000000
            )
            .is_err());
        }
    }
}

#[test]
fn compressed_avro_checks_its_exact_encoded_boundary() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/simple-avro-large-native.json"
    ))
    .unwrap();
    let table = Table::from_value(&fixture["tables"]["pk"], "large", "items").unwrap();
    let after = vec![
        json!(1),
        json!("a moderately long payload with a repeated repeated suffix"),
        json!(7),
    ];
    let before = vec![json!(1), json!("previous value"), json!(7)];
    for method in [Compression::None, Compression::Snappy, Compression::Lz4] {
        let cfg = Config {
            encoding_format: "avro".into(),
            large_message: Some(Large {
                compression: method,
                handle_key_only: false,
                claim_check: None,
            }),
            ..Default::default()
        };
        for (after, before) in [
            (Some(after.as_slice()), None),
            (Some(after.as_slice()), Some(before.as_slice())),
            (None, Some(before.as_slice())),
        ] {
            let encode = |max| {
                row_values(
                    &table,
                    table.id,
                    470232271403876354,
                    after,
                    before,
                    None,
                    &cfg,
                    max,
                    None,
                    1793820785000,
                )
            };
            let packet = encode(1000000).unwrap();
            let boundary = packet.value.len() + RECORD_OVERHEAD;
            assert_eq!(encode(boundary).unwrap().value, packet.value);
            let error = encode(boundary - 1).err().unwrap();
            let error = error.downcast_ref::<TooLarge>().unwrap();
            assert_eq!((error.0, error.1), (boundary, boundary - 1));
        }
    }
}
