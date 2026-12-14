    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};
    use std::io::{Read, Write};

    fn cases() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-compression-native.json"
        ))
        .unwrap();
        fixture["cases"].as_array().unwrap().clone()
    }
    fn decompressed(method: Compression, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        match method {
            Compression::None => out.extend(bytes),
            Compression::Gzip => {
                flate2::read::GzDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
            }
            Compression::Snappy => {
                if !bytes.starts_with(b"\x82SNAPPY\0") {
                    return snap::raw::Decoder::new().decompress_vec(bytes).unwrap();
                }
                assert_eq!(&bytes[..16], b"\x82SNAPPY\0\0\0\0\x01\0\0\0\x01");
                let mut bytes = &bytes[16..];
                while !bytes.is_empty() {
                    let n = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
                    out.extend(
                        snap::raw::Decoder::new()
                            .decompress_vec(&bytes[4..4 + n])
                            .unwrap(),
                    );
                    bytes = &bytes[4 + n..];
                }
            }
            Compression::Lz4 => {
                lz4_flex::frame::FrameDecoder::new(bytes)
                    .read_to_end(&mut out)
                    .unwrap();
            }
            Compression::Zstd => {
                out = zstd::stream::decode_all(bytes).unwrap();
            }
        };
        out
    }
    fn plain_records(bytes: &[u8], method: Compression, modern: bool) -> Vec<u8> {
        assert_eq!(
            i32::from_be_bytes(bytes[8..12].try_into().unwrap()) as usize,
            bytes.len() - 12
        );
        if modern {
            assert_eq!(bytes[16], 2);
            assert_eq!(
                u32::from_be_bytes(bytes[17..21].try_into().unwrap()),
                crc::Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&bytes[21..])
            );
            assert_eq!(
                u16::from_be_bytes(bytes[21..23].try_into().unwrap()),
                method as u16
            );
            let mut out = bytes[..61].to_vec();
            out[21..23].copy_from_slice(&0u16.to_be_bytes());
            out.extend(decompressed(method, &bytes[61..]));
            let length = i32::try_from(out.len() - 12).unwrap();
            out[8..12].copy_from_slice(&length.to_be_bytes());
            let crc = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI).checksum(&out[21..]);
            out[17..21].copy_from_slice(&crc.to_be_bytes());
            out
        } else {
            assert_eq!(
                u32::from_be_bytes(bytes[12..16].try_into().unwrap()),
                crc::Crc::<u32>::new(&crc::CRC_32_ISO_HDLC).checksum(&bytes[16..])
            );
            assert_eq!(bytes[17], method as u8);
            if method.is_none() {
                return bytes.to_vec();
            }
            let offset = if bytes[16] == 1 { 26 } else { 18 };
            assert_eq!(&bytes[offset..offset + 4], &(-1i32).to_be_bytes());
            let n = u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
            assert_eq!(offset + 8 + n, bytes.len());
            let raw = decompressed(method, &bytes[offset + 8..]);
            plain_records(&raw, Compression::None, false)
        }
    }
    fn sample(case: &Value) -> (i16, Compression, Message) {
        (
            case["produce"].as_i64().unwrap() as i16,
            serde_json::from_value(case["codec"].clone()).unwrap(),
            Message {
                key: STANDARD.decode(case["key"].as_str().unwrap()).unwrap(),
                value: STANDARD.decode(case["value"].as_str().unwrap()).unwrap(),
                claim: None,
                tombstone: false,
                ..Default::default()
            },
        )
    }
    #[test]
    fn pinned_sarama_compressed_sets_keep_headers_crcs_and_records() {
        let cases = cases();
        assert_eq!(cases.len(), 90);
        for (serial, case) in cases.iter().enumerate() {
            let (version, method, packet) = sample(case);
            assert_eq!(
                method.validate(case["version"].as_str()).is_ok(),
                case["valid"] == true,
                "version {serial}"
            );
            if case["valid"] != true {
                continue;
            }
            let native = STANDARD.decode(case["records"].as_str().unwrap()).unwrap();
            let ours = record_set(version, &packet, 1767225600000, method).unwrap();
            let plain = record_set(version, &packet, 1767225600000, Compression::None).unwrap();
            assert_eq!(
                plain_records(&native, method, version >= 3),
                plain,
                "native {serial}"
            );
            assert_eq!(
                plain_records(&ours, method, version >= 3),
                plain,
                "ours {serial}"
            );
        }
    }
    #[test]
    fn pinned_sarama_null_values_remain_tombstones_for_every_wire_format() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/kafka-tombstone-native.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 60);
        for (serial, case) in cases.iter().enumerate().filter(|(_, c)| c["valid"] == true) {
            let (version, method, mut packet) = sample(case);
            packet.tombstone = true;
            let native = STANDARD.decode(case["records"].as_str().unwrap()).unwrap();
            let ours = record_set(version, &packet, 1767225600000, method).unwrap();
            let plain = record_set(version, &packet, 1767225600000, Compression::None).unwrap();
            assert_eq!(
                plain_records(&native, method, version >= 3),
                plain,
                "native tombstone {serial}"
            );
            assert_eq!(
                plain_records(&ours, method, version >= 3),
                plain,
                "Rust tombstone {serial}"
            );
            packet.tombstone = false;
            assert_ne!(
                record_set(version, &packet, 1767225600000, Compression::None).unwrap(),
                plain,
                "empty bytes are distinct from null {serial}"
            );
        }
    }
    #[test]
    #[ignore = "requires the pinned Go helper via TEST_KAFKA_NATIVE_DECODER"]
    fn pinned_native_fetch_decoder_reads_rust_compressed_bytes_and_rejects_bad_crcs() {
        use std::process::{Command, Stdio};
        let mut input = Vec::new();
        let mut expected = Vec::new();
        for case in cases().iter().filter(|c| c["valid"] == true) {
            let (version, method, packet) = sample(case);
            let records = record_set(version, &packet, 1767225600000, method).unwrap();
            serde_json::to_writer(&mut input, &json!({"records":STANDARD.encode(&records)}))
                .unwrap();
            input.push(b'\n');
            expected.push(json!({"codec":method.name(),"messages":[{"key":STANDARD.encode(&packet.key),"value":STANDARD.encode(&packet.value)}]}));
            if version >= 3 && !method.is_none() {
                let mut corrupt = records;
                let last = corrupt.len() - 1;
                corrupt[last] ^= 1;
                serde_json::to_writer(&mut input, &json!({"records":STANDARD.encode(corrupt)}))
                    .unwrap();
                input.push(b'\n');
                expected.push(Value::Null);
            }
        }
        let mut child = Command::new(std::env::var("TEST_KAFKA_NATIVE_DECODER").unwrap())
            .arg("--decode")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let writing = std::thread::spawn(move || stdin.write_all(&input).unwrap());
        let output = child.wait_with_output().unwrap();
        writing.join().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let rows = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str::<Value>(s).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(rows.len(), expected.len());
        for (serial, (actual, expected)) in rows.iter().zip(&expected).enumerate() {
            if expected.is_null() {
                assert!(actual["error"].is_string(), "bad CRC {serial}: {actual}")
            } else {
                assert_eq!(actual, expected, "decoded {serial}")
            }
        }
    }
