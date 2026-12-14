    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    #[test]
    fn native_table_boundaries_literals_and_long_offsets() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/snappy-better-native.json"
        ))
        .unwrap();
        assert_eq!(cases.as_array().unwrap().len(), 69);
        for case in cases.as_array().unwrap() {
            let raw = STANDARD.decode(case["raw"].as_str().unwrap()).unwrap();
            let native = STANDARD.decode(case["encoded"].as_str().unwrap()).unwrap();
            let encoded = encode(&raw);
            assert_eq!(
                encoded, native,
                "size {} mode {}",
                case["size"], case["mode"]
            );
            assert_eq!(
                snap::raw::Decoder::new().decompress_vec(&encoded).unwrap(),
                raw
            );
        }
    }
