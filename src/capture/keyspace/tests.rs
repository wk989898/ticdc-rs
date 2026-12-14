    use super::*;
    fn bytes(value: &serde_json::Value) -> Vec<u8> {
        let value = value.as_str().unwrap();
        (0..value.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
            .collect()
    }
    #[test]
    fn actual_go_codec_keys_ranges_and_region_boundaries_match() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/keyspace-codec-native.json"))
                .unwrap();
        let rows = fixture["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 513);
        for row in rows {
            let codec = Codec::txn(row["id"].as_u64().unwrap() as u32);
            if row["construction_error"] == true {
                assert!(codec.is_err());
                continue;
            }
            let codec = codec.unwrap();
            let key = bytes(&row["key"]);
            let end = bytes(&row["end"]);
            let (start, limit) = codec.encode_range(&key, &end);
            assert_eq!(codec.encode_key(&key).as_ref(), bytes(&row["encoded_key"]));
            assert_eq!(start.as_ref(), bytes(&row["encoded_start"]));
            assert_eq!(limit.as_ref(), bytes(&row["encoded_end"]));
            assert_eq!(
                crate::codec::comparable(&start),
                bytes(&row["region_start"])
            );
            assert_eq!(crate::codec::comparable(&limit), bytes(&row["region_end"]));
            assert_eq!(
                codec.decode_key(&start).unwrap(),
                bytes(&row["decoded_key"])
            );
        }
    }
    #[test]
    fn foreign_raw_truncated_and_neighbor_keys_are_rejected() {
        for id in [0, 1, 255, 256, 0xfffffe, 0xffffff] {
            let codec = Codec::txn(id).unwrap();
            for foreign in [
                vec![],
                vec![b'x'],
                vec![b'x', 0, 0],
                vec![b't'; 12],
                Codec::txn(id ^ 1).unwrap().encode_key(b"m").into_owned(),
            ] {
                assert!(codec.decode_key(&foreign).is_err());
            }
            let mut raw = codec.encode_key(b"m").into_owned();
            raw[0] = b'r';
            assert!(codec.decode_key(&raw).is_err());
            let (_, end) = codec.encode_range(b"", b"");
            assert!(codec.decode_key(&end).is_err());
        }
    }
    #[test]
    fn classic_bytes_and_default_context_encoding_are_preserved() {
        use prost::Message;
        let codec = Codec::default();
        let key = b"m\0t";
        assert!(matches!(codec.encode_key(key), Cow::Borrowed(_)));
        assert_eq!(codec.encode_range(key, b"").0.as_ref(), key);
        assert_eq!(codec.decode_key(key).unwrap(), key);
        let mut context = crate::kvrpcpb::Context::default();
        let before = context.encode_to_vec();
        codec.apply_context(&mut context);
        assert_eq!(before, context.encode_to_vec());
        Codec::txn(1).unwrap().apply_context(&mut context);
        assert_eq!(context.api_version, 2);
        assert_eq!(context.keyspace_id, 1);
    }

    #[test]
    fn scoped_region_bounds_clip_only_at_keyspace_edges() {
        for id in [0, 1, 255, 256, 0xfffffe, 0xffffff] {
            let codec = Codec::txn(id).unwrap();
            let start = crate::codec::comparable(b"m");
            let end = crate::codec::comparable(b"z");
            let (wire_start, wire_end) = codec.encode_comparable_range(&start, &end).unwrap();
            assert_eq!(
                codec
                    .decode_comparable_bounds(&wire_start, &wire_end)
                    .unwrap(),
                (start.clone(), end.clone())
            );
            assert_eq!(
                codec.decode_comparable_bounds(b"", b"").unwrap(),
                (vec![], vec![])
            );
            let (lower, upper) = codec.encode_comparable_range(b"", b"").unwrap();
            assert_eq!(
                codec.decode_comparable_bounds(&lower, &upper).unwrap(),
                (vec![], vec![])
            );
            assert!(codec.decode_comparable_bounds(&upper, b"").is_err());
            assert!(codec.decode_comparable_bounds(b"", &lower).is_err());
            assert_eq!(codec.decode_comparable_key(&wire_start).unwrap(), start);
            assert!(codec.decode_comparable_key(b"bad").is_err());
        }
    }
