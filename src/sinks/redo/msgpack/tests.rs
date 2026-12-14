    use super::*;
    #[test]
    fn preserves_go_interface_types_and_rejects_truncated_or_hostile_inputs() {
        let value = Value::map([(
            "values",
            Value::Array(vec![
                Value::UInt(u64::MAX),
                Value::Int(i64::MIN),
                Value::F32(0.1),
                Value::F64(5e-324),
                Value::Binary(vec![0, 255, 39, 92]),
                Value::Binary(vec![]),
                Value::String("中文".into()),
                Value::from_string_bytes(vec![0xff, 0x00, 0x80]),
                Value::Nil,
            ]),
        )]);
        let mut bytes = Vec::new();
        value.encode(&mut bytes).unwrap();
        assert_eq!(decode(&bytes).unwrap(), value);
        for end in 0..bytes.len() {
            assert!(decode(&bytes[..end]).is_err());
        }
        for raw in [
            &[0xdd, 255, 255, 255, 255][..],
            &[0xdb, 255, 255, 255, 255],
            &[0xc1],
            &[0xc0, 0xc0],
        ] {
            assert!(decode(raw).is_err());
        }
    }
