    use super::*;

    #[test]
    fn unsigned_record_order_and_sql_resume_boundary_remain_independent() {
        let (prefix, end) = range(112);
        let mut keys = [0u64, i64::MAX as u64, 1 << 63, u64::MAX]
            .into_iter()
            .map(|value| {
                let mut key = prefix.clone();
                key.extend_from_slice(&(value ^ (1 << 63)).to_be_bytes());
                (value, key)
            })
            .collect::<Vec<_>>();
        keys.sort_by(|a, b| a.1.cmp(&b.1));
        assert_eq!(
            keys.iter().map(|(value, _)| *value).collect::<Vec<_>>(),
            [1 << 63, u64::MAX, 0, i64::MAX as u64]
        );
        let mut next = keys[1].1.clone();
        next.push(0);
        let cursor = Cursor {
            partition: 0,
            key: Some(u64::MAX.to_string()),
            table_wide: false,
            record_next: Some(encode_hex(&next)),
        };
        let encoded = serde_json::to_string(&cursor).unwrap();
        let resumed = Cursor::decode(Some(&encoded)).unwrap();
        assert_eq!(resumed.start(&prefix, &end).unwrap(), next);
        assert_eq!(resumed.key.as_deref(), Some("18446744073709551615"));
        assert!(Cursor::is_record_cursor(Some(&encoded)).unwrap());
        assert!(!Cursor::is_record_cursor(Some("18446744073709551615")).unwrap());
        let legacy = Cursor::decode(Some(r#"{"partition":2,"key":"[\"X'4D'\",\"12\"]"}"#)).unwrap();
        assert_eq!(legacy.partition, 2);
        assert_eq!(legacy.key.as_deref(), Some(r#"["X'4D'","12"]"#));
        assert!(legacy.record_next.is_none());
    }

    #[test]
    fn only_table_wide_sql_boundaries_survive_partition_changes_and_restarts() {
        for last in ["42", r#"["X'4D'","12"]"#] {
            let mut cursor = Cursor::decode(Some(last)).unwrap();
            for (partition, id) in [(1, 112), (2, 113)] {
                let saved = serde_json::to_string(&cursor).unwrap();
                cursor = Cursor::decode(Some(&saved)).unwrap();
                cursor.advance_partition(id);
                assert_eq!(cursor.partition, partition);
                assert_eq!(cursor.key.as_deref(), Some(last));
                let (prefix, end) = range(id);
                assert_eq!(cursor.start(&prefix, &end).unwrap(), prefix);
            }
        }
        let mut local = Cursor::decode(Some(r#"{"partition":1,"key":"42"}"#)).unwrap();
        local.advance_partition(113);
        assert_eq!(local.partition, 2);
        assert_eq!(local.key, None);
    }

    #[test]
    fn resume_rejects_foreign_physical_ranges_and_broken_opaque_keys() {
        let (prefix, end) = range(112);
        for next in [
            encode_hex(&range(111).0),
            encode_hex(&range(113).0),
            "0".into(),
            "zz".into(),
            format!("{}+0", encode_hex(&prefix)),
            "é".into(),
        ] {
            let cursor = Cursor {
                record_next: Some(next),
                ..Default::default()
            };
            assert!(cursor.start(&prefix, &end).is_err());
        }
        for next in [&prefix, &end] {
            let cursor = Cursor {
                record_next: Some(encode_hex(next)),
                ..Default::default()
            };
            assert_eq!(cursor.start(&prefix, &end).unwrap(), *next);
        }
    }

    #[test]
    fn nonclustered_unique_rows_filter_by_their_actual_hidden_handle() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let input = fixture["catalog"]["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["label"] == "delete-unique-None")
            .unwrap();
        let table = Table::from_value(&input["table_info"], "source", "items").unwrap();
        assert!(!table.integer && !table.common && !table.keyless());
        let mut key = range(table.id).0;
        key.extend_from_slice(&(((-1i64) as u64) ^ (1 << 63)).to_be_bytes());
        assert_eq!(
            source(&table, &key, &[], " PARTITION(`p'中`)").unwrap(),
            "`source`.`items` PARTITION(`p'中`) WHERE _tidb_rowid=-1"
        );
    }
