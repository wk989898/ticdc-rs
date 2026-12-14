    use super::*;
    #[test]
    fn wide_row_preserves_all_column_flags_and_large_before_after_values() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/sql-compaction-native.json"))
                .unwrap();
        let mut schema = fixture["table"].clone();
        let template = schema["cols"][2].clone();
        let mut cols = vec![schema["cols"][0].clone()];
        for i in 0..200 {
            let mut column = template.clone();
            let name = format!("c{i:03}");
            column["id"] = json!(i + 2);
            column["offset"] = json!(i + 1);
            column["name"] = json!({"O":name,"L":name});
            column["type"]["Tp"] = json!(15);
            column["type"]["Flag"] = json!(0);
            column["type"]["Flen"] = json!(256);
            column["type"]["Charset"] = json!("utf8mb4");
            column["type"]["Collate"] = json!("utf8mb4_bin");
            cols.push(column);
        }
        schema["cols"] = json!(cols);
        let table = Table::from_value(&schema, "wide", "rows").unwrap();
        let mut after = vec![json!(1)];
        after.extend((0..200).map(|_| json!("new".repeat(32))));
        after[1] = json!("new".repeat(30_000));
        let mut before = vec![json!(1)];
        before.extend((0..200).map(|_| json!("old".repeat(32))));
        before[1] = json!("old".repeat(30_000));
        let frame = Frame::row(&table, 42, None, Some(&after), Some(&before), None).unwrap();
        let value: Value = serde_json::from_slice(&frame.value).unwrap();
        for (image, values) in [("u", &after), ("p", &before)] {
            assert_eq!(value[image].as_object().unwrap().len(), 201);
            assert_eq!(value[image]["id"]["f"].as_u64().unwrap() & (2 | 8), 2 | 8);
            assert_eq!(value[image]["id"]["h"], true);
            assert_eq!(value[image]["id"]["v"], 1);
            for i in 0..200 {
                let column = &value[image][format!("c{i:03}")];
                assert_eq!(column["f"], 64);
                assert!(column.get("h").is_none());
                assert_eq!(column["v"], values[i + 1]);
            }
        }
    }
    #[test]
    fn checkpoint_framing_and_batch_limits_are_exact() {
        let packets = packets(vec![Frame::resolved(123).unwrap()], 1024, 16).unwrap();
        let p = &packets[0];
        assert_eq!(&p.key[..8], &1u64.to_be_bytes());
        assert_eq!(&p.value, &0u64.to_be_bytes());
        let len = u64::from_be_bytes(p.key[8..16].try_into().unwrap()) as usize;
        assert_eq!(len, p.key.len() - 16);
        assert_eq!(
            serde_json::from_slice::<Value>(&p.key[16..]).unwrap(),
            json!({"ts":123,"t":3})
        );
        let frames = (0..3)
            .map(|n| Frame::ddl("db", "t", n, 3, "CREATE TABLE t(id INT)").unwrap())
            .collect();
        assert_eq!(super::packets(frames, 1024, 1).unwrap().len(), 3);
        assert!(super::packets(
            vec![Frame::ddl("db", "t", 1, 3, &"x".repeat(1000)).unwrap()],
            256,
            1
        )
        .is_err());
    }
