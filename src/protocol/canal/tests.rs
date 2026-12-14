    use super::*;
    fn table(columns: Vec<Value>) -> Table {
        let mut fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/decimal-rows.json")).unwrap();
        let schema = &mut fixture["table_info"];
        let mut cols = vec![schema["cols"][0].clone()];
        for (i, mut column) in columns.into_iter().enumerate() {
            column["id"] = json!(i + 2);
            column["state"] = json!(5);
            cols.push(column);
        }
        schema["cols"] = json!(cols);
        Table::from_value(schema, "test", "canal").unwrap()
    }
    fn col(name: &str, tp: u64, flag: u64, length: i64, scale: i64) -> Value {
        json!({"name":{"O":name},"type":{"Tp":tp,"Flag":flag,"Flen":length,"Decimal":scale,"Charset":"binary","Elems":["a","b"]}})
    }
    fn decode(message: Message) -> Value {
        assert!(message.key.is_empty());
        serde_json::from_slice(&message.value).unwrap()
    }
    #[test]
    fn binary_latin1_and_text_are_lossless_with_numeric_values_as_strings() {
        let table = table(vec![
            col("b", 252, 128, 0, 0),
            col("v", 253, 128, 20, 0),
            col("txt", 251, 0, 0, 0),
            col("f", 4, 0, 12, -1),
            col("j", 245, 0, 0, 0),
        ]);
        let bytes: Vec<u8> = (0..=255).collect();
        let values = vec![
            json!(1),
            json!(STANDARD.encode(&bytes)),
            json!("\\xff\\x00"),
            json!(STANDARD.encode("中文")),
            json!(0.1),
            json!("{\"double\":1.0}"),
        ];
        let message = decode(
            row(
                &table,
                123 << 18,
                Some(&values),
                None,
                &Config::default(),
                10000,
            )
            .unwrap(),
        );
        assert_eq!(message["type"], "INSERT");
        assert_eq!(message["es"], 123);
        assert_eq!(message["pkNames"], json!(["id"]));
        assert!(message.get("_tidb").is_none());
        assert_eq!(
            message["data"][0]["b"]
                .as_str()
                .unwrap()
                .chars()
                .map(|c| c as u8)
                .collect::<Vec<_>>(),
            bytes
        );
        assert_eq!(message["data"][0]["v"], "ÿ\0");
        assert_eq!(message["data"][0]["txt"], "中文");
        assert_eq!(message["data"][0]["f"], "0.1");
        assert_eq!(message["data"][0]["j"], "{\"double\": 1}");
        assert_eq!(message["sqlType"]["b"], 2004);
        assert_eq!(message["sqlType"]["txt"], 2005);
        assert_eq!(message["old"], Value::Null);
    }
    #[test]
    fn unsigned_jdbc_promotion_depends_on_value_and_null_keeps_declared_type() {
        for (tp, boundary, base, promoted) in [
            (1, i8::MAX as u64, -6, 5),
            (2, i16::MAX as u64, 5, 4),
            (3, i32::MAX as u64, 4, -5),
            (8, i64::MAX as u64, -5, 3),
        ] {
            let table = table(vec![col("u", tp, 32, 20, 0)]);
            for (value, expected) in [
                (json!(boundary), base),
                (json!(boundary + 1), promoted),
                (Value::Null, base),
            ] {
                let message = decode(
                    row(
                        &table,
                        1,
                        Some(&[json!(1), value]),
                        None,
                        &Config::default(),
                        10000,
                    )
                    .unwrap(),
                );
                assert_eq!(message["sqlType"]["u"], expected, "tp={tp}");
            }
        }
    }
    #[test]
    fn primary_names_follow_schema_order_and_implicit_unique_is_empty() {
        let mut table = table(vec![col("second", 8, 0, 20, 0)]);
        table.columns[1].flag |= 2;
        table.keys = vec![(1, None), (0, None)];
        let message = decode(
            row(
                &table,
                1,
                Some(&[json!(1), json!(2)]),
                None,
                &Config::default(),
                10000,
            )
            .unwrap(),
        );
        assert_eq!(message["pkNames"], json!(["id", "second"]));
        table.primary = false;
        table.integer = false;
        table.keys = vec![(0, None)];
        for col in &mut table.columns {
            col.flag &= !2;
        }
        let message = decode(
            row(
                &table,
                1,
                Some(&[json!(1), json!(2)]),
                None,
                &Config::default(),
                10000,
            )
            .unwrap(),
        );
        assert_eq!(message["pkNames"], json!([]));
    }
    #[test]
    fn update_old_columns_null_transitions_and_full_types_follow_options() {
        let mut e = col("e", 247, 0, 1, 0);
        e["type"]["Elems"] = json!(["a'b", "line\n\\end"]);
        let table = table(vec![
            col("d", 246, 0, 65, 30),
            col("tm", 11, 0, 17, 6),
            col("s", 253, 0, 20, 0),
            e,
        ]);
        let before = vec![
            json!(1),
            json!("1.000000000000000000000000000000"),
            json!("-12:34:56.123456"),
            Value::Null,
            json!(1),
        ];
        let mut after = before.clone();
        after[3] = json!("new");
        let mut config = Config {
            enable_tidb_extension: true,
            ..Config::default()
        };
        let full = decode(row(&table, 99, Some(&after), Some(&before), &config, 10000).unwrap());
        assert_eq!(full["old"][0].as_object().unwrap().len(), 5);
        assert_eq!(full["mysqlType"]["d"], "decimal");
        config.content_compatible = true;
        let changed = decode(row(&table, 99, Some(&after), Some(&before), &config, 10000).unwrap());
        assert_eq!(changed["old"], json!([{"s":null}]));
        assert_eq!(changed["_tidb"], json!({"commitTs":99}));
        assert_eq!(changed["mysqlType"]["id"], "bigint(20)");
        assert_eq!(changed["mysqlType"]["d"], "decimal(65,30)");
        assert_eq!(changed["mysqlType"]["tm"], "time(6)");
        assert_eq!(changed["mysqlType"]["e"], "enum('a''b','line\\n\\end')");
        let deleted = decode(row(&table, 100, None, Some(&after), &config, 10000).unwrap());
        assert_eq!(deleted["type"], "DELETE");
        assert_eq!(deleted["old"], Value::Null);
        assert_eq!(deleted["data"], changed["data"]);
    }
    #[test]
    fn ddl_mapping_extension_watermarks_and_oversized_rows_are_explicit() {
        let mut config = Config::default();
        assert!(resolved(100, &config, 1000).unwrap().is_none());
        config.enable_tidb_extension = true;
        let watermark = decode(resolved(100, &config, 1000).unwrap().unwrap());
        assert_eq!(watermark["type"], "TIDB_WATERMARK");
        assert_eq!(watermark["_tidb"], json!({"watermarkTs":100}));
        for (kind, name) in [
            (1, "QUERY"),
            (3, "CREATE"),
            (4, "ERASE"),
            (5, "ALTER"),
            (7, "CINDEX"),
            (8, "DINDEX"),
            (11, "TRUNCATE"),
            (47, "RENAME"),
            (72, "ALTER"),
        ] {
            let value = decode(ddl("db", "t", 100, kind, "query", &config, 1000).unwrap());
            assert_eq!(value["type"], name);
            assert_eq!(value["isDdl"], true);
        }
        let table = table(vec![col("txt", 253, 0, 1000, 0)]);
        let error = row(
            &table,
            1,
            Some(&[json!(1), json!("x".repeat(1000))]),
            None,
            &config,
            512,
        )
        .err()
        .unwrap();
        assert!(error
            .downcast_ref::<crate::large_message::TooLarge>()
            .is_some());
    }
