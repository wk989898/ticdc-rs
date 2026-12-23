    #[test]
    fn native_unique_key_split_decisions_for_v1_v2_and_restored_handles() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("../../../tests/fixtures/row-plan-native.json")).unwrap();
        fn bytes(s: &str) -> Vec<u8> {
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        assert_eq!(cases.len(), 260);
        for case in cases {
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let row = crate::cdcpb::event::Row {
                op_type: 1,
                key: bytes(case["key"].as_str().unwrap()),
                old_value: bytes(case["old"].as_str().unwrap()),
                value: bytes(case["new"].as_str().unwrap()),
                ..Default::default()
            };
            let actual = table.unique_changed(&row);
            if case.get("error").is_some() {
                assert!(
                    actual.is_err(),
                    "{}: native={:?}, Rust={actual:?}",
                    case["name"],
                    case["error"]
                );
            } else {
                assert_eq!(
                    actual.unwrap_or_else(|e| panic!("{}: {e:#}", case["name"])),
                    case["changed"].as_bool().unwrap(),
                    "{}",
                    case["name"]
                );
            }
        }
    }
    #[test]
    fn byte_literals_match_formatter_for_every_byte_and_empty_values() {
        let data = (0..=255).collect::<Vec<u8>>();
        assert_eq!(super::hex_literal(&[]), "X''");
        let expected = format!(
            "X'{}'",
            data.iter().map(|b| format!("{b:02x}")).collect::<String>()
        );
        assert_eq!(super::hex_literal(&data), expected);
    }
    use super::*;
    #[test]
    fn native_v1_and_v2_rows_have_identical_sql_keys_and_wire_values() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/row-format-native.json")).unwrap();
        fn bytes(value: &Value) -> Vec<u8> {
            let s = value.as_str().unwrap();
            (0..s.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
                .collect()
        }
        for case in fixture["cases"].as_array().unwrap() {
            let table = Table::from_value(&case["table_info"], "test", "items").unwrap();
            let old = bytes(&case["v1_hex"]);
            let new = bytes(&case["v2_hex"]);
            if case["name"] != "mixed_large_column_ids" {
                for end in 1..old.len() {
                    assert!(
                        legacy_row(&old[..end]).is_err(),
                        "{} prefix {}",
                        case["name"],
                        end
                    );
                }
            }

            let mut key = table.prefix.clone();
            key.extend_from_slice(&(123u64 ^ (1 << 63)).to_be_bytes());
            assert_eq!(
                table.stored_values(&key, &old).unwrap(),
                table.stored_values(&key, &new).unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                table.key_values(&key, &old).unwrap(),
                table.key_values(&key, &new).unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                table.wire_values(&key, &old).unwrap(),
                table.wire_values(&key, &new).unwrap(),
                "{}",
                case["name"]
            );
            assert_eq!(
                crate::integrity::verify(&table, &key, &old, false).unwrap(),
                None
            );
        }
        assert!(legacy_row(&[0]).unwrap().is_empty());
    }
    #[test]
    fn memcomparable_has_terminal_group_even_for_exact_multiple() {
        assert_eq!(comparable(b""), [0, 0, 0, 0, 0, 0, 0, 0, 247]);
        assert_eq!(
            comparable(b"12345678"),
            [b"12345678".as_slice(), &[255], &[0; 8], &[247]].concat()
        );
        assert!(comparable(b"abcdefgh") < comparable(b"abcdefghi"));
    }

    #[test]
    fn small_and_large_rows_preserve_empty_and_null() {
        // col 2=-1, col 3=empty string, col 4=NULL.
        let small = [128, 0, 2, 0, 1, 0, 2, 3, 4, 1, 0, 1, 0, 255];
        let decoded = decode_row(&small).unwrap();
        assert_eq!(decoded[&2], Some([255].as_slice()));
        assert_eq!(decoded[&3], Some([].as_slice()));
        assert_eq!(decoded[&4], None);
        let mut large = vec![128, 1, 1, 0, 1, 0];
        large.extend_from_slice(&300u32.to_le_bytes());
        large.extend_from_slice(&301u32.to_le_bytes());
        large.extend_from_slice(&3u32.to_le_bytes());
        large.extend_from_slice(b"abc");
        let decoded = decode_row(&large).unwrap();
        assert_eq!(decoded[&300], Some(b"abc".as_slice()));
        assert_eq!(decoded[&301], None);
    }

    #[test]
    fn invalid_rows_return_errors_instead_of_panicking() {
        let valid = [128, 0, 1, 0, 0, 0, 2, 1, 0, 42];
        for end in 0..valid.len() {
            assert!(decode_row(&valid[..end]).is_err());
        }
        assert!(decode_row(&[128, 0, 1, 0, 0, 0, 2, 255, 255]).is_err());
        assert!(decode_row(&[127, 0, 0, 0, 0, 0]).is_err());
        assert_eq!(quote("a`b"), "`a``b`");
    }

    #[test]
    fn decodes_real_tikv_fixture_with_omitted_null_column() {
        // Captured from TiDB v8.5.8 /mvcc/key/test/items/101: b=NULL is omitted.
        let raw = [
            128, 0, 3, 0, 0, 0, 2, 3, 4, 7, 0, 15, 0, 23, 0, b'r', b'e', b'g', b'i', b'o', b'n',
            b'3', 0, 0, 0, 0, 0, 0, 0, 128, 191, 224, 0, 0, 0, 0, 0, 0,
        ];
        let columns = [(1, 8, 2), (2, 15, 0), (3, 8, 0), (4, 5, 0), (5, 252, 0)]
            .into_iter()
            .map(|(id, tp, flag)| Column {
                id,
                tp,
                flag,
                name: format!("col{id}"),
                meta: Value::Null,
            })
            .collect();
        let table = Table {
            id: 1,
            update_timestamp: 0,
            db: String::new(),
            name: String::new(),
            qualified: String::new(),
            target: None,
            target_fk_info: None,
            columns,
            keys: vec![(0, None)],
            primary: true,
            integer: true,
            common: false,
            unique_schema: Default::default(),
            sql_info: Default::default(),
            fingerprint: String::new(),
            force_replicate: false,
            deferred_validation: false,
            filtered_data: false,
            prefix: Vec::new(),
            physical: vec![1],
            partition: None,
            global_unique: false,
            virtual_unique: false,
            audit: Vec::new(),
        };
        assert_eq!(
            table.decode(&raw, vec![Some("101".into())]).unwrap(),
            [
                "101",
                "X'726567696f6e33'",
                "-9223372036854775808",
                "5e-1",
                "NULL"
            ]
        );
    }

    #[test]
    fn original_default_survives_alter_default_and_schema_serialization() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["cols"][2]["default"] = Value::from(99);
        let next = Table::from_value(&schema, "test", "items").unwrap();
        let saved: Value = serde_json::from_str(&next.fingerprint).unwrap();
        let restored = Table::from_value(&saved, "test", "items").unwrap();
        // Old records with no stored added column retain its ORIGINAL default 7.
        let row = [128, 0, 1, 0, 0, 0, 2, 1, 0, b'x'];
        assert_eq!(
            restored.decode(&row, vec![Some("1".into())]).unwrap(),
            ["1", "X'78'", "7"]
        );
    }

    #[test]
    fn internal_job_meta_accepts_v1_and_v2_and_rejects_truncation() {
        let legacy = [8, 4, 8, 0, 8, 10, 2, 4, b'{', b'}'];
        let modern = [128, 0, 1, 0, 0, 0, 5, 2, 0, b'{', b'}'];
        assert_eq!(job_meta(&legacy, 5).unwrap(), b"{}");
        assert_eq!(job_meta(&modern, 5).unwrap(), b"{}");
        for end in 0..legacy.len() {
            assert!(job_meta(&legacy[..end], 5).is_err());
        }
    }

    #[test]
    fn bit_original_defaults_preserve_non_utf8_bytes_and_create_syntax() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["cols"][2]["type"]["Tp"] = Value::from(16);
        schema["cols"][2]["type"]["Flen"] = Value::from(8);
        schema["cols"][2]["origin_default"] = Value::from("�");
        schema["cols"][2]["origin_default_bit"] = Value::from("/w==");
        schema["cols"][2]["default"] = Value::from("�");
        schema["cols"][2]["default_bit"] = Value::from("/w==");
        schema["cols"][1]["default"] = Value::from("a'b\\c");
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let raw = [128, 0, 1, 0, 0, 0, 2, 1, 0, b'x'];
        assert_eq!(
            table.decode(&raw, vec![Some("1".into())]).unwrap()[2],
            "255"
        );
        let sql = table.create_sql(0).unwrap();
        assert!(sql.contains("bit(8) NOT NULL DEFAULT 255"));
        assert!(sql.contains("DEFAULT 'a''b\\\\c'"));
        assert!(table
            .create_sql(1 << 20)
            .unwrap()
            .contains("DEFAULT 'a''b\\c'"));
    }

    #[test]
    fn floating_sql_literals_round_trip_extremes_without_decimal_coercion() {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["cols"][1]["type"]["Tp"] = Value::from(5);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        for value in [
            f64::MIN_POSITIVE,
            f64::MAX,
            -1e-200,
            f64::from(f32::MAX),
            f64::from(f32::from_bits(1)),
            -0.0,
        ] {
            let bits = value.to_bits();
            let comparable = if bits & (1 << 63) == 0 {
                bits | (1 << 63)
            } else {
                !bits
            };
            let mut row = vec![128, 0, 1, 0, 0, 0, 2, 8, 0];
            row.extend_from_slice(&comparable.to_be_bytes());
            let literal = table.decode(&row, vec![Some("1".into())]).unwrap()[1].clone();
            assert!(
                literal.contains('e'),
                "SQL must treat {literal} as floating point, not DECIMAL"
            );
            assert_eq!(literal.parse::<f64>().unwrap().to_bits(), value.to_bits());
        }
    }

    #[test]
    fn real_decimal_rows_preserve_65_digits_and_original_default() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/decimal-rows.json")).unwrap();
        let table = Table::from_value(&fixture["table_info"], "test", "decimal_fixture").unwrap();
        let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let table = Table::from_value(&saved, "test", "decimal_fixture").unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
            let actual = table
                .decode(&raw, vec![Some(row["handle"].as_str().unwrap().into())])
                .unwrap();
            let expected: Vec<_> = row["sql"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(actual, expected);
            for bytes in decode_row(&raw).unwrap().values().flatten() {
                for end in 0..bytes.len() {
                    assert!(decimal(&bytes[..end]).is_err());
                }
                let mut trailing = bytes.to_vec();
                trailing.push(0);
                assert!(decimal(&trailing).is_err());
            }
        }
        let sql = table.create_sql(0).unwrap();
        assert!(sql.contains("`a` decimal(65,30) NULL"));
        assert!(sql.contains("`u` decimal(65,30) UNSIGNED NULL"));
        assert!(sql.contains("`whole` decimal(65,0) NULL"));
        assert!(sql.contains(
            "DEFAULT 98765432109876543210987654321098765.987654321098765432109876543210"
        ));
    }

    #[test]
    fn decimal_rejects_invalid_groups_specs_and_sql_literals() {
        for raw in [
            vec![0, 0, 128],
            vec![66, 0, 128],
            vec![1, 2, 128],
            vec![32, 31, 128],
            vec![1, 0, 138],
            vec![1, 0, 117],
            vec![9, 0, 255, 255, 255, 255],
        ] {
            assert!(decimal(&raw).is_err(), "{raw:?}");
        }
        assert_eq!(decimal(&[1, 0, 127]).unwrap(), "0"); // Negative zero.
        for text in [
            "",
            "-",
            ".1",
            "1.2.3",
            "NaN",
            "1e30",
            "1; SELECT 1",
            "1'",
            " 1",
        ] {
            assert!(decimal_literal(text).is_err(), "{text}");
        }
        for text in [
            "0",
            "-0.0001",
            "99999999999999999999999999999999999.999999999999999999999999999999",
        ] {
            assert_eq!(decimal_literal(text).unwrap(), text);
        }
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/decimal-rows.json")).unwrap();
        for (precision, scale) in [(0, 0), (66, 0), (65, 31), (30, 31), (5, -1)] {
            let mut schema = fixture["table_info"].clone();
            schema["cols"][1]["type"]["Flen"] = Value::from(precision);
            schema["cols"][1]["type"]["Decimal"] = Value::from(scale);
            assert!(Table::from_value(&schema, "test", "decimal_fixture").is_err());
        }
    }

    #[test]
    fn real_temporal_rows_preserve_utc_microseconds_zero_dates_and_defaults() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json")).unwrap();
        let table = Table::from_value(&fixture["table_info"], "test", "temporal_fixture").unwrap();
        let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let table = Table::from_value(&saved, "test", "temporal_fixture").unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
            let actual = table
                .decode(&raw, vec![Some(row["handle"].as_str().unwrap().into())])
                .unwrap();
            let expected: Vec<_> = row["sql"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, v)| {
                    let text = v.as_str().unwrap();
                    if i == 0 || text == "NULL" {
                        text.to_string()
                    } else {
                        format!("'{text}'")
                    }
                })
                .collect();
            assert_eq!(actual, expected);
        }
        let sql = table.create_sql(0).unwrap();
        assert!(sql.contains("`ts` timestamp(6) NULL DEFAULT '2001-02-02 20:05:06.123456'"));
        assert!(sql.contains("DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"));
        assert!(sql.contains("`dt3` datetime(3) NULL"));
    }

    #[test]
    fn temporal_rejects_invalid_packed_values_and_literals() {
        for (raw, tp, fsp) in [
            (vec![], 7, 6),
            (vec![0; 3], 12, 6),
            (vec![0xff; 8], 7, 6),
            (1i64.to_le_bytes().to_vec(), 11, 6),
            (i64::MIN.to_le_bytes().to_vec(), 11, 6),
            (vec![0], 12, 7),
            ((63u64 << 24).to_le_bytes().to_vec(), 12, 6),
            ((1u64 << 24).to_le_bytes().to_vec(), 10, 0),
        ] {
            assert!(temporal(&raw, tp, fsp).is_err());
        }
        for text in [
            "",
            "NULL",
            "NOW()",
            "2000-01-01'; SELECT 1",
            "2024\\01\\01",
            "中",
        ] {
            assert!(temporal_literal(text).is_err());
        }
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json")).unwrap();
        let mut schema = fixture["table_info"].clone();
        schema["cols"][3]["version"] = Value::from(0);
        assert!(Table::from_value(&schema, "test", "temporal_fixture").is_err());
    }

    #[test]
    fn legacy_and_new_collation_handles_match_native_row_restoration() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/legacy-collation-handle-native.json"
        ))
        .unwrap();
        let decode = |hex: &Value| {
            hex.as_str()
                .unwrap()
                .as_bytes()
                .chunks_exact(2)
                .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                .collect::<Vec<_>>()
        };
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 32);
        for case in cases {
            let table = Table::from_value(&case["table_info"], "legacy", "t").unwrap();
            let key = decode(&case["key_hex"]);
            let raw = decode(&case["row_hex"]);
            let expected = case["expected"].as_array().unwrap();
            let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
            assert_eq!(
                values[0],
                hex_literal(expected[0].as_str().unwrap().as_bytes()),
                "{case}"
            );
            assert_eq!(values[1], expected[1].to_string(), "{case}");
            assert_eq!(table.stored_values(&key, &raw).unwrap(), values);
            assert_eq!(table.wire_values(&key, &raw).unwrap(), *expected, "{case}");
            assert_eq!(
                table.key_values(&key, &raw).unwrap(),
                table.key_literals(&values).unwrap()
            );
            assert!(
                table.key_values(&key, &[]).is_err(),
                "a key alone cannot prove a restored string value"
            );
        }
    }

    #[test]
    fn real_common_and_nonclustered_keys_restore_all_primary_values() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/common-handle-rows.json"))
                .unwrap();
        for fixture in fixture["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
            let table = Table::from_value(&saved, "test", name).unwrap();
            let layout = if table.common {
                "CLUSTERED"
            } else {
                "NONCLUSTERED"
            };
            assert!(table
                .create_sql(0)
                .unwrap()
                .contains(&format!("/*T![clustered_index] {layout} */")));
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                for ((actual, expected), col) in values
                    .iter()
                    .zip(row["sql"].as_array().unwrap())
                    .zip(&table.columns)
                {
                    let expected = expected.as_str().unwrap();
                    if matches!(col.tp, 4 | 5) {
                        assert_eq!(
                            actual.parse::<f64>().unwrap().to_bits(),
                            expected.parse::<f64>().unwrap().to_bits()
                        );
                    } else {
                        assert!(
                            actual.eq_ignore_ascii_case(expected),
                            "{name}: {actual} != {expected}"
                        );
                    }
                }
                assert_eq!(
                    table.key_values(&key, &raw).unwrap(),
                    table.key_literals(&values).unwrap()
                );
                assert_eq!(
                    table.cursor(&table.cursor_text(&values).unwrap()).unwrap(),
                    table.key_literals(&values).unwrap()
                );
                for end in 0..key.len() {
                    assert!(table.handle(&key[..end]).is_err());
                }
                let mut bad = key.clone();
                bad.push(1);
                assert!(table.handle(&bad).is_err());
                if name == "common_fixture" {
                    assert_eq!(table.key_names(), "`b`,`a`,`c`");
                    assert!(table.key_values(&key, &[]).is_err());
                    assert!(table
                        .predicate(&table.key_values(&key, &raw).unwrap())
                        .unwrap()
                        .contains("COLLATE `utf8mb4_general_ci`"));
                }
                if name == "prefix_fixture" {
                    assert_eq!(table.primary_sql(), "`k`(3)");
                    assert!(table.key_values(&key, &[]).is_err());
                }
            }
            assert!(table.cursor("[\"1; DROP TABLE t\"]").is_err());
        }
    }

    #[test]
    fn real_unique_keys_use_row_values_and_restore_omitted_original_defaults() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unique-key-rows.json")).unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
            let table = Table::from_value(&saved, "test", name).unwrap();
            assert!(!table.primary && !table.integer && !table.common);
            assert!(!table.create_sql(0).unwrap().contains("PRIMARY KEY"));
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                for (actual, expected) in values.iter().zip(row["sql"].as_array().unwrap()) {
                    assert!(actual.eq_ignore_ascii_case(expected.as_str().unwrap()));
                }
                let keys = table.key_literals(&values).unwrap();
                assert_eq!(table.key_values(&key, &raw).unwrap(), keys);
                assert_eq!(
                    table.cursor(&table.cursor_text(&values).unwrap()).unwrap(),
                    keys
                );
                assert!(table.key_values(&key, &[]).is_err());
                if name == "unique_default_fixture" {
                    assert!(!decode_row(&raw).unwrap().contains_key(&table.columns[1].id));
                    let mut schema = saved.clone();
                    schema["cols"][1]["default"] = Value::from(9);
                    let table = Table::from_value(&schema, "test", name).unwrap();
                    assert_eq!(table.key_values(&key, &raw).unwrap(), ["7"]);
                } else {
                    assert_eq!(table.key_names(), "`b`,`a`");
                    assert!(table
                        .create_sql(0)
                        .unwrap()
                        .contains("UNIQUE KEY `identity_key` (`b`,`a`(3))"));
                }
            }
        }
    }

    #[test]
    fn replication_keys_require_public_not_null_unique_and_prefer_primary() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/unique-key-rows.json")).unwrap();
        let schema = &fixtures["tables"][0]["table_info"];
        for field in ["state", "is_unique", "idx_cols", "nullable"] {
            let mut bad = schema.clone();
            match field {
                "state" => bad["index_info"][1]["state"] = Value::from(2),
                "is_unique" => bad["index_info"][1]["is_unique"] = Value::from(false),
                "idx_cols" => bad["index_info"][1]["idx_cols"] = serde_json::json!([]),
                _ => {
                    let flags = bad["cols"][0]["type"]["Flag"].as_u64().unwrap();
                    bad["cols"][0]["type"]["Flag"] = Value::from(flags & !1);
                }
            }
            assert!(
                Table::from_value(&bad, "test", "bad_key").is_err(),
                "{field}"
            );
        }
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        let flags = schema["cols"][1]["type"]["Flag"].as_u64().unwrap();
        schema["cols"][1]["type"]["Flag"] = Value::from(flags | 1);
        schema["index_info"] = serde_json::json!([{
            "idx_name":{"O":"unique_v"}, "is_unique":true,"state":5,
            "idx_cols":[{"name":schema["cols"][1]["name"],"length":-1}]
        }]);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        // Integer handles often have no PRIMARY index entry. A secondary
        // UNIQUE must not replace the actual integer PK as the snapshot key.
        assert!(table.primary && table.integer);
        assert_eq!(table.key_names(), "`id`");
    }

    #[test]
    fn generated_rows_write_only_base_columns_and_retain_snapshot_keys() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/generated-tables.json")).unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let name = fixture["name"].as_str().unwrap();
            let table = Table::from_value(&fixture["table_info"], "test", name).unwrap();
            let table = Table::from_value(
                &serde_json::from_str(&table.fingerprint).unwrap(),
                "test",
                name,
            )
            .unwrap();
            for col in table.columns.iter().filter(|c| c.generated()) {
                assert!(!table.replace_prefix().contains(&quote(&col.name)));
            }
            for row in fixture["rows"].as_array().unwrap() {
                let key = row["key"]
                    .as_str()
                    .unwrap()
                    .as_bytes()
                    .chunks_exact(2)
                    .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
                    .collect::<Vec<_>>();
                let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
                let values = table.decode(&raw, table.handle(&key).unwrap()).unwrap();
                let snapshot = row["sql"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .zip(&table.columns)
                    .map(|(value, col)| {
                        let value = value.as_str().unwrap();
                        if col.tp == 245 && value != "NULL" {
                            crate::json::sql(
                                &serde_json::from_str::<Value>(value).unwrap().to_string(),
                            )
                            .unwrap()
                        } else {
                            value.to_string()
                        }
                    })
                    .collect::<Vec<_>>();
                for ((col, actual), expected) in table.columns.iter().zip(&values).zip(&snapshot) {
                    if !col.generated() {
                        assert!(
                            actual.eq_ignore_ascii_case(expected),
                            "{name}: {actual} != {expected}"
                        );
                    }
                }
                assert!(table
                    .values_sql(&values)
                    .eq_ignore_ascii_case(&table.values_sql(&snapshot)));
                assert_eq!(
                    table
                        .cursor(&table.cursor_text(&snapshot).unwrap())
                        .unwrap(),
                    table.key_literals(&snapshot).unwrap()
                );
                if table.virtual_key() {
                    assert!(table.needs_old_value());
                    assert!(table.key_values(&key, &raw).is_err());
                } else {
                    assert_eq!(
                        table.key_values(&key, &raw).unwrap(),
                        table.key_literals(&snapshot).unwrap()
                    );
                }
            }
        }
    }

    #[test]
    fn generated_column_moves_do_not_modify_unchanged_base_dependencies() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/generated-tables.json")).unwrap();
        let schema = &fixtures["tables"][0]["table_info"];
        for order in [vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9], vec![1, 0, 2]] {
            let mut old = schema.clone();
            old["cols"] = Value::Array(order.iter().map(|i| schema["cols"][*i].clone()).collect());
            old["index_info"] = serde_json::json!([]);
            let before = Table::from_value(&old, "test", "items").unwrap();
            let mut next = old.clone();
            let columns = next["cols"].as_array_mut().unwrap();
            let position = columns.iter().position(|c| c["name"]["O"] == "g").unwrap();
            let g = columns.remove(position);
            columns.push(g);
            let after = Table::from_value(&next, "test", "items").unwrap();
            let query = before.alter_sql(&after, 0, &[]).unwrap();
            assert!(query.contains("CHANGE COLUMN `g`"));
            assert!(!query.contains("CHANGE COLUMN `n`"), "{query}");
            assert!(!query.contains("CHANGE COLUMN `id`"), "{query}");
        }
    }
    #[test]
    fn mixed_expression_unique_does_not_advertise_a_partial_wire_identity() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/expression-mixed-unique.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "mixed", true).unwrap();
        assert!(table.keyless());
        let s = table.columns.iter().position(|c| c.name == "s").unwrap();
        assert_eq!(table.wire_flags().unwrap()[s] & (2 | 16), 0);
        assert_ne!(table.wire_flags().unwrap()[s] & 32, 0);
    }

    #[test]
    fn row_diagnostics_match_actual_native_mounter_for_both_formats() {
        let samples: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/log-row-native.json")).unwrap();
        fn unhex(text: &str) -> Vec<u8> {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect()
        }
        for sample in samples.as_array().unwrap() {
            let table = Table::from_value(&sample["table_info"], "test", "items").unwrap();
            let key = unhex(sample["key_hex"].as_str().unwrap());
            let raw = unhex(sample["row_hex"].as_str().unwrap());
            let values = table.wire_values(&key, &raw).unwrap();
            assert_eq!(
                table.log_row(&values).unwrap(),
                sample["row"].as_str().unwrap(),
                "{} version {}",
                sample["name"],
                sample["version"]
            );
        }
    }

    #[test]
    fn original_enum_set_defaults_restore_numeric_datums_for_old_rows() {
        let mut schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/enum-set-original-defaults.json"
        ))
        .unwrap();
        let table = Table::from_value(&schema, "expr_probe", "defaults").unwrap();
        let raw = [128, 0, 0, 0, 0, 0];
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(1u64 ^ (1 << 63)).to_be_bytes());
        assert_eq!(table.stored_values(&key, &raw).unwrap(), ["1", "2", "3"]);
        assert_eq!(
            table.wire_values(&key, &raw).unwrap(),
            vec![Value::from(1), Value::from(2), Value::from(3)]
        );
        // DDL still uses the declared string default, independent of the
        // original default used for rows that predate ADD COLUMN.
        schema["cols"][1]["default"] = Value::from("a");
        schema["cols"][2]["default"] = Value::from("");
        let changed = Table::from_value(&schema, "expr_probe", "defaults").unwrap();
        assert_eq!(changed.stored_values(&key, &raw).unwrap(), ["1", "2", "3"]);
        assert!(changed.create_sql(0).unwrap().contains("DEFAULT 'a'"));
        schema["cols"][1]["origin_default"] = Value::from("");
        schema["cols"][2]["origin_default"] = Value::from("");
        let empty = Table::from_value(&schema, "expr_probe", "defaults").unwrap();
        assert_eq!(empty.stored_values(&key, &raw).unwrap(), ["1", "0", "0"]);
    }

    #[test]
    fn missing_fields_match_native_mounter_zero_values_and_explicit_nulls() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/missing-row-native.json"))
                .unwrap();
        let rows = fixture["cases"].as_array().unwrap();
        assert_eq!(rows.len(), 210);
        let unhex = |text: &str| {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect::<Vec<_>>()
        };
        let mut native_debug_panics = 0;
        for row in rows {
            let table = Table::from_value(&row["table_info"], "test", "items").unwrap();
            let key = unhex(row["key_hex"].as_str().unwrap());
            let raw = unhex(row["row_hex"].as_str().unwrap());
            let values = table.wire_values(&key, &raw).unwrap_or_else(|error| {
                panic!("{} version {}: {error:#}", row["name"], row["version"])
            });
            let columns = row["columns"].as_array().unwrap();
            assert_eq!(values.len(), columns.len());
            for ((value, native), column) in values.iter().zip(columns).zip(&table.columns) {
                if matches!(column.tp, 4 | 5) && !native["value"].is_null() {
                    assert_eq!(value.as_f64(), native["value"].as_f64(), "{row}");
                } else {
                    assert_eq!(
                        value, &native["value"],
                        "{} version {} column {}",
                        row["name"], row["version"], column.name
                    );
                }
            }
            if row["debug_renderer_panicked"] == true {
                assert!(table
                    .columns
                    .iter()
                    .any(|column| column.tp == 16 && column.flag & 1 != 0));
                native_debug_panics += 1;
            } else {
                assert_eq!(
                    table.log_row(&values).unwrap(),
                    row["row"].as_str().unwrap(),
                    "{row}"
                );
            }
            let checksum = table.checksum_values(&key, &raw).unwrap();
            for ((column, native), literal) in table.columns.iter().zip(columns).zip(checksum) {
                if column.tp == 245 {
                    assert_eq!(
                        literal,
                        if native["value"].is_null() {
                            "NULL"
                        } else {
                            "JSON"
                        }
                    );
                }
            }
            if row["name"] == "actual_drop_val_present" {
                let column = table
                    .columns
                    .iter()
                    .find(|column| column.name == "col0")
                    .unwrap();
                assert_eq!(column.default_literal(false).unwrap(), "NULL");
                assert!(!column.definition(0).unwrap().contains("DEFAULT"));
            }
        }
        assert_eq!(native_debug_panics, 2);
    }

    #[test]
    fn multi_valued_indexes_match_native_visibility_and_replication_identity() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/array-index-native.json"))
                .unwrap();
        for sample in fixtures.as_array().unwrap() {
            let schema = &sample["table_info"];
            let name = sample["name"].as_str().unwrap();
            let native = &sample["native"];
            assert_eq!(
                Table::from_value(schema, "array_probe", name).is_ok(),
                native["eligible"].as_bool().unwrap(),
                "{name}"
            );
            let table = Table::from_value_mode(schema, "array_probe", name, true).unwrap();
            assert_eq!(native["force_eligible"], true);
            let ids = table.columns.iter().map(|c| c.id).collect::<Vec<_>>();
            assert_eq!(serde_json::json!(ids), native["visible_ids"], "{name}");
            assert_eq!(serde_json::json!(ids), native["row_ids"], "{name}");
            let handles = table
                .columns
                .iter()
                .enumerate()
                .filter(|(i, _)| table.wire_flags().unwrap()[*i] & 2 != 0)
                .map(|(_, c)| c.id)
                .collect::<Vec<_>>();
            assert_eq!(serde_json::json!(handles), native["handle_ids"], "{name}");
            assert_eq!(crate::audit::ddl_fields(&table).unwrap().len(), ids.len());
            assert!(table.audit.is_empty());
            let create = table.create_sql(0).unwrap();
            assert!(create.contains(" array)"), "{create}");
            assert!(!create.contains("_V$_"), "{create}");
            assert_eq!(
                crate::expression::index_expressions(&create).unwrap(),
                crate::expression::index_expressions(
                    sample["tidb"]["show_create"].as_str().unwrap()
                )
                .unwrap(),
                "{name}"
            );
            let mut bad = schema.clone();
            let hidden = bad["cols"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|c| c["type"]["Array"] == true)
                .unwrap();
            hidden["hidden"] = Value::Bool(false);
            assert!(Table::from_value_mode(&bad, "array_probe", name, true).is_err());
        }
    }

    #[test]
    fn multi_valued_index_cast_types_and_json_paths_remain_distinct() {
        let parse = crate::expression::parse;
        let signed = parse("CAST(JSON_EXTRACT(doc,'$.items[*]') AS SIGNED ARRAY)").unwrap();
        for different in [
            "CAST(JSON_EXTRACT(doc,'$.items[*]') AS UNSIGNED ARRAY)",
            "CAST(JSON_EXTRACT(doc,'$.items[*]') AS CHAR(12) ARRAY)",
            "CAST(JSON_EXTRACT(doc,'$.items[*]') AS SIGNED)",
            "CAST(JSON_EXTRACT(doc,'$.other[*]') AS SIGNED ARRAY)",
        ] {
            assert_ne!(signed, parse(different).unwrap(), "{different}");
        }
    }

    #[test]
    fn expression_indexes_keep_internal_columns_out_of_rows_and_ddl_columns() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        let table = Table::from_value(&schema, "expr_probe", "t").unwrap();
        assert_eq!(
            table.columns.iter().map(|c| c.id).collect::<Vec<_>>(),
            [1, 2, 3, 7, 8]
        );
        assert_eq!(table.keys, [(0, None)]);
        let create = table.create_sql(0).unwrap();
        assert!(create.contains("UNIQUE KEY `ux` ((`n` + 1))"), "{create}");
        assert!(
            create.contains("KEY `mix` (`s`,(lower(`s`)),(`n` * 2))"),
            "{create}"
        );
        assert!(!create.contains("_V$_"), "{create}");
        let mut before = schema.clone();
        before["cols"]
            .as_array_mut()
            .unwrap()
            .retain(|c| c["hidden"] != true);
        before["index_info"] = serde_json::json!([]);
        let old = Table::from_value(&before, "expr_probe", "t").unwrap();
        let alter = old.alter_sql(&table, 0, &[]).unwrap();
        assert!(alter.contains("ADD UNIQUE KEY `ux`"));
        assert!(
            !alter.contains("COLUMN") && !alter.contains("_V$_"),
            "{alter}"
        );
        let restored: Value = serde_json::from_str(&table.fingerprint).unwrap();
        assert_eq!(restored["cols"], schema["cols"]);
    }

    #[test]
    fn nonnull_expression_unique_is_never_a_replication_identity() {
        let mut schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        schema["pk_is_handle"] = Value::Bool(false);
        schema["cols"].as_array_mut().unwrap().remove(0);
        assert!(Table::from_value(&schema, "expr_probe", "t").is_err());
        let table = Table::from_value_mode(&schema, "expr_probe", "t", true).unwrap();
        assert!(table.keyless());
        assert!(table
            .columns
            .iter()
            .enumerate()
            .all(|(i, _)| table.wire_flags().unwrap()[i] & 2 == 0));
        for field in ["generated_stored", "array", "expression", "unreferenced"] {
            let mut bad = schema.clone();
            match field {
                "generated_stored" => bad["cols"][2][field] = Value::Bool(true),
                "array" => bad["cols"][2]["type"]["Array"] = Value::Bool(true),
                "expression" => bad["cols"][2]["generated_expr_string"] = Value::from(""),
                _ => bad["index_info"] = serde_json::json!([]),
            }
            assert!(
                Table::from_value_mode(&bad, "expr_probe", "t", true).is_err(),
                "{field}"
            );
        }
    }

    #[test]
    fn forced_keyless_metadata_never_invents_a_handle_key() {
        let schema: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/force-keyless-schema.json"))
                .unwrap();
        assert!(Table::from_value(&schema, "test", "t").is_err());
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        assert!(table.keyless() && table.force_replicate && !table.primary);
        assert!(table.keys.is_empty());
        for index in 0..table.columns.len() {
            assert_eq!(table.wire_flags().unwrap()[index] & 2, 0);
        }
        let saved: Value = serde_json::from_str(&table.fingerprint).unwrap();
        assert!(Table::from_value(&saved, "test", "t").unwrap().keyless());
        let absent = Table::absent_mode("test", "t", true);
        let saved: Value = serde_json::from_str(&absent.fingerprint).unwrap();
        let restored = Table::from_value(&saved, "", "").unwrap();
        assert!(!restored.present() && restored.force_replicate);
        assert!(!Table::absent("test", "t")
            .fingerprint
            .contains("force_replicate"));
    }

    #[test]
    fn keyless_preimages_preserve_null_and_exact_string_json_types() {
        let schema: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/force-keyless-schema.json"))
                .unwrap();
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let sql = table
            .delete_sql(&[
                "NULL".into(),
                "X'41'".into(),
                crate::json::sql("[1.0]").unwrap(),
            ])
            .unwrap();
        assert!(sql.contains("`n` IS NULL"));
        assert!(sql.contains("BINARY `txt`=BINARY X'41'"));
        assert!(sql.contains("BINARY CAST(`j` AS CHAR CHARACTER SET utf8mb4)"));
        assert!(sql.ends_with(" LIMIT 1"));
        assert!(table.delete_sql(&[]).is_err());
        assert_eq!(table.key_names(), "_tidb_rowid");
        assert_eq!(
            table
                .key_tuple(&table.cursor("-9223372036854775808").unwrap())
                .unwrap(),
            "-9223372036854775808"
        );
        assert!(table.cursor("0 OR 1=1").is_err());
        assert!(table.cursor("9223372036854775808").is_err());
    }

    #[test]
    fn non_utf8_text_uses_utf8_input_without_changing_binary_payloads() {
        let schema: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/force-keyless-schema.json"))
                .unwrap();
        let mut table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let col = &mut table.columns[1];
        col.meta["type"]["Charset"] = Value::String("gbk".into());
        col.meta["type"]["Collate"] = Value::String("gbk_bin".into());
        let text = "X'e4b8ade59bbd'";
        assert_eq!(
            col.sql_literal(text),
            format!("CONVERT({text} USING utf8mb4)")
        );
        assert_eq!(
            col.key_literal(text).unwrap(),
            format!("CONVERT(CONVERT({text} USING utf8mb4) USING `gbk`) COLLATE `gbk_bin`")
        );
        let values = vec!["1".into(), text.into(), "NULL".into()];
        assert!(table
            .values_sql(&values)
            .contains("CONVERT(X'e4b8ade59bbd' USING utf8mb4)"));
        assert!(table.delete_sql(&values).unwrap().contains(
            "BINARY CONVERT(`txt` USING utf8mb4)=BINARY CONVERT(X'e4b8ade59bbd' USING utf8mb4)"
        ));
        for charset in ["binary", "utf8", "utf8mb3", "utf8mb4", ""] {
            assert_eq!(charset_literal(text, charset), text);
        }
        assert_eq!(charset_literal("NULL", "gbk"), "NULL");
        assert_eq!(
            charset_literal("X'c4e3'", "latin1"),
            "CONVERT(X'c4e3' USING utf8mb4)"
        );
    }

    #[test]
    fn generated_only_tables_keep_a_bounded_physical_row_identity() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/force-generated-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        assert!(table.keyless() && table.columns.iter().all(Column::generated));
        assert!(table.delete_sql(&[]).unwrap().ends_with(" WHERE 1 LIMIT 1"));
        assert_eq!(table.values_sql(&["NULL".into()]), "");
        assert!(table.replace_prefix().contains("() VALUES"));
        assert!(!table.create_sql(0).unwrap().contains("PRIMARY KEY"));
    }
