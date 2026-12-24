    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};

    #[test]
    fn wire_json_preserves_nested_integral_doubles_without_changing_checksums() {
        let input = r#"{"n":[2500,2500.0,1.5,-0.0,1e21]}"#;
        let wire = wire_text(input).unwrap();
        assert_eq!(wire, r#"{"n": [2500, 2500.0, 1.5, -0.0, 1e+21]}"#);
        assert_eq!(wire_text(&wire).unwrap(), wire);
        assert_eq!(
            checksum_from_text(input).unwrap(),
            r#"{"n": [2500, 2500, 1.5, -0, 1e+21]}"#
        );
    }

    #[test]
    fn real_tikv_json_preserves_nested_values_and_numeric_extremes() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/json-rows.json")).unwrap();
        let table = crate::codec::Table::from_value(&fixture["table_info"], "test", "json_fixture")
            .unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let raw = STANDARD.decode(row["row"].as_str().unwrap()).unwrap();
            let cells = crate::codec::decode_row(&raw).unwrap();
            for (i, col) in table.columns.iter().enumerate().skip(1) {
                let expected = row["json"][i - 1].as_str().unwrap();
                if expected == "NULL" {
                    assert!(cells.get(&col.id).copied().flatten().is_none());
                    continue;
                }
                let raw = cells[&col.id].unwrap();
                let (text, _) = decode(raw).unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&text).unwrap(),
                    serde_json::from_str::<Value>(expected).unwrap()
                );
                for end in 0..raw.len() {
                    assert!(decode(&raw[..end]).is_err());
                }
                let mut trailing = raw.to_vec();
                trailing.push(0);
                assert!(decode(&trailing).is_err());
            }
            let sql = table
                .decode(&raw, vec![Some(row["handle"].as_str().unwrap().into())])
                .unwrap();
            if row["handle"] == "1" {
                assert_eq!(sql, ["1", "NULL", "NULL"]);
            }
        }
        assert!(table
            .create_sql(0)
            .unwrap()
            .contains("json NULL DEFAULT (json_object("));
        for number in [f64::MAX, f64::from_bits(1), -0.0, 1.0] {
            let mut raw = vec![11];
            raw.extend_from_slice(&number.to_le_bytes());
            let (text, _) = decode(&raw).unwrap();
            assert_eq!(text.parse::<f64>().unwrap().to_bits(), number.to_bits());
        }
    }

    #[test]
    fn snapshot_retains_integral_double_unsigned_and_rejects_opaque() {
        assert_eq!(
            snapshot_sql("-0", &["DOUBLE".into()]).unwrap(),
            with_values(sql("-0.0").unwrap(), &[("$".into(), "-0e0".into())])
        );
        let mut number = vec![11];
        number.extend_from_slice(&1.25e-200f64.to_le_bytes());
        assert_eq!(
            binary_sql(&number).unwrap(),
            snapshot_sql("1.25e-200", &["DOUBLE".into()]).unwrap()
        );
        assert!(binary_sql(&number).unwrap().ends_with(",1.25e-200)"));
        let mut raw = vec![10];
        raw.extend_from_slice(&7u64.to_le_bytes());
        let snapshot = snapshot_sql("7", &["UNSIGNED INTEGER".into()]).unwrap();
        assert_eq!(binary_sql(&raw).unwrap(), snapshot);
        assert!(snapshot.contains("CAST(7 AS UNSIGNED)"));
        assert!(snapshot_sql("\"base64:type15:VQ==\"", &["STRING".into()]).is_ok());
        for kind in ["BLOB", "BIT", "OPAQUE"] {
            assert!(snapshot_sql("\"v\"", &[kind.into()])
                .unwrap_err()
                .is::<Fatal>());
        }
        assert!(binary_sql(&[13, 0]).unwrap_err().is::<Fatal>());
    }

    #[test]
    fn native_temporal_json_projects_to_strings_and_retains_source_proof_types() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/json-temporal-native.json"))
                .unwrap();
        for sample in fixture.as_array().unwrap() {
            let raw = STANDARD.decode(sample["binary"].as_str().unwrap()).unwrap();
            let text = sample["text"].as_str().unwrap();
            let kinds: Vec<String> = serde_json::from_value(sample["kinds"].clone()).unwrap();
            assert_eq!(checksum_text(&raw).unwrap(), text, "{}", sample["name"]);
            assert_eq!(
                serde_json::from_str::<Value>(&binary_text(&raw).unwrap()).unwrap(),
                serde_json::from_str::<Value>(&snapshot_text(text, &kinds).unwrap()).unwrap(),
                "{}",
                sample["name"]
            );
            assert_eq!(
                decode(&raw).unwrap().1,
                snapshot_parts(text, &kinds, false).unwrap().1
            );
            assert_eq!(scalar_paths(text).unwrap().len(), kinds.len());
            if matches!(sample["kind"].as_str(), Some("DATE" | "DATETIME" | "TIME")) {
                assert_eq!(snapshot_sql(text, &kinds).unwrap(), sql(text).unwrap());
                assert!(source_sql(text, &kinds).unwrap().contains("JSON_SET("));
                assert_eq!(projected_kind(kinds[0].as_str()), "STRING");
            }
            for end in 0..raw.len() {
                assert!(binary_sql(&raw[..end]).is_err(), "{}:{end}", sample["name"]);
            }
            let mut trailing = raw;
            trailing.push(0);
            assert!(binary_sql(&trailing).is_err());
        }
        for kind in ["STRING", "INTEGER", "UNSIGNED INTEGER", "DOUBLE", "BLOB"] {
            assert_eq!(projected_kind(kind), kind);
        }
        for raw in [
            [&[17][..], &1i64.to_le_bytes(), &6u32.to_le_bytes()].concat(),
            [&[17][..], &0i64.to_le_bytes(), &7u32.to_le_bytes()].concat(),
            [&[17][..], &i64::MAX.to_le_bytes(), &6u32.to_le_bytes()].concat(),
        ] {
            assert!(binary_sql(&raw).is_err());
        }
    }

    #[test]
    fn json_checks_offsets_literals_varints_and_recursion() {
        for raw in [
            vec![],
            vec![4, 3],
            vec![12, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2],
            vec![3, 1, 0, 0, 0, 13, 0, 0, 0, 3, 0, 0, 0, 0],
            vec![1, 255, 255, 255, 255, 8, 0, 0, 0],
        ] {
            assert!(decode(&raw).is_err());
        }
        let mut raw = vec![12, 0];
        for _ in 0..99 {
            let mut next = vec![3, 1, 0, 0, 0];
            next.extend_from_slice(&(12u32 + raw.len() as u32).to_le_bytes());
            next.push(raw[0]);
            next.extend_from_slice(&13u32.to_le_bytes());
            next.extend_from_slice(&raw[1..]);
            raw = next;
        }
        assert!(decode(&raw).is_ok());
        let mut next = vec![3, 1, 0, 0, 0];
        next.extend_from_slice(&(12u32 + raw.len() as u32).to_le_bytes());
        next.push(raw[0]);
        next.extend_from_slice(&13u32.to_le_bytes());
        next.extend_from_slice(&raw[1..]);
        assert!(decode(&next).is_err());
    }
