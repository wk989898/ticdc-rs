    use super::*;

    #[test]
    fn native_keys_keep_schema_offsets_all_indexes_and_both_row_images() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-causality-keys-native.json"
        ))
        .unwrap();
        assert!(cases.len() > 150);
        for case in cases {
            let table = Table::from_value(&case["table"], "test", "keys").unwrap();
            let keys = Keys::new(&table, case["dispatcher"].as_u64().unwrap()).unwrap();
            let literals = |name: &str| {
                case[name].as_array().map(|values| {
                    values
                        .iter()
                        .map(|v| v.as_str().unwrap().to_owned())
                        .collect::<Vec<_>>()
                })
            };
            let mut actual = Vec::new();
            if let Some(values) = literals("literals") {
                actual.extend(keys.image(&table, &values).unwrap());
            } else {
                for name in ["after", "before"] {
                    if let Some(values) = literals(name) {
                        actual.extend(keys.image(&table, &values).unwrap());
                    }
                }
            }
            let encode = |key: &[u8]| key.iter().map(|b| format!("{b:02x}")).collect::<String>();
            if let Some(expected) = case["key"].as_str() {
                assert_eq!(actual.len(), 1);
                assert_eq!(encode(&actual[0]), expected, "{case}");
                assert_eq!(hash(&actual[0]), case["hash"].as_u64().unwrap());
            } else {
                let expected = case["keys"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap().to_owned())
                    .collect::<Vec<_>>();
                assert_eq!(
                    actual.iter().map(|k| encode(k)).collect::<Vec<_>>(),
                    expected,
                    "{case}"
                );
                assert_eq!(
                    actual.iter().map(|k| hash(k)).collect::<Vec<_>>(),
                    case["hashes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_u64().unwrap())
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn non_exact_unique_keys_serialize_even_with_an_integer_primary_key() -> Result<()> {
        use serde_json::json;
        let mut schema = json!({"id":120,"pk_is_handle":true,"cols":[
            {"id":1,"state":5,"name":{"O":"id"},"type":{"Tp":3,"Flag":3}},
            {"id":2,"state":5,"name":{"O":"k"},"type":{"Tp":15,"Flag":5,
                "Charset":"utf8mb4","Collate":"utf8mb4_bin","Flen":16}}
        ],"index_info":[{"id":1,"is_unique":true,"state":5,
            "idx_cols":[{"name":{"O":"k"},"length":-1,"offset":1}]}]});
        let serialized = |schema: &serde_json::Value| -> Result<bool> {
            let table = Table::from_value(schema, "db", "t")?;
            Ok(Keys::new(&table, 120)?.serialize_table)
        };
        assert!(serialized(&schema)?);
        schema["cols"][1]["type"]["Collate"] = json!("utf8mb4_0900_bin");
        assert!(!serialized(&schema)?);
        schema["index_info"][0]["idx_cols"][0]["length"] = json!(3);
        assert!(serialized(&schema)?);
        schema["index_info"] = json!([]);
        assert!(!serialized(&schema)?);
        Ok(())
    }

    #[test]
    fn nullable_unique_transitions_keep_the_same_dependency_in_both_directions() -> Result<()> {
        use serde_json::json;
        let schema = json!({"id":120,"force_replicate":true,"cols":[
            {"id":1,"state":5,"name":{"O":"k"},"type":{"Tp":3,"Flag":4}},
            {"id":2,"state":5,"name":{"O":"v"},"type":{"Tp":3,"Flag":4}}
        ],"index_info":[
            {"id":1,"is_unique":true,"state":5,"idx_cols":[{"name":{"O":"k"},"length":-1,"offset":0}]},
            {"id":2,"is_unique":true,"state":5,"idx_cols":[{"name":{"O":"v"},"length":-1,"offset":1}]}
        ]});
        let table = Table::from_value(&schema, "db", "t")?;
        let keys = Keys::new(&table, 120)?;
        let null = vec![128, 0, 0, 0, 2, 0, 1, 2];
        let value = vec![128, 0, 1, 0, 1, 0, 1, 2, 1, 0, 3];
        let mut key = table.prefix.clone();
        key.extend_from_slice(&((1u64 << 63) + 1).to_be_bytes());
        let dependencies = |old_value, value| {
            keys.row(
                &table,
                &Row {
                    key: key.clone(),
                    op_type: 1,
                    old_value,
                    value,
                    ..Default::default()
                },
            )
        };
        let insert = dependencies(vec![], null.clone())?;
        assert_eq!(insert, dependencies(null.clone(), value.clone())?);
        assert_eq!(insert, dependencies(value, null)?);
        Ok(())
    }

    #[test]
    fn delete_and_reinsert_with_pad_space_share_a_dependency() -> Result<()> {
        use serde_json::json;
        let schema = json!({"id":120,"cols":[
            {"id":1,"state":5,"name":{"O":"k"},"type":{"Tp":15,"Flag":3,"Flen":16,
                "Charset":"utf8mb4","Collate":"utf8mb4_bin"}}
        ],"index_info":[{"id":1,"is_unique":true,"is_primary":true,"state":5,
            "idx_cols":[{"name":{"O":"k"},"length":-1,"offset":0}]}]});
        let table = Table::from_value(&schema, "db", "t")?;
        let keys = Keys::new(&table, 120)?;
        let row = |id: u64, op_type, old_value, value| {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&((1u64 << 63) + id).to_be_bytes());
            Row {
                key,
                op_type,
                old_value,
                value,
                ..Default::default()
            }
        };
        let delete = row(1, 2, vec![128, 0, 1, 0, 0, 0, 1, 1, 0, b'a'], vec![]);
        let insert = row(2, 1, vec![], vec![128, 0, 1, 0, 0, 0, 1, 2, 0, b'a', b' ']);
        assert!(!keys
            .row(&table, &delete)?
            .is_disjoint(&keys.row(&table, &insert)?));
        Ok(())
    }
