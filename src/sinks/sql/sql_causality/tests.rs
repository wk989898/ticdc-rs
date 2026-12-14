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
