    use super::*;

    #[test]
    fn native_mysql_metadata_preserves_all_27_schemas_and_24_type_codes() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/canal-schema-native.json"
        ))
        .unwrap();
        let mut types = BTreeSet::new();
        for case in &cases {
            let mysql_types = serde_json::from_value(case["mysql_types"].clone()).unwrap();
            let keys = serde_json::from_value(case["primary_keys"].clone()).unwrap();
            let actual = build(
                case["id"].as_i64().unwrap(),
                case["schema"].as_str().unwrap(),
                case["table"].as_str().unwrap(),
                &mysql_types,
                &keys,
            )
            .unwrap();
            assert_eq!(actual.native, case["native"], "{}", case["root"]);
            assert_eq!(
                actual.fields.len(),
                actual.native["cols"].as_array().unwrap().len()
            );
            for field in actual.fields {
                types.insert(field.tp);
            }
        }
        assert_eq!(cases.len(), 27);
        assert_eq!(types.len(), 24);
        println!("CANAL_NATIVE_SCHEMAS 27 schemas;24 MySQL type codes");
    }
