    use super::*;
    use crate::codec::Table;

    #[test]
    fn native_handle_selection_and_schema_primary_keys_follow_distinct_rules() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/mq-identity-native.json"))
                .unwrap();
        let cases = fixture["handles"].as_array().unwrap();
        assert_eq!(cases.len(), 8);
        for case in cases {
            let table = Table::from_value(&case["table_info"], "keys", "items").unwrap();
            let ids = table
                .keys
                .iter()
                .map(|(position, _)| table.columns[*position].id)
                .collect::<Vec<_>>();
            assert_eq!(
                serde_json::json!(ids),
                case["handle_ids"],
                "{}",
                case["name"]
            );
            assert_eq!(
                serde_json::json!(schema_primary_keys(&case["table_info"])),
                case["schema_primary_names"],
                "{}",
                case["name"]
            );
            if case["name"] == "prefix_unique_retains_prefix" {
                assert_eq!(table.keys[0].1, Some(3));
            }
            let packet = crate::simple::ddl(
                0,
                "",
                470232271403876354,
                Some(&table),
                None,
                &Default::default(),
                1_000_000,
                0,
            )
            .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&packet.value).unwrap(),
                case["simple_schema"],
                "{}",
                case["name"]
            );
        }
    }
