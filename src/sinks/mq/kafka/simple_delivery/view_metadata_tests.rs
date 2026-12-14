    use super::*;

    #[test]
    fn native_view_metadata_and_nil_events_match_go_simple_json() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/mq-view-metadata-native.json"
        ))
        .unwrap();
        let previous = &fixture["cases"][0]["table_info"];
        let mut checked = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "simple-json")
        {
            assert!(case["encode_error"].is_null() && case["encode_panic"].is_null());
            assert_eq!(case["omitted"], false);
            let db = case["source_schema"].as_str().unwrap();
            let name = case["source_table"].as_str().unwrap();
            let target = (
                case["target_schema"].as_str().unwrap().to_owned(),
                case["target_table"].as_str().unwrap().to_owned(),
            );
            let metadata = crate::mq::DdlMetadata {
                info: &case["table_info"],
                previous_info: Some(previous),
                header: None,
                previous: None,
                target_header: Some(&target),
                target_previous: None,
            };
            let table = simple_view_metadata(db, name, metadata).unwrap();
            if case["kind"] == "create-info" {
                let table = table.as_ref().unwrap();
                assert_eq!((&table.db, &table.name), (&db.to_owned(), &name.to_owned()));
                assert_eq!(table.id, case["table_info"]["id"].as_i64().unwrap());
                assert!(table.keyless());
                assert!(table.physical.is_empty() && table.prefix.is_empty());
                assert!(
                    Table::from_value_mode(&case["table_info"], db, name, true).is_err(),
                    "TypeUnspecified remains invalid for a physical Source row table"
                );
                assert_eq!(
                    (table.target_db(), table.target_name()),
                    (target.0.as_str(), target.1.as_str())
                );
            } else {
                assert!(
                    table.is_none(),
                    "prior metadata is not a current view schema"
                );
            }
            let message = crate::simple::ddl(
                case["ddl_type"].as_u64().unwrap(),
                case["query"].as_str().unwrap(),
                case["commit_ts"].as_u64().unwrap(),
                table.as_ref(),
                None,
                &Default::default(),
                1_000_000,
                case["expected"]["buildTs"].as_i64().unwrap(),
            )
            .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&message.value).unwrap(),
                case["expected"],
                "{case}"
            );
            checked += 1;
        }
        assert_eq!(checked, 12);
    }
