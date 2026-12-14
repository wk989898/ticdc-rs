    use super::*;
    #[test]
    fn native_target_route_csv_names_and_old_rows_match_go_bytes() {
        use crate::mq::routing_tests::{fixture, table, values, TS};
        let fixture = fixture();
        let table = table(&fixture);
        let mut checked = 0;
        for case in fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["protocol"] == "csv")
        {
            let cfg = Config {
                include_commit_ts: true,
                output_old_value: case["output_old_value"].as_bool().unwrap(),
                ..Default::default()
            };
            let (after, before) = values(case["kind"].as_str().unwrap());
            let actual = cfg
                .row(&table, TS, after.as_deref(), before.as_deref(), "\n")
                .unwrap();
            assert_eq!(
                actual,
                STANDARD.decode(case["value"].as_str().unwrap()).unwrap()
            );
            checked += 1;
        }
        assert_eq!(checked, 6);
    }
    #[test]
    fn enum_values_after_hidden_index_columns_use_their_own_metadata() {
        let raw: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        let table = Table::from_value(&raw, "expr_probe", "t").unwrap();
        let values = vec![
            Value::from(1),
            Value::from(7),
            Value::from("AbC"),
            Value::from(2),
            Value::from("tail"),
        ];
        let row = Config::default()
            .row(&table, 1, Some(&values), None, "\n")
            .unwrap();
        assert!(String::from_utf8(row)
            .unwrap()
            .ends_with(",\"b\",\"tail\"\n"));
    }
    #[test]
    fn string_quoting_and_escape_mode_preserve_delimiters_and_null_literals() {
        let c = Config::default();
        assert_eq!(c.string("x,\"y\"\n\\N"), "\"x,\"\"y\"\"\n\\N\"");
        let mut c = Config {
            quote: String::new(),
            delimiter: "||".into(),
            ..Default::default()
        };
        c.validate().unwrap();
        assert_eq!(c.string("x||y\r\n\\N"), "x\\|\\|y\\r\\n\\\\N");
        c.null.clear();
        assert!(c.validate().is_err());
    }
