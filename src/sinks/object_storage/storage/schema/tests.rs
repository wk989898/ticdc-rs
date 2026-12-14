    use super::*;
    #[test]
    fn visible_metadata_keeps_its_type_after_internal_expression_columns() {
        let raw: Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/expression-index-table.json"
        ))
        .unwrap();
        let table = Table::from_value(&raw, "expr_probe", "t").unwrap();
        let schema = Schema::new(Some(&table), "expr_probe", "t", 1, 3, "", true).unwrap();
        assert_eq!(schema.total, 5);
        assert_eq!(schema.columns[3].name, "e");
        assert_eq!(schema.columns[3].tp, "ENUM");
        assert_eq!(schema.columns[3].elems, ["a", "b"]);
        assert_eq!(schema.columns[4].name, "tail");
        assert_eq!(schema.columns[4].precision.as_deref(), Some("30"));
    }
    #[test]
    fn checksum_matches_official_go_with_ordering_html_and_js_escaping() {
        let column = |name: &str, tp: &str| Column {
            id: None,
            name: name.into(),
            tp: tp.into(),
            default: Value::Null,
            precision: None,
            scale: None,
            nullable: None,
            pk: None,
            elems: Vec::new(),
        };
        let mut decimal = column("a", "DECIMAL");
        decimal.default = Value::from("<>&");
        decimal.precision = Some("65".into());
        decimal.scale = Some("30".into());
        let mut schema = Schema {
            table: "x".into(),
            schema: "d<&\u{2028}".into(),
            version: 1,
            table_version: 7,
            query: "CREATE TABLE x".into(),
            r#type: 3,
            columns: vec![column("b", "BLOB"), decimal],
            total: 2,
        };
        // Measured with v8.5.8 cloudstorage.SchemaFile.Checksum, not a Rust oracle.
        let expected = "d<&\u{2028}/x/meta/schema_7_3300379178.json";
        assert_eq!(schema.path().unwrap(), expected);
        schema.columns.reverse();
        schema.query = "ALTER TABLE x".into();
        schema.r#type = 5;
        schema.version = 999;
        assert_eq!(schema.path().unwrap(), expected);
    }
