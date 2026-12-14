    #[test]
    fn partial_index_predicates_preserve_binding_literals_and_visibility_options() {
        let ddl = "CREATE TABLE t (id INT, v VARCHAR(30), KEY a(v) INVISIBLE WHERE (id>100), KEY b((LOWER(v))) WHERE v<>'INVISIBLE') ENGINE=InnoDB";
        let predicates = super::index_predicates(ddl).unwrap();
        assert_eq!(predicates.len(), 2);
        assert_eq!(predicates["a"], super::parse("id>100").unwrap());
        assert_eq!(predicates["b"], super::parse("v<>'INVISIBLE'").unwrap());
        assert_ne!(predicates["b"], super::parse("v<>'invisible'").unwrap());
    }

    use super::*;
    #[test]
    fn real_char_casts_keep_charset_length_and_binary_semantics() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/char-cast-tables.json")).unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let schema = &fixture["table_info"];
            for ddl in ["show_create", "mysql_show_create"] {
                let ddl = fixture[ddl].as_str().unwrap();
                let generated = generated_columns(ddl).unwrap();
                let indexes = index_expressions(ddl).unwrap();
                for col in schema["cols"].as_array().unwrap().iter().filter(|c| {
                    c["generated_expr_string"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty())
                }) {
                    let expr = parse(col["generated_expr_string"].as_str().unwrap()).unwrap();
                    if col["hidden"] == true {
                        assert_eq!(
                            indexes[&("fx".into(), 1)],
                            expr,
                            "{} {ddl}",
                            fixture["name"]
                        );
                    } else {
                        assert_eq!(generated["g"].0, expr, "{} {ddl}", fixture["name"]);
                    }
                }
            }
        }
        let implicit = parse("CAST(s AS CHAR(30))").unwrap();
        assert_eq!(
            parse("CAST(s AS CHAR)").unwrap(),
            parse("CAST(s AS CHAR CHARSET utf8mb4)").unwrap()
        );
        assert_eq!(
            parse("CAST(s AS CHAR(8) CHARSET utf8) COLLATE utf8_bin").unwrap(),
            parse("CAST(s AS CHAR(8) CHARSET utf8mb3) COLLATE utf8mb3_bin").unwrap()
        );
        assert_eq!(
            implicit,
            parse("CONVERT(`s`,CHARACTER(30) CHARACTER SET utf8mb4)").unwrap()
        );
        for different in [
            "CAST(s AS CHAR(31))",
            "CAST(s AS CHAR(30) CHARSET latin1)",
            "CAST(s AS BINARY(30))",
            "CAST(s AS CHAR(30) CHARSET utf8)",
        ] {
            assert_ne!(implicit, parse(different).unwrap(), "{different}");
        }
        assert_ne!(
            parse("CAST(s AS CHAR(8) CHARSET latin1) COLLATE latin1_bin").unwrap(),
            parse("CAST(s AS CHAR(8) CHARSET latin1) COLLATE latin1_swedish_ci").unwrap()
        );
    }

    #[test]
    fn nested_casts_and_charset_keywords_inside_values_keep_their_binding() {
        let sql="CAST(CONCAT(`CHARSET`, ':charset latin1 cast(x as char(1))', CAST(s AS CHAR(7) CHARSET latin1)) AS CHAR(30) CHARSET utf8mb4)";
        let equivalent="CONVERT(CONCAT(`charset`, ':charset latin1 cast(x as char(1))',CONVERT(s,CHAR(7) CHARACTER SET latin1)),CHAR(30) CHARACTER SET utf8mb4)";
        assert_eq!(parse(sql).unwrap(), parse(equivalent).unwrap());
        let swapped="CONVERT(CONCAT(`charset`, ':charset latin1 cast(x as char(1))',CONVERT(s,CHAR(7) CHARACTER SET utf8mb4)),CHAR(30) CHARACTER SET latin1)";
        assert_ne!(parse(sql).unwrap(), parse(swapped).unwrap());
        for bad in [
            "CAST(s AS CHAR(8) CHARSET)",
            "CAST(s AS CHAR(8) CHARSET latin1) +",
            "CAST(s AS CHAR(8) CHARSET latin1 extra)",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
    #[test]
    fn rendered_char_comparisons_keep_binary_collation_and_quoted_values() {
        let sql = r#"CAST(CONCAT(s,'quo\'te\\path') AS CHAR(30) CHARSET latin1)='A'"#;
        let rendered = render_generated(sql, 0).unwrap();
        let expected = r#"(CAST(CONCAT(s,'quo\'te\\path') AS CHAR(30) CHARSET latin1) COLLATE latin1_bin)='A'"#;
        assert_eq!(parse(&rendered).unwrap(), parse(expected).unwrap());
        assert!(has_char_cast("CAST(s AS CHAR(30)) +").is_err());
        assert!(!has_char_cast("CAST(s AS BINARY(30))").unwrap());
        let raw = serde_json::json!({"generated_expr_string":"CAST(s AS CHAR(30) CHARSET latin1)","type":{"Flen":30,"Charset":"latin1","Collate":"latin1_bin"}});
        let rendered = render_index(&raw, 0).unwrap();
        assert_eq!(parse(&rendered).unwrap(),parse("CAST(CAST(s AS CHAR(30) CHARSET latin1) AS CHAR(30) CHARSET latin1) COLLATE latin1_bin").unwrap());
        assert!(!rendered.contains("USING"));
        assert_eq!(
            parse("(CAST(s AS CHAR(30) CHARSET latin1) COLLATE latin1_bin)=_utf8mb4'A'").unwrap(),
            parse("(CAST(s AS CHAR(30) CHARSET latin1) COLLATE latin1_bin)=_latin1'A'").unwrap()
        );
        assert_ne!(
            parse("CHARSET(_utf8mb4'A')").unwrap(),
            parse("CHARSET(_latin1'A')").unwrap()
        );
        assert_ne!(
            parse("(s COLLATE latin1_bin)=_utf8mb4'é'").unwrap(),
            parse("(s COLLATE latin1_bin)=_latin1'é'").unwrap()
        );
    }
    #[test]
    fn functional_indexes_compare_real_tidb_and_mysql_sql_with_json_literals() {
        for raw in [
            include_str!("../../../tests/fixtures/expression-index-table.json"),
            include_str!("../../../tests/fixtures/expression-index-json.json"),
        ] {
            let schema: serde_json::Value = serde_json::from_str(raw).unwrap();
            for field in ["_show_create", "_mysql_show_create"] {
                let Some(ddl) = schema[field].as_str() else {
                    continue;
                };
                let expressions = index_expressions(ddl).unwrap();
                for index in schema["index_info"].as_array().unwrap() {
                    for (i, key) in index["idx_cols"].as_array().unwrap().iter().enumerate() {
                        let col = crate::codec::index_column(&schema, key).unwrap();
                        if col["hidden"] == true {
                            assert_eq!(
                                expressions[&(
                                    index["idx_name"]["L"].as_str().unwrap().into(),
                                    i as u64 + 1
                                )],
                                parse(col["generated_expr_string"].as_str().unwrap()).unwrap()
                            );
                        }
                    }
                }
            }
        }
    }
    #[test]
    fn real_generated_definitions_match_tidb_and_mysql_without_losing_binding() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/generated-tables.json")).unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            for field in ["show_create", "mysql_show_create"] {
                let Some(ddl) = fixture[field].as_str() else {
                    continue;
                };
                let actual = generated_columns(ddl).unwrap();
                for col in fixture["table_info"]["cols"].as_array().unwrap() {
                    let expression = col["generated_expr_string"].as_str().unwrap();
                    if expression.is_empty() {
                        continue;
                    }
                    let name = col["name"]["L"].as_str().unwrap();
                    let (expr, stored) = actual.get(name).unwrap();
                    assert_eq!(
                        *expr,
                        parse(expression).unwrap(),
                        "{} {field} {name}",
                        fixture["name"]
                    );
                    assert_eq!(*stored, col["generated_stored"] == true);
                }
            }
        }
        assert_eq!(parse("(n+1)*2").unwrap(), parse("((`N`+1)*2)").unwrap());
        assert_ne!(parse("(n+1)*2").unwrap(), parse("n+1*2").unwrap());
        assert_ne!(parse("`n+1`").unwrap(), parse("n+1").unwrap());
        assert_ne!(
            parse("concat(s,'A B')").unwrap(),
            parse("concat(s,'ab')").unwrap()
        );
        assert!(parse("n+1; SELECT 1").is_err());
    }
