use super::*;
use serde_json::Value;
fn cases() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-sql-utilities-cases.json"
    ))
    .unwrap()
}
#[test]
fn pinned_original_split_queries() {
    let fixture = cases();
    let cases = fixture["split_queries"].as_array().unwrap();
    assert_eq!(cases.len(), 13);
    for case in cases {
        let result = crate::sql_ast::split_queries(case["query"].as_str().unwrap());
        assert_eq!(
            result.is_err(),
            case["expected_error"].as_bool().unwrap(),
            "{}",
            case["name"]
        );
        if let Ok(statements) = result {
            if case["expected"].is_null() {
                assert!(statements.is_empty());
            } else {
                assert_eq!(
                    serde_json::to_value(statements).unwrap(),
                    case["expected"],
                    "{}",
                    case["name"]
                );
            }
        }
    }
}
#[test]
fn pinned_original_table_schemas() {
    let fixture = cases();
    let cases = fixture["table_schemas"].as_array().unwrap();
    assert_eq!(cases.len(), 4);
    for case in cases {
        let actual = if case["nil_ast"] == true {
            crate::sql_ast::table_schemas(None)
        } else {
            let statements = sqlparser::parser::Parser::parse_sql(
                &sqlparser::dialect::MySqlDialect {},
                case["query"].as_str().unwrap(),
            )
            .unwrap();
            assert_eq!(statements.len(), 1);
            crate::sql_ast::table_schemas(statements.first())
        };
        if case["expected"].is_null() {
            assert!(actual.is_empty());
        } else {
            assert_eq!(
                serde_json::to_value(actual).unwrap(),
                case["expected"],
                "{}",
                case["name"]
            );
        }
    }
}
#[test]
fn source_ddl_restore_keeps_quoted_defaults_and_callable_function_names() {
    let query = "CREATE TABLE test (c VARCHAR(100) DEFAULT 'a''b;c')";
    let restored = source_query(&serde_json::json!({"query":query,"type":3})).unwrap();
    assert_eq!(
        restored,
        "CREATE TABLE `test` (`c` VARCHAR(100) DEFAULT _UTF8MB4'a''b;c')"
    );
    let query = "CREATE TABLE test (c VARCHAR(100) DEFAULT (CONCAT('a''b', 'c;d')))";
    let restored = source_query(&serde_json::json!({"query":query,"type":3})).unwrap();
    assert!(
        restored.contains("CONCAT(_UTF8MB4'a''b', _UTF8MB4'c;d')"),
        "{restored}"
    );
    let parsed =
        sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::MySqlDialect {}, &restored)
            .unwrap();
    assert_eq!(parsed.len(), 1);
}
