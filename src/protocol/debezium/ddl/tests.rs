use super::*;

fn raw(names: &[(&str, u64)]) -> Value {
    json!({"cols": names.iter().map(|(name, tp)| json!({
        "name":{"O":name},"type":{"Tp":tp,"Decimal":-1,"Flen":-1},
        "default":null,"comment":""
    })).collect::<Vec<_>>()})
}

#[test]
fn original_get_columns() {
    let query = "CREATE TABLE test (id INT PRIMARY KEY, val1 datetime default current_timestamp, val2 time(2) default 0,  val3 timestamp(3) default now(), val4 YEAR(4) default 1970 comment 'first');";
    let original = raw(&[
        ("id", 3),
        ("val1", 12),
        ("val2", 11),
        ("val3", 7),
        ("val4", 13),
    ]);
    let parsed = parsed_columns(&original, query).unwrap();
    assert_eq!(parsed[1]["default"], "CURRENT_TIMESTAMP");
    assert_eq!(parsed[2]["type"]["Decimal"], 2);
    assert_eq!(parsed[2]["default"], "0");
    assert_eq!(parsed[3]["type"]["Decimal"], 3);
    assert_eq!(
        parsed[3]["default"], "CURRENT_TIMESTAMP",
        "original Go NOW default canonicalization"
    );
    assert_eq!(parsed[4]["type"]["Flen"], 4);
    assert_eq!(parsed[4]["default"], "1970");
    assert_eq!(parsed[4]["comment"], "");
}

#[test]
fn original_parse_columns_does_not_mutate_input() {
    let query = "CREATE TABLE test (id INT PRIMARY KEY, val1 time(2) default 0, val2 timestamp(3) default now());";
    let original = raw(&[("id", 3), ("val1", 11), ("val2", 7)]);
    let before = original.clone();
    let mut parsed = parsed_columns(&original, query).unwrap();
    assert!(!std::ptr::eq(&original["cols"][1], &parsed[1]));
    assert!(!std::ptr::eq(&original["cols"][2], &parsed[2]));
    assert_eq!(
        original["cols"][1]["type"]["Decimal"],
        before["cols"][1]["type"]["Decimal"]
    );
    assert_eq!(
        original["cols"][2]["type"]["Decimal"],
        before["cols"][2]["type"]["Decimal"]
    );
    assert!(original["cols"][1]["default"].is_null());
    assert!(original["cols"][2]["default"].is_null());
    assert_eq!(parsed[1]["type"]["Decimal"], 2);
    assert_eq!(parsed[1]["default"], "0");
    assert_eq!(parsed[2]["type"]["Decimal"], 3);
    assert_eq!(
        parsed[2]["default"], "CURRENT_TIMESTAMP",
        "original Go cloned NOW default canonicalization"
    );
    parsed[1]["type"]["Decimal"] = json!(6);
    assert_eq!(original, before);
}

#[test]
fn original_parse_columns_returns_cloned_on_parse_failure() {
    let original = raw(&[("val1", 11)]);
    let before = original.clone();
    let mut parsed = parsed_columns(&original, "CREATE TABLE test (").unwrap();
    assert_eq!(parsed.len(), 1);
    assert!(!std::ptr::eq(&original["cols"][0], &parsed[0]));
    assert_eq!(
        parsed[0]["type"]["Decimal"],
        before["cols"][0]["type"]["Decimal"]
    );
    assert_eq!(
        original["cols"][0]["type"]["Decimal"],
        before["cols"][0]["type"]["Decimal"]
    );
    parsed[0]["type"]["Decimal"] = json!(6);
    assert_eq!(original, before);
}

#[test]
fn temporal_aliases_are_canonicalized_without_changing_quoted_literals() {
    for expression in [
        "NOW()",
        "now(3)",
        "CURRENT_TIMESTAMP",
        "CURRENT_TIMESTAMP(6)",
        "LOCALTIME",
        "LOCALTIME(2)",
        "LOCALTIMESTAMP",
        "LOCALTIMESTAMP(6)",
    ] {
        let input = raw(&[("value", 7)]);
        let sql = format!("CREATE TABLE test (value TIMESTAMP(3) DEFAULT {expression})");
        let columns = parsed_columns(&input, &sql).unwrap();
        assert_eq!(columns[0]["default"], "CURRENT_TIMESTAMP", "{expression}");
        assert_eq!(columns[0]["type"]["Decimal"], 3);
    }
    let columns = parsed_columns(
        &raw(&[("value", 7)]),
        "CREATE TABLE test (value TIMESTAMP DEFAULT 'now(3)')",
    )
    .unwrap();
    assert_eq!(columns[0]["default"], "now(3)");
}
