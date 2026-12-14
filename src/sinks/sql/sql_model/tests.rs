use super::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
struct Native(Value);
impl Argument for Native {
    fn is_null(&self) -> bool {
        self.0["go_type"] == "<nil>"
    }
}
impl fmt::Display for Native {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0["value"] {
            Value::String(s) => f.write_str(s),
            Value::Null => f.write_str("<nil>"),
            value => write!(f, "{value}"),
        }
    }
}
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/sqlmodel-original-native.json"
    ))
    .unwrap()
}
fn values(native: &Value) -> Option<Vec<Native>> {
    native["items"]
        .as_array()
        .map(|v| v.iter().cloned().map(Native).collect())
}
fn info(value: &Value) -> Arc<TableInfo> {
    Arc::new(
        TableInfo::new(
            value["schema"].as_str().unwrap(),
            value["table"].as_str().unwrap(),
            value["table_info"].clone(),
        )
        .unwrap(),
    )
}
fn table_name(value: &Value) -> Arc<TableName> {
    Arc::new(serde_json::from_value(value.clone()).unwrap())
}
fn session(value: &Value) -> Option<Arc<Session>> {
    if value.is_null() {
        None
    } else if value["is_default"] == true {
        Some(Session::default_context())
    } else {
        Some(Arc::new(Session {
            time_zone: Some(value["time_zone"].as_str().unwrap().into()),
        }))
    }
}
fn row_from_input(data: &Value) -> RowChange<Native> {
    let expected = &data["result"];
    let source = table_name(&data["source_table"]);
    let target = if data["target_table"].is_null() {
        None
    } else if expected["same_table_pointer"] == true {
        Some(source.clone())
    } else {
        Some(table_name(&data["target_table"]))
    };
    let source_info = info(&data["source_info"]);
    let target_info = if data["target_info"].is_null() {
        None
    } else if expected["same_info_pointer"] == true {
        Some(source_info.clone())
    } else {
        Some(info(&data["target_info"]))
    };
    let context = session(&data["session"]);
    let row = RowChange::new(
        source,
        target,
        values(&data["pre_values"]),
        values(&data["post_values"]),
        source_info,
        target_info,
        context.clone(),
    )
    .unwrap();
    if let Some(context) = context {
        assert!(Arc::ptr_eq(&row.session, &context))
    }
    row
}
fn row_from_snapshot(data: &Value) -> RowChange<Native> {
    let input = json!({"source_table":data["source_table"],"target_table":data["target_table"],"source_info":data["source_info"],"target_info":data["target_info"],"session":data["session"],"pre_values":data["pre_values"],"post_values":data["post_values"],"result":data});
    let mut row = row_from_input(&input);
    if !data["where_handle"].is_null() {
        row.set_where_handle(Arc::new(Mutex::new(
            WhereHandle::from_native(&data["where_handle"]).unwrap(),
        )))
    }
    row
}
fn check_row(row: &RowChange<Native>, expected: &Value) {
    assert_eq!(
        serde_json::to_value(&*row.source).unwrap(),
        expected["source_table"]
    );
    assert_eq!(
        serde_json::to_value(&*row.target).unwrap(),
        expected["target_table"]
    );
    for (actual, original) in [
        (&row.source_info, &expected["source_info"]),
        (&row.target_info, &expected["target_info"]),
    ] {
        assert_eq!(actual.schema, original["schema"].as_str().unwrap());
        assert_eq!(actual.table, original["table"].as_str().unwrap());
        assert_eq!(actual.native, original["table_info"]);
        assert_eq!(
            actual.columns.as_slice(),
            original["columns"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(&[])
        );
        assert_eq!(
            actual.indices.as_slice(),
            original["indices"]
                .as_array()
                .map(Vec::as_slice)
                .unwrap_or(&[])
        )
    }
    assert_eq!(row.pre, values(&expected["pre_values"]));
    assert_eq!(row.post, values(&expected["post_values"]));
    assert_eq!(row.kind as u8, expected["type"].as_u64().unwrap() as u8);
    assert_eq!(
        row.approximate_data_size(),
        expected["approximate_data_size"].as_i64().unwrap()
    );
    assert_eq!(
        Arc::ptr_eq(&row.source, &row.target),
        expected["same_table_pointer"].as_bool().unwrap()
    );
    assert_eq!(
        Arc::ptr_eq(&row.source_info, &row.target_info),
        expected["same_info_pointer"].as_bool().unwrap()
    );
    assert_eq!(
        Arc::ptr_eq(&row.session, &Session::default_context()),
        expected["session"]["is_default"].as_bool().unwrap()
    );
    assert_eq!(
        row.session.time_zone.as_deref().unwrap_or_default(),
        expected["session"]["time_zone"].as_str().unwrap()
    );
    assert_eq!(
        row.where_handle
            .as_ref()
            .map(|h| h.lock().unwrap().native())
            .unwrap_or(Value::Null),
        expected["where_handle"]
    );
}
fn check_statement(statement: Statement<Native>, expected: &Value) {
    assert_eq!(statement.sql, expected["sql"].as_str().unwrap());
    assert_eq!(
        statement.args,
        values(&expected["args"]).unwrap_or_default()
    )
}

#[test]
fn original_where_handles_rewrite_and_mutating_index_selection() {
    let f = fixture();
    let mut count = [0; 7];
    let mut active = None;
    for record in f["records"].as_array().unwrap() {
        let d = &record["data"];
        match record["kind"].as_str().unwrap() {
            "where_handle" => {
                let actual = WhereHandle::new(&info(&d["source"]), &info(&d["target"])).unwrap();
                assert_eq!(actual.native(), d["result"]);
                count[0] += 1
            }
            "rewrite_index" => {
                let before = d["index"].clone();
                let source = info(&d["source"]);
                let actual = rewrite_cols_offset(Some(&before), Some(&source)).unwrap();
                assert_eq!(actual.unwrap_or(Value::Null), d["result"]);
                assert_eq!(before, d["after"]);
                count[1] += 1
            }
            "all_not_null" => {
                assert_eq!(
                    all_cols_not_null(&d["index"], d["columns"].as_array().unwrap()).unwrap(),
                    d["result"].as_bool().unwrap()
                );
                count[2] += 1
            }
            "choose_index" => {
                let handle =
                    active.get_or_insert_with(|| WhereHandle::from_native(&d["before"]).unwrap());
                assert_eq!(handle.native(), d["before"]);
                let selected = handle.choose(&values(&d["values"]).unwrap()).unwrap();
                assert_eq!(selected.unwrap_or(Value::Null), d["result"]);
                assert_eq!(handle.native(), d["after"]);
                count[3] += 1
            }
            "values_holder" => {
                assert_eq!(
                    values_holder(d["count"].as_u64().unwrap() as usize),
                    d["result"].as_str().unwrap()
                );
                count[4] += 1
            }
            "generated_columns" => {
                let actual = generated_columns(d["columns"].as_array().unwrap());
                assert_eq!(
                    actual,
                    d["result"].as_object().unwrap().keys().cloned().collect()
                );
                count[5] += 1
            }
            "target_id" => {
                assert_eq!(
                    row_from_snapshot(&d["row"]).target.qualified(),
                    d["result"].as_str().unwrap()
                );
                count[6] += 1
            }
            _ => {}
        }
    }
    assert_eq!(count, [6, 3, 4, 3, 3, 1, 1]);
}

#[test]
fn original_constructors_preserve_complete_metadata_defaults_and_values() {
    let f = fixture();
    let (mut constructed, mut calculated, mut rejected) = (0, 0, 0);
    for record in f["records"].as_array().unwrap() {
        let d = &record["data"];
        match record["kind"].as_str().unwrap() {
            "new_row" => {
                let mut row = row_from_input(d);
                check_row(&row, &d["result"]);
                assert_eq!(
                    row.row_values(),
                    if row.kind == ChangeType::Delete {
                        row.pre.as_deref()
                    } else {
                        row.post.as_deref()
                    }
                );
                row.set_approximate_data_size(987);
                assert_eq!(row.approximate_data_size(), 987);
                constructed += 1
            }
            "calculate_type" => {
                let before = &d["before"];
                let pre = values(&before["pre_values"]);
                let post = values(&before["post_values"]);
                let actual = calculate_type(pre.as_deref(), post.as_deref());
                if d["panicked"] == true {
                    assert_eq!(
                        actual.unwrap_err().to_string(),
                        d["panic"]["value"].as_str().unwrap()
                    );
                    rejected += 1
                } else {
                    assert_eq!(
                        actual.unwrap() as u8,
                        d["after"]["type"].as_u64().unwrap() as u8
                    )
                }
                calculated += 1
            }
            _ => {}
        }
    }
    assert_eq!((constructed, calculated, rejected), (55, 4, 1));
}

#[test]
fn original_single_row_sql_replays_owned_rows_and_cached_where_handles() {
    let f = fixture();
    let mut rows = BTreeMap::new();
    let (mut passed, mut rejected, mut lazy) = (0, 0, 0);
    for record in f["records"].as_array().unwrap() {
        let d = &record["data"];
        let test = record["test"].as_str().unwrap();
        match record["kind"].as_str().unwrap() {
            "new_row" => {
                rows.insert(
                    (
                        test.to_owned(),
                        d["result"]["identity"].as_str().unwrap().to_owned(),
                    ),
                    row_from_input(d),
                );
            }
            "row_sql" | "lazy_where" => {
                let key = (
                    test.to_owned(),
                    d["before"]["identity"].as_str().unwrap().to_owned(),
                );
                let row = rows.get_mut(&key).unwrap();
                check_row(row, &d["before"]);
                if record["kind"] == "lazy_where" {
                    row.lazy_init_where_handle().unwrap();
                    check_row(row, &d["after"]);
                    let cache = row.where_handle.clone().unwrap();
                    row.lazy_init_where_handle().unwrap();
                    assert!(Arc::ptr_eq(&cache, row.where_handle.as_ref().unwrap()));
                    lazy += 1;
                    continue;
                }
                let result =
                    row.gen_sql(DmlType::try_from(d["dml_type"].as_u64().unwrap()).unwrap());
                if d["panicked"] == true {
                    assert_eq!(
                        result.unwrap_err().to_string(),
                        d["panic"]["value"].as_str().unwrap()
                    );
                    rejected += 1
                } else {
                    check_statement(result.unwrap(), &d["result"]);
                    passed += 1
                }
                check_row(row, &d["after"]);
            }
            _ => {}
        }
    }
    assert_eq!((passed, rejected, lazy), (26, 2, 1));
}

#[test]
fn original_multi_row_sql_preserves_target_names_null_fallback_and_typed_argument_order() {
    let f = fixture();
    let (mut updates, mut deletes, mut inserts) = (0, 0, 0);
    for record in f["records"].as_array().unwrap() {
        if !matches!(
            record["kind"].as_str(),
            Some("multi_sql" | "dynamic_multi_sql")
        ) {
            continue;
        }
        let d = &record["data"];
        let mut rows = d["before"]
            .as_array()
            .unwrap()
            .iter()
            .map(row_from_snapshot)
            .collect::<Vec<_>>();
        let entry = d["entry"].as_str().unwrap().rsplit('.').next().unwrap();
        let strategy = Strategy::from_native(d["where_clause"].as_str().unwrap_or_default());
        let statement = match entry {
            "GenUpdateSQL" => {
                updates += 1;
                update(strategy, &mut rows)
            }
            "genUpdateSQLV1" => {
                updates += 1;
                update(Strategy::V1, &mut rows)
            }
            "genUpdateSQLV2" => {
                updates += 1;
                update(Strategy::V2, &mut rows)
            }
            "GenDeleteSQL" => {
                deletes += 1;
                delete(strategy, &mut rows)
            }
            "genDeleteSQLV1" => {
                deletes += 1;
                delete(Strategy::V1, &mut rows)
            }
            "genDeleteSQLV2" => {
                deletes += 1;
                delete(Strategy::V2, &mut rows)
            }
            "GenInsertSQL" => {
                inserts += 1;
                insert(
                    DmlType::try_from(d["dml_type"].as_u64().unwrap()).unwrap(),
                    &rows,
                )
            }
            other => panic!("unknown original entry {other}"),
        }
        .unwrap();
        check_statement(statement, &d["result"]);
        for (row, expected) in rows.iter().zip(d["after"].as_array().unwrap()) {
            check_row(row, expected)
        }
    }
    assert_eq!(updates + deletes + inserts, 16);
    assert_eq!(updates, 8);
    assert_eq!(deletes, 4);
    assert_eq!(inserts, 4);
}

#[test]
fn rendering_binds_values_without_consuming_question_marks_in_identifiers() {
    let f = fixture();
    let first = f["records"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["kind"] == "new_row")
        .unwrap();
    let mut row = row_from_input(&first["data"]);
    let mut target = (*row.target).clone();
    target.target_table = "t?`x".into();
    row.target = Arc::new(target);
    let statement = row.gen_sql(DmlType::Insert).unwrap();
    let mut seen = Vec::new();
    let rendered = statement
        .render(|v| {
            seen.push(v.clone());
            Ok("BOUND".into())
        })
        .unwrap();
    assert!(rendered.contains("`t?``x`"));
    assert_eq!(seen, statement.args);
    assert!(!rendered.contains("VALUES (?,"));
}
