//! Exercise the catalog planner before selecting broker checkpoint topics.
use super::*;

fn info(name: &str, id: i64) -> Value {
    json!({"id":id,"name":{"O":name,"L":name},"pk_is_handle":true,"cols":[{
        "id":1,"name":{"O":"id","L":"id"},"state":5,
        "type":{"Tp":3,"Flag":4099,"Charset":"binary"}
    }]})
}

fn catalog() -> Catalog {
    let mut catalog = Catalog {
        catalog_version: 1,
        filter: Spec {
            rules: vec![
                "cp_src.*".into(),
                "cp_other.*".into(),
                "!cp_src.gone".into(),
            ],
            case_sensitive: true,
        },
        table_route: Default::default(),
        force_replicate: false,
        next_key: 1,
        tables: Vec::new(),
        views: Vec::new(),
    };
    for (db, name, id) in [
        ("cp_src", "old", 11),
        ("cp_src", "keep", 12),
        ("cp_other", "s", 13),
    ] {
        catalog
            .add(&Table::from_value(&info(name, id), db, name).unwrap())
            .unwrap();
    }
    catalog
}

fn projected(before: &Catalog, job: &Value) -> (Catalog, Catalog) {
    let mut prepared = before.clone();
    let changes = plan_source(&mut prepared, &before.filter.compile().unwrap(), job, 100).unwrap();
    let after = prepared.after_changes(&changes).unwrap();
    (prepared, after)
}

fn boundary(before: &Catalog, after: &Catalog, dropped_schema: Option<&str>) -> Vec<String> {
    let before = before.tables().unwrap();
    let after = after.tables().unwrap();
    let names = crate::mq::checkpoint::after_ddl(
        &before.iter().collect::<Vec<_>>(),
        &after.iter().collect::<Vec<_>>(),
        dropped_schema,
    );
    names
        .into_iter()
        .map(|(db, name)| format!("{db}.{name}"))
        .collect()
}

fn rename(name: &str) -> Value {
    json!({"type":14,"table_id":11,"schema_name":"cp_src","query":format!("RENAME TABLE cp_src.old TO cp_src.{name}"),
        "binlog":{"TableInfo":info(name,11)}})
}

#[test]
fn selected_rename_boundary_contains_both_names_and_unrelated_live_tables() {
    let before = catalog();
    let (prepared, after) = projected(&before, &rename("new"));
    // Planning retains the old schema until delivery. Using that snapshot for
    // the boundary marker was the real Kafka regression.
    assert_eq!(
        boundary(&before, &prepared, None),
        ["cp_src.old", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(
        boundary(&before, &after, None),
        ["cp_src.old", "cp_src.new", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(after.tables[0].key, before.tables[0].key);
    let restored: Catalog = serde_json::from_value(serde_json::to_value(&after).unwrap()).unwrap();
    assert_eq!(
        boundary(&after, &restored, None),
        ["cp_src.new", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(before.tables[0].table().unwrap().name, "old");
}

#[test]
fn excluded_rename_retires_old_name_once_without_subscribing_to_destination() {
    let before = catalog();
    let (_, after) = projected(&before, &rename("gone"));
    assert_eq!(
        boundary(&before, &after, None),
        ["cp_src.old", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(
        boundary(&after, &after, None),
        ["cp_src.keep", "cp_other.s"]
    );
    assert_eq!(after.tables.len(), 2);
    assert!(after.tables.iter().all(|m| m.key != before.tables[0].key));
}

#[test]
fn create_boundary_uses_new_schema_and_drop_table_removes_future_checkpoints() {
    let before = catalog();
    let job = json!({"type":3,"table_id":14,"schema_name":"cp_src","query":"CREATE TABLE cp_src.added(id INT PRIMARY KEY)",
        "binlog":{"TableInfo":info("added",14)}});
    let (prepared, after) = projected(&before, &job);
    assert!(!prepared.tables.last().unwrap().table().unwrap().present());
    assert_eq!(
        boundary(&before, &prepared, None),
        ["cp_src.old", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(
        boundary(&before, &after, None),
        ["cp_src.old", "cp_src.keep", "cp_other.s", "cp_src.added"]
    );
    let drop =
        json!({"type":4,"table_id":14,"schema_name":"cp_src","query":"DROP TABLE cp_src.added"});
    let (_, dropped) = projected(&after, &drop);
    assert_eq!(
        boundary(&after, &dropped, None),
        ["cp_src.added", "cp_src.old", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(
        boundary(&dropped, &dropped, None),
        ["cp_src.old", "cp_src.keep", "cp_other.s"]
    );
}

#[test]
fn drop_schema_boundary_uses_schema_retirement_and_preserves_other_database() {
    let before = catalog();
    let job = json!({"type":2,"schema_name":"cp_other","query":"DROP DATABASE cp_other"});
    let (prepared, after) = projected(&before, &job);
    assert_eq!(
        boundary(&before, &prepared, Some("cp_other")),
        ["cp_other.", "cp_src.old", "cp_src.keep", "cp_other.s"]
    );
    assert_eq!(
        boundary(&before, &after, Some("cp_other")),
        ["cp_other.", "cp_src.old", "cp_src.keep"]
    );
    assert_eq!(
        boundary(&after, &after, None),
        ["cp_src.old", "cp_src.keep"]
    );
}
