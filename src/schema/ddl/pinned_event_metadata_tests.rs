use super::*;
use serde_json::json;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-event-metadata-cases.json"
    ))
    .unwrap()
}

fn names(items: impl IntoIterator<Item = (String, String)>) -> Value {
    Value::Array(
        items
            .into_iter()
            .map(|(schema, table)| json!({"SchemaName":schema,"TableName":table}))
            .collect(),
    )
}

fn check(root: &str, expected_assertions: usize) {
    let fixture = fixture();
    let case = &fixture["cases"][root];
    let assertions = case["assertions"].as_array().unwrap();
    assert_eq!(assertions.len(), expected_assertions);
    let mut projected = Vec::new();
    for event in case["events"].as_array().unwrap() {
        let job = &event["job"];
        let filter = crate::filter::Spec {
            case_sensitive: true,
            rules: vec!["*.*".into()],
        };
        let mut catalog = crate::catalog::Catalog {
            catalog_version: 1,
            filter: filter.clone(),
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: Vec::new(),
            views: Vec::new(),
        };
        let mut tables = event["before_tables"].as_array().unwrap().clone();
        tables.sort_by_key(|row| {
            (
                row["schema"].as_str().unwrap().to_owned(),
                row["table_info"]["name"]["O"].as_str().unwrap().to_owned(),
            )
        });
        for table in tables {
            let info = &table["table_info"];
            if !info["view"].is_null() || !info["sequence"].is_null() {
                continue;
            }
            let table = Table::from_value(
                info,
                table["schema"].as_str().unwrap(),
                info["name"]["O"].as_str().unwrap(),
            )
            .unwrap();
            catalog.add(&table).unwrap();
        }
        let before = catalog.clone();
        let timestamp = job["binlog"]["FinishedTS"].as_u64().unwrap();
        let changes =
            crate::catalog::plan_source(&mut catalog, &filter.compile().unwrap(), job, timestamp)
                .unwrap();
        if crate::view_ddl::is_view(job) {
            let ddl = crate::view_ddl::prepare(job, timestamp).unwrap();
            projected.push(json!({"query":ddl.query}));
            continue;
        }
        assert!(!changes.is_empty(), "{root}: {job}");
        let old = changes
            .iter()
            .filter_map(|change| before.tables.iter().find(|member| member.key == change.key))
            .map(|member| member.table().unwrap())
            .collect::<Vec<_>>();
        let blocked = blocked_tables(job, &old.iter().collect::<Vec<_>>()).unwrap();
        let mut added = Vec::new();
        let mut dropped = Vec::new();
        let mut multiple = Vec::new();
        for change in &changes {
            let new = &change.ddl.table;
            let old = before
                .tables
                .iter()
                .find(|member| member.key == change.key)
                .map(|member| member.table().unwrap());
            let old_name = old
                .as_ref()
                .filter(|old| old.present())
                .map(|old| (&old.db, &old.name));
            let new_name = new.present().then_some((&new.db, &new.name));
            if old_name != new_name {
                if let Some((db, name)) = old_name {
                    dropped.push((db.clone(), name.clone()));
                }
                if let Some((db, name)) = new_name {
                    added.push((db.clone(), name.clone()));
                }
            }
            multiple.push(json!({"schema":new.db,"table":new.name,"present":new.present()}));
        }
        let first = &changes[0].ddl;
        // Project source metadata from the actual plan used by sink delivery.
        // Caller-owned JSON adapts Go's event representation; all decisions
        // about dependencies, names, IDs, and SQL come from production code.
        projected.push(json!({
            "kind":first.job["type"],"schema":first.table.db,"table":first.table.name,
            "query":first.query,"blocked":names(blocked),"added":names(added),"dropped":names(dropped),
            "renamed_from":first.renamed_from,"multiple":multiple,
            "single_present":changes.len()==1 && first.table.present(),
        }));
    }
    for assertion in assertions {
        let index = assertion["stage"].as_u64().unwrap() as usize;
        let actual = &projected[index];
        let expression = assertion["expression"].as_str().unwrap();
        let kind = assertion["kind"].as_str().unwrap();
        let value = if expression.contains("ddlEvent.BlockedTableNames") {
            actual["blocked"].clone()
        } else if expression.contains("ddlEvent.TableNameChange.AddName") {
            actual["added"].clone()
        } else if expression.contains("ddlEvent.TableNameChange.DropName") {
            actual["dropped"].clone()
        } else if expression.contains("ddlEvent.MultipleTableInfos") {
            let items = actual["multiple"].as_array().unwrap();
            if kind == "require.Len" {
                json!(items.len())
            } else {
                let index = if expression.contains("[0]") { 0 } else { 1 };
                let field = if expression.contains("GetSchemaName") {
                    "schema"
                } else {
                    "table"
                };
                items[index][field].clone()
            }
        } else if expression.contains("ddlEvent.TableInfo") {
            match kind {
                "require.Nil" => json!(!actual["single_present"].as_bool().unwrap()),
                "require.NotNil" => actual["single_present"].clone(),
                _ if expression.contains("GetSchemaName") => actual["schema"].clone(),
                _ if expression.contains("GetTableName") => actual["table"].clone(),
                _ => panic!("unmapped original table assertion: {expression}"),
            }
        } else if expression.contains("ddlEvent.ExtraSchemaName") {
            actual["renamed_from"][0].clone()
        } else if expression.contains("ddlEvent.ExtraTableName") {
            actual["renamed_from"][1].clone()
        } else if expression.contains("ddlEvent.SchemaName") {
            actual["schema"].clone()
        } else if expression.contains("ddlEvent.TableName") {
            actual["table"].clone()
        } else if expression.contains("ddlEvent.Type") {
            actual["kind"].clone()
        } else if expression.contains("ddlEvent.Query") {
            actual["query"].clone()
        } else {
            panic!("unmapped original assertion: {expression}");
        };
        let expected = &assertion["expected"];
        if kind == "require.Contains" {
            assert!(
                value.as_str().unwrap().contains(expected.as_str().unwrap()),
                "{root}: {expression}: {value}"
            );
        } else {
            assert_eq!(&value, expected, "{root}: {expression}");
        }
    }
}

#[test]
fn pinned_go_ddl_single_table_metadata() {
    check("TestDDL2EventFillsSingleTableMetadata", 4);
}

#[test]
fn pinned_go_ddl_add_index_metadata() {
    check("TestDDL2EventFillsAddIndexMetadata", 7);
}

#[test]
fn pinned_go_ddl_create_like_metadata() {
    check("TestDDL2EventFillsCreateTableLikeMetadata", 5);
}

#[test]
fn pinned_go_ddl_cross_schema_view_metadata() {
    check("TestDDL2EventNormalizesCrossSchemaCreateView", 1);
}

#[test]
fn pinned_go_ddl_single_rename_metadata() {
    check("TestDDL2EventFillsRenameTableMetadata", 7);
}

#[test]
fn pinned_go_ddl_multiple_rename_metadata() {
    check("TestDDL2EventFillsRenameTablesMetadata", 8);
}

#[test]
fn pinned_go_ddl_batch_create_metadata() {
    check("TestBatchCreateTableDDLs2EventFillsMetadata", 9);
}
