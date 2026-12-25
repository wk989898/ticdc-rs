//! Native eligibility filtering precedes decoder and DDL construction for
//! objects without a replicated baseline. Only key-changing DDL may
//! transition a table into or out of the replicated set.
use super::{Catalog, Result, Table, Value};

pub(super) fn ineligible(force_replicate: bool, info: &Value) -> bool {
    !force_replicate
        && info["id"].as_i64().is_some_and(|id| id > 0)
        && info["cols"].is_array()
        && info["view"].is_null()
        && info["sequence"].is_null()
        && !crate::preflight::eligible(info)
}

pub(super) fn baseline(
    info: &Value,
    db: &str,
    name: &str,
    force_replicate: bool,
) -> Result<Option<Table>> {
    if ineligible(force_replicate, info) {
        return Ok(None);
    }
    Table::from_value_mode(info, db, name, force_replicate).map(Some)
}

pub(super) fn untracked(catalog: &Catalog, info: &Value) -> bool {
    ineligible(catalog.force_replicate, info)
        && !catalog
            .tables
            .iter()
            .any(|member| member.schema["id"] == info["id"])
}

#[cfg(test)]
mod tests {
    use super::super::*;

    fn empty(force: bool) -> Catalog {
        serde_json::from_value(json!({"catalog_version":1,"filter":{"rules":["*.*"],"case_sensitive":false},"force_replicate":force,"next_key":1,"tables":[],"views":[]})).unwrap()
    }
    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/ineligible-ddl-native.json"
        ))
        .unwrap()
    }
    fn job(kind: u64, info: &Value) -> Value {
        let name = info["name"]["O"].as_str().unwrap();
        let query = match kind {
            3 => format!("CREATE TABLE test.{}(n INT)", quote(name)),
            14 => format!("RENAME TABLE test.{} TO test.{}", quote(name), quote(name)),
            _ => format!("ALTER TABLE test.{} ADD COLUMN marker INT", quote(name)),
        };
        json!({"type":kind,"schema_name":"test","table_id":info["id"],"query":query,"binlog":{"TableInfo":info}})
    }

    #[test]
    fn initial_baseline_matches_pinned_go_eligibility_without_forcing_ignored_tables() {
        let fixture = fixture();
        for row in fixture["cases"].as_array().unwrap() {
            let info = &row["table_info"];
            let before = info.clone();
            let force = row["force"].as_bool().unwrap();
            let table = super::baseline(info, "test", "t", force).unwrap();
            assert_eq!(table.is_none(), row["discard"] == true, "{row}");
            if let Some(table) = table {
                assert_eq!(table.force_replicate, force);
                assert_eq!(table.id, info["id"].as_i64().unwrap());
            }
            assert_eq!(info, &before);
        }
        let keyless = &fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == "keyless")
            .unwrap()["table_info"];
        for field in ["id", "cols"] {
            let mut malformed = keyless.clone();
            malformed[field] = Value::Null;
            assert!(super::baseline(&malformed, "test", "t", false).is_err());
        }
    }

    #[test]
    fn untracked_ddl_matches_native_eligibility_and_force_filtering() {
        let fixture = fixture();
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 24);
        for row in fixture["cases"].as_array().unwrap() {
            let force = row["force"].as_bool().unwrap();
            let discard = row["discard"].as_bool().unwrap();
            let kind = row["kind"].as_u64().unwrap();
            let info = &row["table_info"];
            let mut before = empty(force);
            assert_eq!(super::untracked(&before, info), discard);
            if !discard && kind != 3 {
                let table = Table::from_value_mode(
                    info,
                    "test",
                    info["name"]["O"].as_str().unwrap(),
                    force,
                )
                .unwrap();
                before.add(&table).unwrap();
            }
            let filter = before.filter.compile().unwrap();
            let job = job(kind, info);
            assert_eq!(
                relevant_job(&before, &filter, &job, 100).unwrap(),
                !discard,
                "{row}"
            );
            assert_eq!(
                relevant_source_job(&before, &filter, &job, 100).unwrap(),
                !discard,
                "{row}"
            );
            for source in [false, true] {
                let mut catalog = before.clone();
                let changes = if source {
                    plan_source(&mut catalog, &filter, &job, 100)
                } else {
                    plan(&mut catalog, &filter, &job, 100)
                }
                .unwrap();
                assert_eq!(changes.len(), usize::from(!discard), "{row}");
                if discard {
                    assert_eq!(
                        serde_json::to_value(catalog).unwrap(),
                        serde_json::to_value(&before).unwrap()
                    );
                }
            }
        }
    }

    #[test]
    fn mixed_creation_keeps_eligible_tables_and_tracked_or_malformed_metadata_stays_strict() {
        let fixture = fixture();
        let rows = fixture["cases"].as_array().unwrap();
        let info =
            |name: &str| rows.iter().find(|row| row["name"] == name).unwrap()["table_info"].clone();
        let keyless = info("keyless");
        let primary = info("primary");
        let filter = empty(false).filter.compile().unwrap();
        let create = |value: &Value| {
            Table::from_value_mode(value, "test", value["name"]["O"].as_str().unwrap(), true)
                .unwrap()
                .create_sql(0)
                .unwrap()
        };
        let batch = json!({"type":60,"schema_name":"test","query":format!("{};{}",create(&keyless),create(&primary)),"binlog":{"MultipleTableInfos":[keyless,primary]}});
        for source in [false, true] {
            let mut catalog = empty(false);
            let changes = if source {
                plan_source(&mut catalog, &filter, &batch, 100)
            } else {
                plan(&mut catalog, &filter, &batch, 100)
            }
            .unwrap();
            assert_eq!(changes.len(), 1);
            assert_eq!(changes[0].ddl.table.id, primary["id"].as_i64().unwrap());
            assert!(!changes[0].ddl.table.force_replicate);
            assert_eq!(catalog.tables.len(), 1);
        }
        let mut tracked = empty(false);
        tracked
            .add(&Table::from_value(&primary, "test", "t").unwrap())
            .unwrap();
        let mut lost_key = primary.clone();
        lost_key["pk_is_handle"] = json!(false);
        lost_key["is_common_handle"] = json!(false);
        lost_key["index_info"] = json!([]);
        for column in lost_key["cols"].as_array_mut().unwrap() {
            column["type"]["Flag"] = json!(column["type"]["Flag"].as_u64().unwrap() & !2);
        }
        assert!(!super::untracked(&tracked, &lost_key));
        assert!(plan(&mut tracked, &filter, &job(5, &lost_key), 101)
            .err()
            .unwrap()
            .to_string()
            .contains("requires a PRIMARY KEY"));
        let mut malformed = keyless.clone();
        malformed["cols"] = Value::Null;
        assert!(!super::untracked(&empty(false), &malformed));
        assert!(plan(&mut empty(false), &filter, &job(3, &malformed), 102).is_err());
        assert!(plan(&mut empty(false), &filter, &job(5, &primary), 103)
            .err()
            .unwrap()
            .to_string()
            .contains("unsupported table-discovery DDL 5"));
    }

    #[test]
    fn key_changes_remove_and_readmit_a_table_without_backfill() {
        let fixture = fixture();
        let primary = &fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == "primary")
            .unwrap()["table_info"];
        let mut lost = primary.clone();
        lost["pk_is_handle"] = json!(false);
        lost["is_common_handle"] = json!(false);
        lost["index_info"] = json!([]);
        for column in lost["cols"].as_array_mut().unwrap() {
            column["type"]["Flag"] = json!(column["type"]["Flag"].as_u64().unwrap() & !2);
        }
        let name = primary["name"]["O"].as_str().unwrap();
        let mut catalog = empty(false);
        let filter = catalog.filter.compile().unwrap();
        catalog
            .add(&Table::from_value(primary, "test", name).unwrap())
            .unwrap();
        let mut drop_key = job(33, &lost);
        drop_key["query"] = json!(format!("ALTER TABLE {} DROP PRIMARY KEY", quote(name)));
        let changes = plan_source(&mut catalog, &filter, &drop_key, 100).unwrap();
        assert!(changes[0].execute && changes[0].remove);
        let mut after = catalog.after_changes(&changes).unwrap();
        assert!(after.tables.is_empty());
        let mut add_key = job(32, primary);
        add_key["query"] = json!(format!("ALTER TABLE {} ADD PRIMARY KEY(id)", quote(name)));
        let changes = plan(&mut after, &filter, &add_key, 101).unwrap();
        assert!(!changes[0].remove && changes[0].execute);
        assert_eq!(changes[0].ddl.query, add_key["query"]);
        assert_eq!(after.after_changes(&changes).unwrap().tables.len(), 1);
    }
}
