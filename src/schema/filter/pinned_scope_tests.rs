//! Original Go filter calls and an independent system-schema decision matrix.
use super::*;
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/original-filter-scope-cases.json"
    ))
    .unwrap()
}

fn original_spec(row: &Value) -> Spec {
    Spec {
        rules: serde_json::from_value(row["config"]["rules"].clone()).unwrap(),
        case_sensitive: row["config"]["case_sensitive"].as_bool().unwrap(),
    }
}

#[test]
fn pinned_go_default_custom_and_table_filters_preserve_original_calls() {
    let data = fixture();
    assert_eq!(data["commit"], "07713a9579ca948514e5e208cb8aa81a2afc6790");
    let mut roots = std::collections::BTreeSet::new();
    let (mut constructors, mut tables, mut schemas) = (0, 0, 0);
    for row in data["observations"].as_array().unwrap() {
        if row["kind"] == "system" {
            continue;
        }
        roots.insert(row["root"].as_str().unwrap());
        let filter = original_spec(row).compile();
        if row["kind"] == "constructor" {
            assert_eq!(row["error"], "");
            assert!(filter.is_ok(), "{}: {:?}", row["test"], filter.err());
            constructors += 1;
            continue;
        }
        let filter = filter.unwrap();
        let schema = row["schema"].as_str().unwrap();
        let ignored = if row["kind"] == "table" {
            tables += 1;
            !filter.matches(schema, row["table"].as_str().unwrap())
        } else {
            assert_eq!(row["kind"], "schema");
            schemas += 1;
            !filter.matches_schema(schema)
        };
        assert_eq!(ignored, row["ignore"].as_bool().unwrap(), "{row}");
    }
    assert_eq!((constructors, tables, schemas), (16, 38, 1));
    assert_eq!(
        roots,
        std::collections::BTreeSet::from([
            "TestShouldUseDefaultRules",
            "TestShouldUseCustomRules",
            "TestShouldIgnoreTable",
        ])
    );
}

#[test]
fn pinned_go_system_schemas_share_runtime_and_preflight_filter_policy() {
    let data = fixture();
    let mut count = 0;
    for row in data["observations"].as_array().unwrap() {
        if row["kind"] != "system" {
            continue;
        }
        let filter = Spec {
            rules: vec!["*.*".into()],
            case_sensitive: row["case_sensitive"].as_bool().unwrap(),
        }
        .compile()
        .unwrap();
        let schema = row["schema"].as_str().unwrap();
        assert_eq!(
            system_schema(schema),
            row["system"].as_bool().unwrap(),
            "{row}"
        );
        assert_eq!(
            !filter.matches(schema, "events"),
            row["ignore_table"].as_bool().unwrap(),
            "{row}"
        );
        // Native preflight and catalog schema selection call this same method.
        assert_eq!(
            !filter.matches_schema(schema),
            row["ignore_schema"].as_bool().unwrap(),
            "{row}"
        );
        count += 1;
    }
    assert_eq!(count, 180);
}

#[test]
fn ordinary_private_namespace_obeys_explicit_rules_for_all_table_names() {
    for schema in ["_ticdc_rs", "_TICDC_RS"] {
        let filter = Spec {
            rules: vec![format!("{schema}.*")],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        assert!(!system_schema(schema));
        assert!(filter.matches_schema(schema));
        // Names which used to be Rust metadata must also remain ordinary
        // source tables; metadata isolation cannot reserve user table names.
        for table in [
            "namespace_before",
            "checkpoints",
            "worker_sessions",
            "ddl_jobs",
        ] {
            assert!(filter.matches(schema, table), "{schema}.{table}");
        }
        let excluded = Spec {
            rules: vec![format!("{schema}.*"), format!("!{schema}.checkpoints")],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        assert!(!excluded.matches(schema, "checkpoints"));
        assert!(excluded.matches(schema, "worker_sessions"));
        let reserved = Spec {
            rules: vec!["*.*".into()],
            case_sensitive: true,
        }
        .compile()
        .unwrap();
        assert!(!reserved.matches("tidb_cdc", "checkpoints"));
        assert!(!reserved.matches_schema("tidb_cdc"));
    }
}
