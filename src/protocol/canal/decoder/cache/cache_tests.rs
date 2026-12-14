use super::Cache;
use std::{collections::BTreeMap, sync::Arc};

enum Step {
    Ddl {
        schema: &'static str,
        table: &'static str,
        timestamp: u64,
    },
    Row {
        schema: &'static str,
        table: &'static str,
        timestamp: u64,
        columns: &'static [&'static str],
        expected: &'static [&'static str],
        identity: &'static str,
    },
}

include!("../../../../../tests/fixtures/canal-cache-native.rs");

fn replay(steps: &[Step]) {
    let mut cache = Cache::default();
    let mut observed = BTreeMap::<&str, Arc<Vec<&str>>>::new();
    let mut creations = 0;
    for step in steps {
        match *step {
            Step::Ddl {
                schema,
                table,
                timestamp,
            } => cache.observe_ddl(schema, table, timestamp),
            Step::Row {
                schema,
                table,
                timestamp,
                columns,
                expected,
                identity,
            } => {
                let schema = cache
                    .get_or_try_insert_with(schema, table, timestamp, || {
                        creations += 1;
                        Ok::<_, ()>(columns.to_vec())
                    })
                    .unwrap();
                assert_eq!(schema.as_slice(), expected);
                if let Some(previous) = observed.get(identity) {
                    assert!(Arc::ptr_eq(previous, &schema));
                } else {
                    for previous in observed.values() {
                        assert!(!Arc::ptr_eq(previous, &schema));
                    }
                    observed.insert(identity, schema);
                }
            }
        }
    }
    assert_eq!(observed.len(), 2);
    assert_eq!(creations, observed.len());
}

#[test]
fn native_same_commit_ddl_boundary_preserves_schema_identity() {
    replay(SAME_COMMIT_BOUNDARY);
}

#[test]
fn native_column_changes_retain_the_schema_for_late_rows() {
    replay(ACROSS_COLUMNS);
}
