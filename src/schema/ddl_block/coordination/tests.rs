    use super::*;
    use crate::source::{
        layout::{Layout, Replica},
        Span,
    };
    use std::collections::BTreeMap;

    fn fixture(physical: Vec<i64>) -> Table {
        let mut job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        job["binlog"]["TableInfo"]["name"] = serde_json::json!({"O":"t","L":"t"});
        let mut table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        table.physical = physical;
        table
    }

    fn split(table: &Table) -> Plan {
        let mut replicas = Vec::new();
        for (id, (start, end)) in table.physical.iter().zip(table.spans()) {
            let mut key = start.as_slice();
            let mut prefix = crate::codec::uncomparable(&mut key).unwrap();
            prefix.push(5);
            let middle = crate::codec::comparable(&prefix);
            replicas.push(Replica {
                id: format!("{id}-left"),
                capture: "a".into(),
                span: Span {
                    table_id: *id,
                    start,
                    end: middle.clone(),
                },
            });
            replicas.push(Replica {
                id: format!("{id}-right"),
                capture: "b".into(),
                span: Span {
                    table_id: *id,
                    start: middle,
                    end,
                },
            });
        }
        let layout = Layout {
            physical: table.physical.clone(),
            spans: replicas,
        };
        layout.validate(table).unwrap();
        Plan {
            tables: BTreeMap::from([(table.id, layout)]),
            ..Default::default()
        }
    }

    #[test]
    fn physical_scope_and_span_geometry_match_executed_go_reference() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/ddl-block-native.json"))
                .unwrap();
        let names = vec![("TEST".into(), "T".into())];
        assert_eq!(fixture["cases"].as_array().unwrap().len(), 25);
        for case in fixture["cases"].as_array().unwrap() {
            let kind = case["kind"].as_u64().unwrap();
            let ids = case["old_physical"]
                .as_array()
                .map(|ids| {
                    ids.iter()
                        .map(|id| id.as_i64().unwrap())
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let tables = if ids.is_empty() {
                vec![]
            } else {
                vec![self::fixture(ids)]
            };
            assert_eq!(
                required(kind, &tables, &names, &Plan::default()),
                case["complete"].as_bool().unwrap(),
                "{} whole",
                case["name"]
            );
            if let Some(table) = tables.first() {
                assert_eq!(
                    required(kind, &tables, &names, &split(table)),
                    case["split"].as_bool().unwrap(),
                    "{} split",
                    case["name"]
                );
            }
        }
    }

    #[test]
    fn all_registered_native_handlers_keep_their_event_family() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/ddl-block-native.json"))
                .unwrap();
        assert_eq!(fixture["registry"].as_array().unwrap().len(), 40);
        for entry in fixture["registry"].as_array().unwrap() {
            let kind = entry["kind"].as_u64().unwrap();
            let expected = match entry["builder"].as_str().unwrap() {
                "buildDDLEventForDropSchema"
                | "buildDDLEventForModifySchemaCharsetAndCollate"
                | "buildDDLEventForCreateView" => Scope::Global,
                "buildDDLEventForCreateSchema"
                | "buildDDLEventForDropView"
                | "buildDDLEventForCreateTables" => Scope::Trigger,
                "buildDDLEventForNewTableDDL" if kind == 25 => Scope::Trigger,
                "buildDDLEventForNormalDDLOnSingleTable"
                | "buildDDLEventForNormalDDLOnSingleTableForTiDB" => Scope::Table,
                _ => Scope::WithTrigger,
            };
            assert_eq!(scope(kind), expected, "{entry}");
        }
    }

    #[test]
    fn ignored_names_and_stale_physical_layouts_cannot_create_a_barrier() {
        let mut table = fixture(vec![100]);
        let plan = split(&table);
        let names = vec![("test".into(), "t".into())];
        assert!(required(5, &[table.clone()], &names, &plan));
        assert!(!required(
            5,
            &[table.clone()],
            &[("other".into(), "t".into())],
            &plan
        ));
        assert!(!required(3, &[table.clone()], &[], &plan));
        assert!(required(3, &[table.clone()], &names, &plan));
        for kind in [1, 24, 25, 60] {
            assert!(!required(kind, &[table.clone()], &names, &plan));
        }
        table.physical = vec![200];
        assert!(!required(5, &[table], &names, &plan));
        for kind in [2, 21, 26] {
            assert!(required(kind, &[], &[], &Plan::default()));
        }
    }
