    use super::*;

    fn fixture(owners: &[&str]) -> (Vec<Table>, BTreeMap<i64, (Target, u64)>) {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let tables = (1..=owners.len())
            .map(|id| {
                let mut schema = job["binlog"]["TableInfo"].clone();
                schema["id"] = serde_json::json!(id);
                Table::from_value(&schema, "test", &format!("t{id}")).unwrap()
            })
            .collect::<Vec<_>>();
        let defaults = tables
            .iter()
            .zip(owners)
            .map(|(t, capture)| {
                (
                    t.id,
                    (
                        Target {
                            capture: (*capture).into(),
                            address: format!("addr-{capture}"),
                        },
                        0,
                    ),
                )
            })
            .collect();
        (tables, defaults)
    }
    fn captures(ids: &[&str]) -> Vec<(String, String)> {
        ids.iter()
            .map(|id| ((*id).into(), format!("addr-{id}")))
            .collect()
    }
    fn counts(
        tables: &[Table],
        plan: &Plan,
        defaults: &BTreeMap<i64, (Target, u64)>,
        nodes: &[(String, String)],
    ) -> Vec<usize> {
        let members = members(tables, plan, defaults).unwrap();
        nodes
            .iter()
            .map(|(id, _)| members.iter().filter(|(_, r)| r.capture == *id).count())
            .collect()
    }

    #[test]
    fn native_debug_scheduler_file_bounds_actual_balance_plan() {
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "a", "a", "a"]);
        let nodes = captures(&["a", "b", "c"]);
        for batch in [1, 3] {
            let config = std::env::temp_dir().join(format!(
                "debug-scheduler-batch-{}.toml",
                uuid::Uuid::new_v4()
            ));
            std::fs::write(
                &config,
                format!("[debug.scheduler]\nbalance-move-batch-size = {batch}\n"),
            )
            .unwrap();
            let options = crate::server_options::Options::parse(&[format!(
                "--config={}",
                config.display()
            )])
            .unwrap()
            .unwrap();
            std::fs::remove_file(config).unwrap();
            let next = plan(
                &tables,
                &Plan::default(),
                &defaults,
                &nodes,
                options.balance_move_batch_size,
            )
            .unwrap()
            .unwrap();
            assert_eq!(next.tables.len(), batch);
            assert_eq!(counts(&tables, &next, &defaults, &nodes)[0], 7 - batch);
            for table in &tables {
                if let Some(layout) = next.tables.get(&table.id) {
                    layout.validate(table).unwrap();
                    assert_eq!(layout.spans[0].id, format!("table-{}", table.id));
                    assert_eq!(layout.spans[0].span, whole(table, "a").spans[0].span);
                }
            }
        }
    }

    #[test]
    fn count_balance_uses_floor_and_batch_without_repeated_moves() {
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "a", "a", "a"]);
        let nodes = captures(&["a", "b", "c"]);
        let first = plan(&tables, &Plan::default(), &defaults, &nodes, 1)
            .unwrap()
            .unwrap();
        assert_eq!(first.tables.len(), 1);
        assert_eq!(counts(&tables, &first, &defaults, &nodes), [6, 1, 0]);
        let balanced = plan(&tables, &first, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &balanced, &defaults, &nodes), [3, 2, 2]);
        assert!(plan(&tables, &balanced, &defaults, &nodes, 1024)
            .unwrap()
            .is_none());
        for table in &tables {
            if let Some(layout) = balanced.tables.get(&table.id) {
                layout.validate(table).unwrap();
                assert_eq!(layout.spans[0].id, format!("table-{}", table.id));
                assert_eq!(layout.spans[0].span, whole(table, "a").spans[0].span);
            }
        }
        // Go accepts every node at floor, even when the remainder is skewed.
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "b", "b", "c", "c"]);
        assert!(plan(&tables, &Plan::default(), &defaults, &nodes, 1024)
            .unwrap()
            .is_none());
    }

    #[test]
    fn partitions_count_as_physical_tasks_and_keep_exact_coverage() {
        let (mut tables, mut defaults) = fixture(&["a"]);
        tables[0].physical = vec![10, 11, 12, 13];
        let nodes = captures(&["a", "b"]);
        let next = plan(&tables, &Plan::default(), &defaults, &nodes, 1)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [3, 1]);
        let layout = &next.tables[&tables[0].id];
        layout.validate(&tables[0]).unwrap();
        assert_eq!(layout.physical, [10, 11, 12, 13]);
        let before = whole(&tables[0], "a");
        for (old, new) in before.spans.iter().zip(&layout.spans) {
            assert_eq!(old.id, new.id);
            assert_eq!(old.span, new.span);
        }
        // Once explicit, a stale manual hint cannot override a physical owner.
        defaults.get_mut(&tables[0].id).unwrap().0.capture = "missing".into();
        let balanced = plan(&tables, &next, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &balanced, &defaults, &nodes), [2, 2]);
    }

    #[test]
    fn split_groups_are_preserved_and_do_not_contribute_to_default_counts() {
        let (tables, defaults) = fixture(&["a", "a", "a", "a", "a"]);
        let mut layout = whole(&tables[0], "a");
        let mut right = layout.spans[0].clone();
        let middle = crate::codec::comparable(&[tables[0].prefix.clone(), vec![5]].concat());
        layout.spans[0].span.end = middle.clone();
        right.id = "right".into();
        right.span.start = middle;
        layout.spans.push(right);
        layout.validate(&tables[0]).unwrap();
        let original = Plan {
            tables: BTreeMap::from([(tables[0].id, layout.clone())]),
            ..Default::default()
        };
        let nodes = captures(&["a", "b"]);
        let next = plan(&tables, &original, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(next.tables[&tables[0].id], layout);
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [2, 2]);
    }

    #[test]
    fn mixed_partition_groups_balance_only_the_exact_whole_physical_ranges() {
        let (mut tables, defaults) = fixture(&["a"]);
        tables[0].physical = vec![10, 11, 12, 13];
        let mut layout = whole(&tables[0], "a");
        let mut right = layout.spans[0].clone();
        let mut encoded = right.span.start.as_slice();
        let mut prefix = crate::codec::uncomparable(&mut encoded).unwrap();
        prefix.push(5);
        let middle = crate::codec::comparable(&prefix);
        layout.spans[0].span.end = middle.clone();
        right.id = "split-right".into();
        right.span.start = middle;
        layout.spans.push(right);
        layout.validate(&tables[0]).unwrap();
        let split = layout
            .spans
            .iter()
            .filter(|r| r.span.table_id == 10)
            .cloned()
            .collect::<Vec<_>>();
        let original = Plan {
            tables: BTreeMap::from([(tables[0].id, layout)]),
            ..Default::default()
        };
        let nodes = captures(&["a", "b", "c"]);
        assert_eq!(counts(&tables, &original, &defaults, &nodes), [3, 0, 0]);
        let first = plan(&tables, &original, &defaults, &nodes, 1)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &first, &defaults, &nodes), [2, 1, 0]);
        let next = plan(&tables, &first, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [1, 1, 1]);
        let layout = &next.tables[&tables[0].id];
        layout.validate(&tables[0]).unwrap();
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == 10)
                .cloned()
                .collect::<Vec<_>>(),
            split
        );
    }

    #[test]
    fn replaced_partition_ids_discard_old_geometry_before_counting_or_moving() {
        let (mut tables, defaults) = fixture(&["a"]);
        tables[0].physical = vec![10, 11, 12, 13];
        let stale = whole(&tables[0], "b");
        let original = Plan {
            tables: BTreeMap::from([(tables[0].id, stale)]),
            ..Default::default()
        };
        tables[0].physical = vec![20, 21, 22, 23];
        let nodes = captures(&["a", "b"]);
        assert_eq!(counts(&tables, &original, &defaults, &nodes), [4, 0]);
        let next = plan(&tables, &original, &defaults, &nodes, 1024)
            .unwrap()
            .unwrap();
        assert_eq!(counts(&tables, &next, &defaults, &nodes), [2, 2]);
        let layout = next.layout(&tables[0]).unwrap();
        layout.validate(&tables[0]).unwrap();
        assert_eq!(layout.physical, [20, 21, 22, 23]);
        assert!(layout
            .spans
            .iter()
            .all(|r| (20..=23).contains(&r.span.table_id)));
    }

    #[test]
    fn absent_owners_wait_for_recovery_and_invalid_inputs_fail() {
        let (tables, defaults) = fixture(&["missing", "a", "a", "a"]);
        let nodes = captures(&["a", "b"]);
        assert!(plan(&tables, &Plan::default(), &defaults, &nodes, 1024)
            .unwrap()
            .is_none());
        assert!(plan(&tables, &Plan::default(), &defaults, &nodes, 0).is_err());
        assert!(plan(
            &tables,
            &Plan::default(),
            &defaults,
            &captures(&["a", "a"]),
            1024
        )
        .is_err());
        assert!(plan(
            &tables,
            &Plan::default(),
            &defaults,
            &captures(&["a", ""]),
            1024
        )
        .is_err());
        assert!(plan(
            &tables,
            &Plan::default(),
            &defaults,
            &captures(&["a"]),
            1024
        )
        .unwrap()
        .is_none());
    }
