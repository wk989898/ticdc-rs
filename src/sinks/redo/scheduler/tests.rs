    use super::*;

    #[test]
    fn membership_recovery_and_periodic_default_counts_keep_separate_groups() {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let mut table =
            crate::codec::Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        table.physical = vec![100, 101, 102, 200];
        let mut layout = Layout {
            physical: table.physical.clone(),
            spans: table
                .physical
                .iter()
                .copied()
                .zip(table.spans())
                .map(|(id, (start, end))| Replica {
                    id: id.to_string(),
                    capture: "a".into(),
                    span: Span {
                        table_id: id,
                        start,
                        end,
                    },
                })
                .collect(),
        };
        let mut right = layout.spans.last().unwrap().clone();
        let mut encoded = right.span.start.as_slice();
        let mut prefix = crate::codec::uncomparable(&mut encoded).unwrap();
        prefix.push(5);
        let middle = crate::codec::comparable(&prefix);
        layout.spans.last_mut().unwrap().span.end = middle.clone();
        right.id = "right".into();
        right.span.start = middle;
        layout.spans.push(right);
        layout.validate(&table).unwrap();
        let original = layout.clone();
        let mut plan = Plan {
            tables: std::collections::BTreeMap::from([(table.id, layout)]),
            ..Default::default()
        };
        let members = Members {
            key: "test".into(),
            ids: vec!["a".into(), "b".into()],
            changed: true,
        };
        members.balance(&mut plan);
        let layout = &plan.tables[&table.id];
        assert!(layout
            .spans
            .iter()
            .filter(|r| r.span.table_id != 200)
            .all(|r| r.capture == "a"));
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == 200 && r.capture == "a")
                .count(),
            1
        );
        let statuses = layout
            .spans
            .iter()
            .map(|r| crate::source::adaptive::Status {
                table: table.id,
                replica: r.id.clone(),
                checkpoint: 1,
                bytes: 0,
                working: true,
            })
            .collect::<Vec<_>>();
        let captures = vec![("a".into(), String::new()), ("b".into(), String::new())];
        let (signal, gate) = crate::source::default_balance::Gate::channel();
        let mut scheduler = crate::source::adaptive::Scheduler::with_default_balance(Some(gate));
        assert!(default_count(
            std::slice::from_ref(&table),
            &plan,
            &statuses,
            &captures,
            1,
            scheduler.default_due()
        )
        .unwrap()
        .is_none());
        signal.send_replace(true);
        let next = default_count(
            std::slice::from_ref(&table),
            &plan,
            &statuses,
            &captures,
            1,
            scheduler.default_due(),
        )
        .unwrap()
        .unwrap();
        assert!(default_count(
            std::slice::from_ref(&table),
            &plan,
            &statuses,
            &captures,
            1,
            scheduler.default_due()
        )
        .unwrap()
        .is_none());
        let layout = &next.tables[&table.id];
        layout.validate(&table).unwrap();
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id != 200 && r.capture == "b")
                .count(),
            1
        );
        for (before, after) in original.spans.iter().zip(&layout.spans) {
            assert_eq!(before.id, after.id);
            assert_eq!(before.span, after.span);
        }
        assert_eq!(
            layout
                .spans
                .iter()
                .filter(|r| r.span.table_id == 200)
                .cloned()
                .collect::<Vec<_>>(),
            plan.tables[&table.id]
                .spans
                .iter()
                .filter(|r| r.span.table_id == 200)
                .cloned()
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn redo_scheduler_preserves_force_split_and_checks_legacy_archives() {
        let legacy: Spec = serde_json::from_value(serde_json::json!({
            "threshold": 1, "per_span": 1
        }))
        .unwrap();
        assert!(legacy.check_splittable);
        assert_eq!(legacy.write_threshold, 0);
        assert_eq!(legacy.move_batch_size, 1024);
        assert!(serde_json::to_value(&legacy)
            .unwrap()
            .get("move_batch_size")
            .is_none());
        let configured: Spec = serde_json::from_value(
            serde_json::json!({"threshold":1,"per_span":1,"move_batch_size":1}),
        )
        .unwrap();
        assert_eq!(configured.move_batch_size, 1);
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-batch-native.json"))
                .unwrap();
        let table =
            crate::codec::Table::from_value_mode(&fixture["tables"]["weak"], "src", "weak", true)
                .unwrap();
        for (check, write) in [
            (false, 0),
            (true, 0),
            (false, 10 * 1024 * 1024),
            (true, 10 * 1024 * 1024),
        ] {
            let source = Split {
                tuning: Default::default(),
                threshold: 1,
                per_span: 1,
                check_splittable: check,
                write_threshold: write,
            };
            let archived = serde_json::to_value(Spec::from(&source)).unwrap();
            assert_eq!(archived.get("write_threshold").is_some(), write > 0);
            let replay: Spec = serde_json::from_value(archived).unwrap();
            assert_eq!(replay.write_threshold, write);
            let restored = Split {
                tuning: replay.tuning,
                threshold: replay.threshold,
                per_span: replay.per_span,
                write_threshold: replay.write_threshold,
                check_splittable: replay.check_splittable,
            };
            assert_eq!(
                crate::source::regions::splittable(&table, Some(&restored)).unwrap(),
                !check
            );
        }
    }
