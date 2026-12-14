    use super::*;

    fn fixture() -> (Table, Layout) {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap();
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&[table.prefix.clone(), vec![5]].concat());
        let replicas = vec![
            Replica {
                id: "left".into(),
                capture: "a".into(),
                span: Span {
                    table_id: table.physical[0],
                    start,
                    end: middle.clone(),
                },
            },
            Replica {
                id: "right".into(),
                capture: "b".into(),
                span: Span {
                    table_id: table.physical[0],
                    start: middle,
                    end,
                },
            },
        ];
        let layout = Layout {
            physical: table.physical.clone(),
            spans: replicas,
        };
        (table, layout)
    }

    #[test]
    fn layouts_require_exact_coverage_and_unique_replica_identities() {
        let (table, good) = fixture();
        good.validate(&table).unwrap();
        let mut reversed = good.clone();
        reversed.spans.reverse();
        reversed.validate(&table).unwrap();
        let mut invalid = vec![];
        let mut bad = good.clone();
        bad.spans.pop();
        invalid.push(bad);
        let mut bad = good.clone();
        bad.spans[0].span.end.push(0);
        invalid.push(bad);
        let mut bad = good.clone();
        bad.spans[1].span.start.push(0);
        invalid.push(bad);
        let mut bad = good.clone();
        bad.spans[1].id = bad.spans[0].id.clone();
        invalid.push(bad);
        let mut bad = good.clone();
        bad.physical.clear();
        invalid.push(bad);
        for bad in invalid {
            assert!(bad.validate(&table).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn failover_retargets_only_missing_captures_and_stale_physical_layouts_are_ignored() {
        let (mut table, layout) = fixture();
        let original = layout.spans[0].clone();
        let mut plan = Plan {
            tables: BTreeMap::from([(table.id, layout)]),
            ..Default::default()
        };
        let captures = vec![("a".into(), "addr-a".into()), ("c".into(), "addr-c".into())];
        let (active, changed) = plan.active(&[&table], &captures).unwrap();
        assert!(changed);
        assert_eq!(active[&table.id].spans[0], original);
        assert!(active[&table.id]
            .spans
            .iter()
            .all(|r| captures.iter().any(|(c, _)| *c == r.capture)));
        let (_, changed) = plan.active(&[&table], &captures).unwrap();
        assert!(!changed);
        let replica = &active[&table.id].spans[1];
        let mut assignment = Assignment {
            table: table.id,
            revision: 3,
            replica: replica.id.clone(),
        };
        plan.verify(&assignment, Some(&replica.span), &replica.capture)
            .unwrap();
        assert!(plan
            .verify(&assignment, Some(&replica.span), "missing")
            .is_err());
        assert!(plan
            .verify(&assignment, Some(&original.span), &replica.capture)
            .is_err());
        assignment.revision = 0;
        assert!(plan
            .verify(&assignment, Some(&replica.span), &replica.capture)
            .is_err());
        table.physical[0] += 1;
        assert!(plan.layout(&table).is_none());
        let (active, changed) = plan.active(&[&table], &captures).unwrap();
        assert!(active.is_empty() && !changed);
    }
