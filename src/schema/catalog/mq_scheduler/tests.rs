    use super::*;
    use crate::source::{layout::Layout, Span};

    #[test]
    fn adaptive_mq_layout_waits_for_new_acknowledged_delivery_prefix() {
        let mut scheduler = Scheduler::default();
        assert!(scheduler.advanced_since_layout(20));
        scheduler.last_commit_checkpoint = Some(20);
        assert!(!scheduler.advanced_since_layout(19));
        assert!(!scheduler.advanced_since_layout(20));
        assert!(scheduler.advanced_since_layout(21));
    }

    fn table() -> Arc<Table> {
        let job: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/add-column-job.json")).unwrap();
        Arc::new(Table::from_value(&job["binlog"]["TableInfo"], "test", "t").unwrap())
    }
    fn row(table: &Table, handle: i64) -> crate::cdcpb::event::Row {
        let mut key = table.prefix.clone();
        key.extend_from_slice(&handle.to_be_bytes());
        crate::cdcpb::event::Row {
            key,
            value: vec![1, 2, 3],
            ..Default::default()
        }
    }
    fn plan(table: &Table) -> Plan {
        let (start, end) = table.spans().remove(0);
        let middle = crate::codec::comparable(&row(table, 10).key);
        Plan {
            tables: BTreeMap::from([(
                table.id,
                Layout {
                    physical: table.physical.clone(),
                    spans: vec![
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
                    ],
                },
            )]),
            ..Default::default()
        }
    }
    #[test]
    fn mq_default_balance_gate_preserves_a_manual_whole_layout_until_enabled() {
        let table = table();
        let initial = plan(&table);
        let regions = initial.tables[&table.id]
            .spans
            .iter()
            .map(|replica| replica.span.clone())
            .collect::<Vec<_>>();
        let mut whole = initial.clone();
        let layout = whole.tables.get_mut(&table.id).unwrap();
        layout.spans = vec![Replica {
            id: "whole".into(),
            capture: "a".into(),
            span: Span {
                table_id: table.physical[0],
                start: regions[0].start.clone(),
                end: regions.last().unwrap().end.clone(),
            },
        }];
        let spec = crate::source::regions::Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let now = 100_000 << 18;
        let statuses = [Status {
            table: table.id,
            replica: "whole".into(),
            checkpoint: now,
            bytes: 0,
            working: true,
        }];
        let captures = [("a".into(), String::new()), ("b".into(), String::new())];
        let (signal, gate) = crate::source::default_balance::Gate::channel();
        for enabled in [false, true] {
            signal.send_replace(enabled);
            let mut scheduler = Scheduler::with_default_balance(Some(gate.clone()));
            scheduler
                .adaptive
                .regions
                .insert(table.physical[0], regions.clone());
            let next = scheduler
                .adaptive
                .plan(&spec, &whole, &statuses, &captures, now)
                .unwrap();
            assert_eq!(next.is_some(), enabled);
            if let Some(next) = next {
                next.tables[&table.id].validate(&table).unwrap();
                assert!(next.tables[&table.id].spans.len() > 1);
            }
        }
    }

    #[test]
    fn mq_scheduler_measures_half_open_ranges_only_after_delivery_and_fences_stale_samples() {
        let table = table();
        let mut scheduler = Scheduler::default();
        let plan = plan(&table);
        scheduler.install(&plan, 7, &[table.clone()]).unwrap();
        let left = row(&table, 9);
        let right = row(&table, 10);
        let mut measured = Measurement {
            revision: 7,
            bytes: BTreeMap::new(),
        };
        scheduler.measure_row(&mut measured, &left);
        scheduler.measure_row(&mut measured, &right);
        assert_eq!(scheduler.bytes["left"], 0);
        assert_eq!(scheduler.bytes["right"], 0);
        assert_eq!(measured.bytes["left"], left.encoded_len() as u64);
        assert_eq!(measured.bytes["right"], right.encoded_len() as u64);
        scheduler.accept(Some(measured));
        assert_eq!(scheduler.bytes["left"], left.encoded_len() as u64);
        scheduler.install(&plan, 8, &[table.clone()]).unwrap();
        scheduler.accept(Some(Measurement {
            revision: 7,
            bytes: BTreeMap::from([("left".into(), 1000)]),
        }));
        assert_eq!(scheduler.bytes["left"], left.encoded_len() as u64);
    }
    #[test]
    fn mq_scheduler_ignores_stale_layouts_and_accumulates_each_replica_without_overflow() {
        let table = table();
        let mut scheduler = Scheduler::default();
        let mut plan = plan(&table);
        let mut stale = table.as_ref().clone();
        stale.physical[0] += 1;
        scheduler.install(&plan, 1, &[Arc::new(stale)]).unwrap();
        assert!(scheduler.ranges.is_empty());
        assert!(scheduler.bytes.is_empty());

        plan.tables
            .insert(table.id + 1, plan.tables[&table.id].clone());
        scheduler.install(&plan, 2, &[table.clone()]).unwrap();
        assert_eq!(scheduler.ranges[&table.physical[0]].len(), 2);
        let mut measured = Measurement {
            revision: 2,
            bytes: BTreeMap::from([("right".into(), u64::MAX - 1)]),
        };
        let left = row(&table, 9);
        scheduler.measure_row(&mut measured, &left);
        scheduler.measure_row(&mut measured, &left);
        scheduler.measure_row(&mut measured, &row(&table, 10));
        scheduler.accept(Some(measured));
        assert_eq!(scheduler.bytes["left"], 2 * left.encoded_len() as u64);
        assert_eq!(scheduler.bytes["right"], u64::MAX);
    }

    #[test]
    fn mq_scheduler_rejects_layout_gaps_without_replacing_the_accepted_projection() {
        let table = table();
        let mut scheduler = Scheduler::default();
        let mut plan = plan(&table);
        scheduler.install(&plan, 7, &[table.clone()]).unwrap();
        let accepted = scheduler.bytes.clone();
        plan.tables.get_mut(&table.id).unwrap().spans.remove(0);
        assert!(scheduler.install(&plan, 8, &[table.clone()]).is_err());
        assert_eq!(scheduler.revision, 7);
        assert_eq!(scheduler.ranges[&table.physical[0]].len(), 2);
        assert_eq!(scheduler.bytes, accepted);
        scheduler.accept(Some(Measurement {
            revision: 8,
            bytes: BTreeMap::from([("left".into(), 1000)]),
        }));
        assert_eq!(scheduler.bytes, accepted);
    }
