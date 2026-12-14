    use super::*;
    use serde_json::{json, Value};
    fn key(n: usize) -> Vec<u8> {
        (n as u64).to_be_bytes().to_vec()
    }
    #[test]
    fn stopped_default_group_keeps_whole_ranges_and_allows_split_group_scheduling() {
        let replica = |physical, id: &str, start, end| Replica {
            id: id.into(),
            capture: "a".into(),
            span: Span {
                table_id: physical,
                start: key(start),
                end: key(end),
            },
        };
        let original = Plan {
            tables: BTreeMap::from([
                (
                    100,
                    Layout {
                        physical: vec![100],
                        spans: vec![replica(100, "whole", 0, 4)],
                    },
                ),
                (
                    200,
                    Layout {
                        physical: vec![200],
                        spans: vec![replica(200, "left", 0, 2), replica(200, "right", 2, 4)],
                    },
                ),
            ]),
            ..Default::default()
        };
        let statuses = original
            .tables
            .iter()
            .flat_map(|(&table, layout)| {
                layout.spans.iter().map(move |r| Status {
                    table,
                    replica: r.id.clone(),
                    checkpoint: 100_000 << 18,
                    bytes: 0,
                    working: true,
                })
            })
            .collect::<Vec<_>>();
        let (signal, gate) = super::super::default_balance::Gate::channel();
        let mut scheduler = Scheduler {
            default_balance: Some(gate),
            ..Default::default()
        };
        for physical in [100, 200] {
            scheduler.regions.insert(
                physical,
                (0..4)
                    .map(|n| Span {
                        table_id: physical,
                        start: key(n),
                        end: key(n + 1),
                    })
                    .collect(),
            );
        }
        let spec = Split {
            tuning: Default::default(),
            threshold: 1,
            per_span: 1,
            write_threshold: 0,
            check_splittable: true,
        };
        let captures = [("a".into(), String::new()), ("b".into(), String::new())];
        let mut changed = None;
        for _ in 0..3 {
            scheduler.last = Some(Instant::now() - PERIOD);
            if let Some(next) = scheduler
                .plan(&spec, &original, &statuses, &captures, 100_000 << 18)
                .unwrap()
            {
                assert_eq!(next.tables[&100], original.tables[&100]);
                changed = Some(next);
            }
        }
        let next = changed.expect("the already split group must keep scheduling");
        assert_eq!(next.tables[&200].spans.len(), 4);
        let mut spans = next.tables[&200].spans.clone();
        spans.sort_by(|a, b| a.span.start.cmp(&b.span.start));
        assert_eq!(spans[0].span.start, key(0));
        assert_eq!(spans.last().unwrap().span.end, key(4));
        assert!(spans.windows(2).all(|w| w[0].span.end == w[1].span.start));
        signal.send_replace(true);
        scheduler.last = Some(Instant::now() - PERIOD);
        let next = scheduler
            .plan(&spec, &original, &statuses, &captures, 100_000 << 18)
            .unwrap()
            .unwrap();
        assert!(next.tables[&100].spans.len() > 1);
    }
    #[test]
    fn measured_hot_spans_require_fresh_weights_and_keep_complete_owned_ranges() {
        let now = 100_000 << 18;
        for whole in [true, false] {
            for freshness in ["fresh", "stale", "missing", "not_working"] {
                for region_threshold in [0, 1000] {
                    let mut scheduler = Scheduler::default();
                    scheduler.regions.insert(
                        100,
                        (0..8)
                            .map(|i| Span {
                                table_id: 100,
                                start: key(i),
                                end: key(i + 1),
                            })
                            .collect(),
                    );
                    if freshness != "missing" {
                        scheduler.weights.insert(100, vec![0; 8]);
                    }
                    scheduler.written_at = if freshness == "stale" {
                        now - (31_000 << 18)
                    } else {
                        now
                    };
                    let replicas = if whole {
                        vec![Replica {
                            id: "hot".into(),
                            capture: "a".into(),
                            span: Span {
                                table_id: 100,
                                start: key(0),
                                end: key(8),
                            },
                        }]
                    } else {
                        vec![
                            Replica {
                                id: "hot".into(),
                                capture: "a".into(),
                                span: Span {
                                    table_id: 100,
                                    start: key(0),
                                    end: key(4),
                                },
                            },
                            Replica {
                                id: "cold".into(),
                                capture: "a".into(),
                                span: Span {
                                    table_id: 100,
                                    start: key(4),
                                    end: key(8),
                                },
                            },
                        ]
                    };
                    let original = Plan {
                        tables: BTreeMap::from([(
                            100,
                            Layout {
                                physical: vec![100],
                                spans: replicas.clone(),
                            },
                        )]),
                        ..Default::default()
                    };
                    let spec = Split {
                        tuning: Default::default(),
                        threshold: region_threshold,
                        per_span: 100,
                        write_threshold: 10 * 1024 * 1024,
                        check_splittable: true,
                    };
                    for tick in 1..=if whole { 3 } else { 4 } {
                        scheduler.last = Some(Instant::now() - PERIOD);
                        let statuses = replicas
                            .iter()
                            .map(|r| Status {
                                table: 100,
                                replica: r.id.clone(),
                                checkpoint: now,
                                bytes: if r.id == "hot" {
                                    tick * 22 * 1024 * 1024
                                } else {
                                    0
                                },
                                working: freshness != "not_working",
                            })
                            .collect::<Vec<_>>();
                        let next = scheduler
                            .plan(
                                &spec,
                                &original,
                                &statuses,
                                &[("a".into(), String::new()), ("b".into(), String::new())],
                                now,
                            )
                            .unwrap();
                        if freshness != "fresh" || tick < if whole { 3 } else { 4 } {
                            assert!(next.is_none(), "{whole} {freshness} {tick}");
                            continue;
                        }
                        let mut spans = next.unwrap().tables.remove(&100).unwrap().spans;
                        spans.sort_by(|a, b| a.span.start.cmp(&b.span.start));
                        assert_eq!(spans.len(), if whole { 4 } else { 3 });
                        assert_eq!(spans.first().unwrap().span.start, key(0));
                        assert_eq!(spans.last().unwrap().span.end, key(8));
                        assert!(spans.windows(2).all(|w| w[0].span.end == w[1].span.start));
                        assert!(spans.iter().all(|r| r.span.start < r.span.end));
                        if whole {
                            assert_eq!(spans.iter().filter(|r| r.capture == "b").count(), 2);
                        } else {
                            assert!(spans.iter().all(|r| r.capture == "a"));
                            assert_eq!(spans.last().unwrap().id, "cold");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn weighted_boundaries_match_native_pd_statistics() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/adaptive-weighted-native.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let writes = case["writes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_u64().unwrap())
                .collect::<Vec<_>>();
            let regions = (0..writes.len())
                .map(|i| Span {
                    table_id: 100,
                    start: key(i),
                    end: key(i + 1),
                })
                .collect::<Vec<_>>();
            let whole = Span {
                table_id: 100,
                start: key(0),
                end: key(writes.len()),
            };
            let spans = weighted_split(
                &regions,
                &writes,
                &whole,
                case["requested"].as_u64().unwrap() as usize,
            )
            .unwrap();
            let counts = spans
                .iter()
                .map(|s| {
                    regions
                        .iter()
                        .filter(|r| s.start <= r.start && r.end <= s.end)
                        .count()
                })
                .collect::<Vec<_>>();
            assert_eq!(json!(counts), case["counts"], "{}", case["name"]);
            assert_eq!(spans.first().unwrap().start, whole.start);
            assert_eq!(spans.last().unwrap().end, whole.end);
            assert!(spans.windows(2).all(|w| w[0].end == w[1].start));
        }
    }
    #[test]
    fn region_snapshots_cannot_fabricate_missing_boundaries_or_gaps() {
        let whole = Span {
            table_id: 100,
            start: key(0),
            end: key(10),
        };
        for regions in [
            vec![Span {
                table_id: 100,
                start: key(1),
                end: key(10),
            }],
            vec![Span {
                table_id: 100,
                start: key(0),
                end: key(9),
            }],
            vec![
                Span {
                    table_id: 100,
                    start: key(0),
                    end: key(4),
                },
                Span {
                    table_id: 100,
                    start: key(5),
                    end: key(10),
                },
            ],
        ] {
            assert!(split(&regions, &whole, 2).is_err());
            assert!(weighted_split(&regions, &vec![0; regions.len()], &whole, 2).is_err());
        }
    }
    #[test]
    fn measured_traffic_balance_and_compensated_moves_match_native() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/adaptive-traffic-native.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let counts = case["regions"].as_array().unwrap();
            let samples = case["owners"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(i, owner)| Sample {
                    replica: Replica {
                        id: i.to_string(),
                        capture: owner.as_str().unwrap().into(),
                        span: Span {
                            table_id: 100,
                            start: key(i * 1000),
                            end: key((i + 1) * 1000),
                        },
                    },
                    checkpoint: 100_000 << 18,
                    traffic: [case["rates"][i].as_f64().unwrap(); 3],
                    regions: counts[i].as_u64().unwrap() as usize,
                })
                .collect::<Vec<_>>();
            let original = Layout {
                physical: vec![100],
                spans: samples.iter().map(|s| s.replica.clone()).collect(),
            };
            let captures = case["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap().to_string())
                .collect::<BTreeSet<_>>();
            let mut scheduler = Scheduler::default();
            let mut regions = Vec::new();
            for (i, sample) in samples.iter().enumerate() {
                for j in 0..sample.regions {
                    regions.push(Span {
                        table_id: 100,
                        start: key(i * 1000 + j * 1000 / sample.regions),
                        end: key(i * 1000 + (j + 1) * 1000 / sample.regions),
                    });
                }
            }
            scheduler.weights.insert(100, vec![0; regions.len()]);
            scheduler.regions.insert(100, regions);
            scheduler.written_at = 100_000 << 18;
            for expected in case["checks"].as_array().unwrap() {
                let mut layout = original.clone();
                if case["mode"] == "traffic" {
                    scheduler
                        .balance(
                            &Default::default(),
                            &mut layout,
                            100,
                            100,
                            &samples,
                            &captures,
                            100_000 << 18,
                        )
                        .unwrap();
                } else {
                    relocate(
                        &mut layout,
                        &samples,
                        &captures,
                        &Split {
                            tuning: Default::default(),
                            threshold: case["threshold"].as_u64().unwrap() as usize,
                            per_span: 10,
                            write_threshold: 0,
                            check_splittable: true,
                        },
                    );
                }
                let mut expected_moves = BTreeMap::new();
                let mut expected_splits = BTreeMap::new();
                for op in expected.as_array().unwrap() {
                    match op["op"].as_str().unwrap() {
                        "move" => {
                            for span in op["spans"].as_array().unwrap() {
                                expected_moves.insert(
                                    span.as_u64().unwrap() as usize,
                                    op["target"].as_str().unwrap().to_string(),
                                );
                            }
                        }
                        "split" => {
                            expected_splits.insert(
                                op["span"].as_u64().unwrap() as usize,
                                op["count"].as_u64().unwrap() as usize,
                            );
                        }
                        other => panic!("unexpected traffic oracle operation {other}"),
                    }
                }
                let mut moves = BTreeMap::new();
                let mut splits = BTreeMap::new();
                for (i, sample) in samples.iter().enumerate() {
                    if let Some(r) = layout.spans.iter().find(|r| r.id == sample.replica.id) {
                        if r.capture != sample.replica.capture {
                            moves.insert(i, r.capture.clone());
                        }
                    } else {
                        splits.insert(
                            i,
                            layout
                                .spans
                                .iter()
                                .filter(|r| {
                                    r.span.start >= sample.replica.span.start
                                        && r.span.end <= sample.replica.span.end
                                })
                                .count(),
                        );
                    }
                }
                assert_eq!(
                    (moves, splits),
                    (expected_moves, expected_splits),
                    "{}",
                    case["name"]
                );
            }
        }
    }
    #[test]
    fn custom_traffic_percentages_and_score_change_measured_balance_decisions() {
        use super::super::regions::Tuning;
        let captures = ["a", "b", "c"].into_iter().map(String::from).collect();
        let samples = |values: &[(&str, f64)]| {
            values
                .iter()
                .enumerate()
                .map(|(i, (owner, rate))| Sample {
                    replica: Replica {
                        id: i.to_string(),
                        capture: (*owner).into(),
                        span: Span {
                            table_id: 100,
                            start: key(i),
                            end: key(i + 1),
                        },
                    },
                    checkpoint: 100_000 << 18,
                    traffic: [rate * 1024. * 1024.; 3],
                    regions: 1,
                })
                .collect::<Vec<_>>()
        };
        let balanced = samples(&[("a", 6.), ("b", 5.), ("c", 5.)]);
        for (tuning, cause) in [
            (Tuning::default(), None),
            (
                Tuning {
                    min_traffic_percentage: 0.95,
                    max_traffic_percentage: 2.,
                    ..Default::default()
                },
                Some((true, true)),
            ),
            (
                Tuning {
                    min_traffic_percentage: 0.1,
                    max_traffic_percentage: 1.1,
                    ..Default::default()
                },
                Some((false, true)),
            ),
        ] {
            let mut scheduler = Scheduler::default();
            let mut layout = Layout {
                physical: vec![100],
                spans: balanced.iter().map(|s| s.replica.clone()).collect(),
            };
            assert!(!scheduler
                .balance(
                    &tuning,
                    &mut layout,
                    100,
                    100,
                    &balanced,
                    &captures,
                    100_000 << 18
                )
                .unwrap());
            assert_eq!(scheduler.balances.get(&(100, 100)).map(|s| s.cause), cause);
        }
        let imbalanced = samples(&[("a", 9.), ("a", 3.), ("b", 3.), ("c", 1.)]);
        for (threshold, moved) in [(2, true), (20, false)] {
            let tuning = Tuning {
                balance_score_threshold: threshold,
                ..Default::default()
            };
            let mut scheduler = Scheduler::default();
            let mut layout = Layout {
                physical: vec![100],
                spans: imbalanced.iter().map(|s| s.replica.clone()).collect(),
            };
            assert!(!scheduler
                .balance(
                    &tuning,
                    &mut layout,
                    100,
                    100,
                    &imbalanced,
                    &captures,
                    100_000 << 18
                )
                .unwrap());
            assert_eq!(
                scheduler
                    .balance(
                        &tuning,
                        &mut layout,
                        100,
                        100,
                        &imbalanced,
                        &captures,
                        100_000 << 18
                    )
                    .unwrap(),
                moved
            );
            assert_eq!(layout.spans[1].capture, if moved { "c" } else { "a" });
        }
    }
    #[test]
    fn region_refresh_uses_configured_nanoseconds_and_legacy_fallback() {
        use super::super::regions::Tuning;
        let mut scheduler = Scheduler::default();
        assert!(scheduler.regions_due(&Tuning::default()));
        scheduler.refreshed = Some(Instant::now() - Duration::from_secs(3));
        assert!(!scheduler.regions_due(&Tuning::default()));
        assert!(scheduler.regions_due(&Tuning {
            region_count_refresh_interval: 2_000_000_000,
            ..Default::default()
        }));
        assert!(!scheduler.regions_due(&Tuning {
            region_count_refresh_interval: 10_000_000_000,
            ..Default::default()
        }));
        assert!(!scheduler.regions_due(&Tuning {
            region_count_refresh_interval: 0,
            ..Default::default()
        }));
    }
    #[test]
    fn pinned_go_full_traffic_planner_preserves_exact_move_identity_and_balanced_noop() {
        use super::super::regions::Tuning;
        // The pinned Go package init lowers the traffic gate from 1 MiB to
        // one byte. Scale rates and the write threshold together, retaining
        // the production Rust gate and the original ratios and move choice.
        let scale = 1024_u64 * 1024;
        let now = 100_000_u64 << 18;
        for (owners, rates, counts, checkpoint, moved) in [
            (
                vec!["node1", "node1", "node2", "node2"],
                vec![1200, 800, 200, 100],
                vec![3; 4],
                now - (10_000 << 18),
                Some(1),
            ),
            (vec!["node1", "node2"], vec![500, 500], vec![5; 2], 1, None),
        ] {
            let replicas = owners
                .iter()
                .enumerate()
                .map(|(i, owner)| Replica {
                    id: i.to_string(),
                    capture: (*owner).into(),
                    span: Span {
                        table_id: 100_000,
                        start: key(i * 1000),
                        end: key((i + 1) * 1000),
                    },
                })
                .collect::<Vec<_>>();
            let original = Plan {
                tables: BTreeMap::from([(
                    100_000,
                    Layout {
                        physical: vec![100_000],
                        spans: replicas.clone(),
                    },
                )]),
                ..Default::default()
            };
            let mut scheduler = Scheduler::default();
            let mut regions = Vec::new();
            for (i, count) in counts.iter().enumerate() {
                for j in 0..*count {
                    regions.push(Span {
                        table_id: 100_000,
                        start: key(i * 1000 + j * 1000 / count),
                        end: key(i * 1000 + (j + 1) * 1000 / count),
                    });
                }
                scheduler.histories.insert(
                    i.to_string(),
                    History {
                        bytes: 0,
                        traffic: [(rates[i] * scale) as f64; 3],
                        samples: 3,
                        heat: traffic::Heat::default(),
                    },
                );
            }
            scheduler.regions.insert(100_000, regions);
            let statuses = replicas
                .iter()
                .enumerate()
                .map(|(i, replica)| Status {
                    table: 100_000,
                    replica: replica.id.clone(),
                    checkpoint,
                    bytes: rates[i] * scale * PERIOD.as_secs(),
                    working: true,
                })
                .collect::<Vec<_>>();
            let policy = Split {
                tuning: Tuning {
                    balance_score_threshold: 1,
                    min_traffic_percentage: 0.8,
                    max_traffic_percentage: 1.2,
                    ..Default::default()
                },
                threshold: 10,
                per_span: 10,
                write_threshold: 1000 * scale as usize,
                check_splittable: true,
            };
            let nodes = vec![
                ("node1".into(), String::new()),
                ("node2".into(), String::new()),
            ];
            let next = scheduler
                .plan(&policy, &original, &statuses, &nodes, now)
                .unwrap();
            if let Some(index) = moved {
                let next = next.expect("the complete planner must produce exactly one move");
                let mut expected = original.clone();
                expected.tables.get_mut(&100_000).unwrap().spans[index].capture = "node2".into();
                assert!(
                    next == expected,
                    "only the original 800-byte span may move to node2"
                );
                assert!(next.merges.is_empty());
            } else {
                assert!(
                    next.is_none(),
                    "balanced original inputs must not create an operation"
                );
            }
        }
    }

    #[test]
    fn region_policy_matches_native_checker_decisions_and_gates() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/adaptive-scheduler-native.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let owners = case["owners"].as_array().unwrap();
            let counts = case["regions"].as_array().unwrap();
            let replicas = owners
                .iter()
                .enumerate()
                .map(|(i, owner)| Replica {
                    id: i.to_string(),
                    capture: owner.as_str().unwrap().into(),
                    span: Span {
                        table_id: 100,
                        start: key(i * 1000),
                        end: key((i + 1) * 1000),
                    },
                })
                .collect::<Vec<_>>();
            let original = Plan {
                tables: BTreeMap::from([(
                    100,
                    Layout {
                        physical: vec![100],
                        spans: replicas.clone(),
                    },
                )]),
                ..Default::default()
            };
            let mut scheduler = Scheduler::default();
            let mut regions = Vec::new();
            for (i, count) in counts.iter().enumerate() {
                let count = count.as_u64().unwrap() as usize;
                for j in 0..count {
                    regions.push(Span {
                        table_id: 100,
                        start: key(i * 1000 + j * 1000 / count),
                        end: key(i * 1000 + (j + 1) * 1000 / count),
                    });
                }
                scheduler.histories.insert(
                    i.to_string(),
                    History {
                        bytes: 0,
                        traffic: [1.; 3],
                        samples: 3,
                        heat: traffic::Heat::default(),
                    },
                );
            }
            scheduler.regions.insert(100, regions);
            let nodes = case["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|n| (n.as_str().unwrap().to_string(), String::new()))
                .collect::<Vec<_>>();
            let now = 100_000_u64 << 18;
            let checkpoint = (100_000 - case["lag"].as_u64().unwrap() * 1000) << 18;
            let statuses = replicas
                .iter()
                .enumerate()
                .map(|(i, r)| Status {
                    table: 100,
                    replica: r.id.clone(),
                    checkpoint,
                    bytes: 0,
                    working: !(case["unavailable"] == true && i == 0),
                })
                .collect::<Vec<_>>();
            for expected in case["checks"].as_array().unwrap() {
                scheduler.last = Some(Instant::now() - PERIOD);
                let next = scheduler
                    .plan(
                        &Split {
                            tuning: Default::default(),
                            check_splittable: true,
                            threshold: case["threshold"].as_u64().unwrap() as usize,
                            per_span: 10,
                            write_threshold: 0,
                        },
                        &original,
                        &statuses,
                        &nodes,
                        now,
                    )
                    .unwrap();
                let mut ops = Vec::new();
                if let Some(plan) = next {
                    let layout = &plan.tables[&100];
                    let mut merged = plan
                        .merges
                        .iter()
                        .map(|(id, parents)| {
                            (
                                layout
                                    .spans
                                    .iter()
                                    .find(|r| {
                                        crate::span_sink::identity(100, &r.id, &r.span) == *id
                                    })
                                    .unwrap()
                                    .span
                                    .start
                                    .clone(),
                                parents,
                            )
                        })
                        .collect::<Vec<_>>();
                    merged.sort_by(|a, b| a.0.cmp(&b.0));
                    for (_, parents) in merged {
                        ops.push(json!({"op":"merge","parents":parents.iter().map(|p|p.id.parse::<usize>().unwrap()).collect::<Vec<_>>()}));
                    }
                    for (i, old) in replicas.iter().enumerate() {
                        let split = layout
                            .spans
                            .iter()
                            .filter(|r| {
                                r.id != old.id
                                    && !plan.merges.contains_key(&crate::span_sink::identity(
                                        100, &r.id, &r.span,
                                    ))
                                    && r.span.start >= old.span.start
                                    && r.span.end <= old.span.end
                            })
                            .count();
                        if split > 1 {
                            ops.push(json!({"op":"split","span":i,"count":split}));
                        }
                    }
                    let mut sorted = layout.spans.clone();
                    sorted.sort_by(|a, b| a.span.start.cmp(&b.span.start));
                    assert_eq!(sorted[0].span.start, replicas[0].span.start);
                    assert_eq!(
                        sorted.last().unwrap().span.end,
                        replicas.last().unwrap().span.end
                    );
                    assert!(sorted.windows(2).all(|r| r[0].span.end == r[1].span.start));
                }
                assert_eq!(json!(ops), *expected, "{}", case["name"]);
            }
        }
    }
