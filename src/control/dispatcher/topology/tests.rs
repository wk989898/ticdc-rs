    use super::*;
    #[test]
    fn mq_delivery_move_preserves_its_compare_and_requires_one_live_capture() {
        let replica = |id: &str, start, end| Replica {
            id: id.into(),
            capture: "b".into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        };
        let mut layout = Layout {
            physical: vec![42],
            spans: vec![replica("left", 1, 2), replica("right", 2, 3)],
        };
        let captures = vec![
            ("a".into(), "node-a:8300".into()),
            ("b".into(), "node-b:8301".into()),
        ];
        let movement = DeliveryMove::new(&layout, &captures, 17).unwrap();
        let recovered: DeliveryMove =
            serde_json::from_slice(&serde_json::to_vec(&movement).unwrap()).unwrap();
        assert_eq!(recovered, movement);
        assert_eq!(recovered.revision, 17);
        assert_eq!(
            serde_json::from_slice::<Value>(&recovered.encoded().unwrap()).unwrap(),
            json!({"capture":"b","address":"node-b:8301"})
        );
        assert!(DeliveryMove::new(&layout, &captures[..1], 17).is_err());
        layout.spans[1].capture = "a".into();
        assert!(DeliveryMove::new(&layout, &captures, 17).is_err());
        layout.spans.clear();
        assert!(DeliveryMove::new(&layout, &captures, 17).is_err());
    }

    #[test]
    fn a_pending_cancellation_supersedes_its_earlier_layout_success_before_cleanup() {
        let marker = Marker {
            table: 42,
            id: "merge".into(),
        };
        let results = BTreeMap::from([(42, marker.id.clone())]);
        let mut pending = Pending::default();
        let mut aborted = BTreeMap::new();
        assert!(completion(&marker, &pending, &aborted, &results).unwrap());
        pending.transitions.insert(
            42,
            Transition {
                id: marker.id.clone(),
                table: 42,
                kind: "merge".into(),
                source_only: false,
                delivery: None,
                before: None,
                after: None,
                old: vec![],
                merges: BTreeMap::new(),
                abort: None,
            },
        );
        assert!(!completion(&marker, &pending, &aborted, &results).unwrap());
        pending.transitions.get_mut(&42).unwrap().abort = Some(Abort {
            reason: "origin removed".into(),
            restore: None,
        });
        assert!(completion(&marker, &pending, &aborted, &results)
            .unwrap_err()
            .to_string()
            .contains("origin removed"));
        pending.transitions.clear();
        aborted.insert(marker.id.clone(), "origin removed".into());
        assert!(completion(&marker, &pending, &aborted, &results).is_err());
        aborted.clear();
        aborted.insert("unrelated".into(), "other operation".into());
        assert!(completion(&marker, &pending, &aborted, &results).unwrap());
    }
    #[test]
    fn recovered_intent_retires_moved_and_split_instances_but_keeps_unchanged_ranges() {
        let replica = |id: &str, capture: &str, start, end| Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        };
        let kept = replica("kept", "node-a", 0, 10);
        let moved = replica("moved", "node-a", 10, 20);
        let split = replica("split", "node-b", 20, 40);
        let before = Layout {
            physical: vec![42],
            spans: vec![kept.clone(), moved.clone(), split.clone()],
        };
        let after = Layout {
            physical: vec![42],
            spans: vec![
                kept,
                replica("moved", "node-c", 10, 20),
                replica("left", "node-b", 20, 30),
                replica("right", "node-b", 30, 40),
            ],
        };
        let pending = Pending {
            parent: 100,
            transitions: BTreeMap::from([(
                42,
                Transition {
                    id: "operation".into(),
                    table: 42,
                    kind: "replace".into(),
                    source_only: false,
                    delivery: None,
                    old: before.spans.clone(),
                    before: Some(before),
                    after: Some(after),
                    merges: BTreeMap::new(),
                    abort: None,
                },
            )]),
        };
        let recovered: Pending =
            serde_json::from_slice(&serde_json::to_vec(&pending).unwrap()).unwrap();
        assert_eq!(recovered, pending);
        let expected = [moved, split]
            .into_iter()
            .map(|old| {
                (
                    old.capture,
                    format!(
                        "{}/span/{}",
                        slot("feed"),
                        crate::span_sink::identity(42, &old.id, &old.span)
                    ),
                )
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(recovered.transitions[&42].retiring("feed"), expected);
    }
