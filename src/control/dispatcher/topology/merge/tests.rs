    use super::*;
    #[test]
    fn committed_merge_keeps_its_exact_child_and_parent_geometry_until_activation() {
        let transition = transition();
        let (child, parents) = children(&transition).unwrap().pop().unwrap();
        let command = Command {
            feed: "7:managed:controller:feed".into(),
            source: 7,
            operation: transition.id.clone(),
            origin_parent: 10,
            parent: 40,
            coordinator: "coordinator".into(),
            coordinator_epoch: 5,
            route: crate::span_sink::Route {
                table: 42,
                replica: child.id,
                span: child.span,
                capture: child.capture,
                layout_revision: 50,
                catalog_revision: 9,
                hint_revision: None,
            },
            parents: parents
                .into_iter()
                .map(|replica| Parent {
                    replica,
                    instance: 20,
                    checkpoint: 50,
                })
                .collect(),
        };
        let mut plan = Plan {
            tables: BTreeMap::from([(42, transition.after.unwrap())]),
            merges: transition.merges,
        };
        assert!(command.member(&plan));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = "foreign".into();
        assert!(!command.member(&plan));
        plan.tables.get_mut(&42).unwrap().spans[0].capture = command.route.capture.clone();
        plan.merges.get_mut(&command.route.id()).unwrap().reverse();
        assert!(!command.member(&plan));
    }
    pub(super) fn transition() -> Transition {
        let replica = |id: &str, capture: &str, start, end| Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        };
        let left = replica("left", "a", 1, 2);
        let right = replica("right", "b", 2, 3);
        let child = replica("merged", "a", 1, 3);
        Transition {
            id: "operation".into(),
            table: 42,
            kind: "merge".into(),
            source_only: false,
            delivery: None,
            before: Some(Layout {
                physical: vec![42],
                spans: vec![left.clone(), right.clone()],
            }),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![child.clone()],
            }),
            old: vec![left.clone(), right.clone()],
            merges: BTreeMap::from([(
                crate::span_sink::identity(42, &child.id, &child.span),
                vec![left, right],
            )]),
            abort: None,
        }
    }
    #[test]
    fn mq_merge_recovers_source_geometry_without_sql_parent_or_child_actors() {
        let mut source = transition();
        // Previous SQL journals remain SQL operations when the new flag is
        // absent. Losing this distinction on recovery would wait forever for
        // MQ SQL parent actors that never existed.
        let mut legacy = serde_json::to_value(&source).unwrap();
        legacy.as_object_mut().unwrap().remove("source_only");
        let legacy: Transition = serde_json::from_value(legacy).unwrap();
        assert!(!legacy.source_only);
        assert_eq!(children(&legacy).unwrap().len(), 1);
        assert_eq!(legacy.retiring("feed").len(), 2);

        source.source_only = true;
        source.merges.clear();
        let saved = serde_json::to_vec(&source).unwrap();
        let recovered: Transition = serde_json::from_slice(&saved).unwrap();
        assert_eq!(recovered, source);
        assert_eq!(recovered.old.len(), 2);
        assert_eq!(recovered.after.as_ref().unwrap().spans.len(), 1);
        assert!(children(&recovered).unwrap().is_empty());
        assert!(recovered.retiring("feed").is_empty());
        // The same geometry still needs its real parent proofs under SQL.
        source.source_only = false;
        assert!(children(&source).is_err());
    }

    #[test]
    fn merge_requires_actual_parent_births_and_uses_their_minimum_checkpoint() {
        let transition = transition();
        let (child, parents) = children(&transition).unwrap().pop().unwrap();
        let feed = "7:managed:controller:feed";
        let inventory=parents.iter().enumerate().map(|(i,p)|(p.capture.clone(),json!({"capture_id":p.capture,"spans":[{"feed":feed,"role":format!("{}/span/{}",slot(feed),crate::span_sink::identity(42,&p.id,&p.span)),"table":42,"capture":p.capture,"span":p.span,"instance":20+i,"checkpoint":70-i*20,"state":"idle"}]}))).collect::<BTreeMap<_,_>>();
        let actual = super::parents(feed, 42, &parents, &inventory).unwrap();
        let command = Command {
            feed: feed.into(),
            source: 7,
            operation: transition.id.clone(),
            origin_parent: 10,
            parent: 10,
            coordinator: "coordinator".into(),
            coordinator_epoch: 5,
            route: crate::span_sink::Route {
                table: 42,
                replica: child.id,
                span: child.span,
                capture: child.capture,
                layout_revision: 8,
                catalog_revision: 9,
                hint_revision: None,
            },
            parents: actual,
        };
        let pending = Pending {
            parent: 10,
            transitions: BTreeMap::from([(42, transition)]),
        };
        command.validate(&pending).unwrap();
        let ticket = command.ticket(30).unwrap();
        ticket.validate(7, feed, "a").unwrap();
        assert_eq!(ticket.action, Action::Merge);
        assert_eq!(ticket.checkpoint, 50);
        assert_eq!(ticket.start.ts, 50);
        let mut invalid = inventory.clone();
        invalid.get_mut("b").unwrap()["spans"][0]["schema"] = json!({"discovered_ts":100});
        assert!(super::parents(feed, 42, &parents, &invalid)
            .unwrap_err()
            .is::<ParentsNotReady>());
        invalid.get_mut("b").unwrap()["spans"][0]
            .as_object_mut()
            .unwrap()
            .remove("schema");
        invalid.get_mut("b").unwrap()["spans"][0]["checkpoint"] = json!(0);
        assert!(!super::parents(feed, 42, &parents, &invalid)
            .unwrap_err()
            .is::<ParentsNotReady>());
        let mut absent = inventory;
        absent.get_mut("b").unwrap()["spans"] = json!([]);
        assert!(super::parents(feed, 42, &parents, &absent)
            .unwrap_err()
            .is::<ParentsNotReady>());
    }
    #[test]
    fn recovered_merge_rejects_changed_operation_or_parent_geometry() {
        let mut original = transition();
        assert_eq!(children(&original).unwrap().len(), 1);
        let id = original.merges.keys().next().unwrap().clone();
        original.merges.get_mut(&id).unwrap()[1].span.start = vec![0];
        assert!(children(&original).is_err());
        let original = transition();
        let (child, parents) = children(&original).unwrap().pop().unwrap();
        let command = Command {
            feed: "7:managed:controller:feed".into(),
            source: 7,
            operation: "obsolete".into(),
            origin_parent: 10,
            parent: 40,
            coordinator: "coordinator".into(),
            coordinator_epoch: 5,
            route: crate::span_sink::Route {
                table: 42,
                replica: child.id,
                span: child.span,
                capture: child.capture,
                layout_revision: 8,
                catalog_revision: 9,
                hint_revision: None,
            },
            parents: parents
                .into_iter()
                .map(|replica| Parent {
                    replica,
                    instance: 20,
                    checkpoint: 50,
                })
                .collect(),
        };
        assert!(command
            .validate(&Pending {
                parent: 40,
                transitions: BTreeMap::from([(42, original)])
            })
            .is_err());
    }
