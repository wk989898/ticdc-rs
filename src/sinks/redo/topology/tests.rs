    use super::*;
    fn replica(id: &str, capture: &str, start: u8, end: u8) -> Replica {
        Replica {
            id: id.into(),
            capture: capture.into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![end],
            },
        }
    }
    fn admitted_merge() -> (Pending, Command) {
        let left = replica("left", "a", 0, 10);
        let right = replica("right", "b", 10, 20);
        let child = replica("child", "c", 0, 20);
        let parents = vec![
            Parent {
                replica: left.clone(),
                instance: 11,
            },
            Parent {
                replica: right.clone(),
                instance: 12,
            },
        ];
        let operation = Operation {
            id: "admitted".into(),
            table: 42,
            kind: "merge".into(),
            before: Some(Layout {
                physical: vec![42],
                spans: vec![left, right],
            }),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![child.clone()],
            }),
            parents: BTreeMap::from([(child.id.clone(), parents.clone())]),
        };
        let work: actors::Work = serde_json::from_value(json!({
            "kind":"writer","archive":"archive","owner":"7:managed:c:f/redo/g","source":7,
            "parent":"7:managed:c:f","parent_epoch":20,"coordinator":"owner","coordinator_epoch":5,
            "capture":child.capture,"address":"c:8300","downstream":"","layout_revision":7,
            "shape":{"table":42,"replica":child.id,"span":child.span}
        }))
        .unwrap();
        (
            Pending {
                owner: work.owner.clone(),
                operations: BTreeMap::from([(42, operation)]),
            },
            Command {
                work,
                action: Action::Merge,
                operation: "admitted".into(),
                origin_parent: 10,
                pending_revision: 30,
                actor_revision: 0,
                instance: 0,
                retirement: None,
                parents,
            },
        )
    }
    #[test]
    fn replacement_intent_reuses_only_the_completed_close_of_the_same_assignment() {
        let (mut pending, mut closed) = admitted_merge();
        let parent = closed.parents.remove(0);
        closed.parents.clear();
        closed.action = Action::Close;
        closed.work.capture = parent.replica.capture;
        closed.work.shape.replica = parent.replica.id;
        closed.work.shape.span = Some(parent.replica.span);
        closed.actor_revision = 25;
        closed.instance = parent.instance;
        closed.matches(&pending).unwrap();

        let mut next = closed.clone();
        next.operation = "replacement".into();
        pending.operations.get_mut(&42).unwrap().id = next.operation.clone();
        next.instance = 0;
        next.pending_revision += 1;
        next.matches(&pending).unwrap();
        assert!(closed.matches(&pending).is_err());
        assert!(next.reuses_closed_writer(&closed, true, parent.instance));
        assert!(!next.reuses_closed_writer(&closed, false, parent.instance));
        assert!(!next.reuses_closed_writer(&closed, true, parent.instance + 1));
        next.instance = parent.instance + 1;
        assert!(!next.reuses_closed_writer(&closed, true, parent.instance));
        next.instance = parent.instance;
        assert!(next.reuses_closed_writer(&closed, true, parent.instance));
        next.actor_revision += 1;
        assert!(!next.reuses_closed_writer(&closed, true, parent.instance));
        next.actor_revision -= 1;
        next.work.layout_revision += 1;
        assert!(!next.reuses_closed_writer(&closed, true, parent.instance));
        next.work.layout_revision -= 1;
        next.pending_revision = closed.pending_revision;
        assert!(!next.reuses_closed_writer(&closed, true, parent.instance));
    }
    #[test]
    fn admitted_merge_commands_require_the_exact_physical_parent_snapshot() {
        let (mut pending, mut command) = admitted_merge();
        command.matches(&pending).unwrap();
        command.parents[0].instance += 1;
        assert!(command.matches(&pending).is_err());
        command.parents[0].instance -= 1;
        pending
            .operations
            .get_mut(&42)
            .unwrap()
            .parents
            .get_mut("child")
            .unwrap()[0]
            .instance = 0;
        assert!(command.matches(&pending).is_err());

        let (mut pending, command) = admitted_merge();
        let operation = pending.operations.get_mut(&42).unwrap();
        let parents = operation.parents.remove("child").unwrap();
        operation.parents.insert("foreign-child".into(), parents);
        assert!(command.matches(&pending).is_err());

        let (mut pending, command) = admitted_merge();
        pending
            .operations
            .get_mut(&42)
            .unwrap()
            .parents
            .get_mut("child")
            .unwrap()[0]
            .replica
            .capture = "another-origin".into();
        assert!(command.matches(&pending).is_err());
    }
    #[test]
    fn merge_admission_snapshots_survive_recovery_and_legacy_intents_keep_their_wire_shape() {
        let (pending, command) = admitted_merge();
        let mut bytes = serde_json::to_value(&pending).unwrap();
        let recovered: Pending = serde_json::from_value(bytes.clone()).unwrap();
        assert_eq!(recovered.operations[&42], pending.operations[&42]);
        command.matches(&recovered).unwrap();

        bytes["operations"]["42"]
            .as_object_mut()
            .unwrap()
            .remove("parents");
        let legacy: Pending = serde_json::from_value(bytes.clone()).unwrap();
        assert!(legacy.operations[&42]
            .admitted_parents("child")
            .unwrap()
            .is_none());
        command.matches(&legacy).unwrap();
        assert_eq!(serde_json::to_value(legacy).unwrap(), bytes);
    }
    #[test]
    fn a_move_retires_only_changed_physical_instances_and_a_merge_requires_exact_adjacent_parents()
    {
        let left = replica("left", "a", 0, 10);
        let right = replica("right", "a", 10, 20);
        let keep = replica("keep", "b", 20, 30);
        let before = Layout {
            physical: vec![42],
            spans: vec![left.clone(), right.clone(), keep.clone()],
        };
        let mut op = Operation {
            id: "op".into(),
            table: 42,
            kind: "move".into(),
            before: Some(before.clone()),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![replica("left", "c", 0, 10), right.clone(), keep.clone()],
            }),
            parents: BTreeMap::new(),
        };
        assert_eq!(op.retiring(), vec![left.clone()]);
        op.kind = "merge".into();
        op.after = Some(Layout {
            physical: vec![42],
            spans: vec![replica("merged", "a", 0, 20), keep],
        });
        assert_eq!(op.children().unwrap()[0].1, vec![left, right]);
        op.before.as_mut().unwrap().spans[1].span.start = vec![11];
        assert!(op.children().is_err());
    }
    #[test]
    fn retries_reuse_accepted_geometry_only_for_the_same_physical_operation_and_target() {
        let before = Layout {
            physical: vec![42],
            spans: vec![replica("left", "a", 0, 10), replica("right", "a", 10, 20)],
        };
        let mut op = Operation {
            id: "accepted".into(),
            table: 42,
            kind: "merge".into(),
            before: Some(before),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![replica("child", "a", 0, 20)],
            }),
            parents: BTreeMap::new(),
        };
        assert!(op.accepts(42, "merge", None).unwrap());
        assert!(!op.accepts(43, "merge", None).unwrap());
        assert!(!op.accepts(42, "split", None).unwrap());
        op.kind = "move".into();
        op.after.as_mut().unwrap().spans[0].capture = "b".into();
        assert!(op.accepts(42, "move", Some("b")).unwrap());
        assert!(!op.accepts(42, "move", Some("c")).unwrap());
    }
