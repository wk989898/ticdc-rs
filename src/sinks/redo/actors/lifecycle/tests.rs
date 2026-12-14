    use super::*;
    fn writer() -> Work {
        Work {
            kind: Kind::Writer,
            archive: "archive".into(),
            owner: "7:managed:c:f/redo/g".into(),
            source: 7,
            parent: "7:managed:c:f".into(),
            parent_epoch: 10,
            coordinator: "owner".into(),
            coordinator_epoch: 3,
            capture: "a".into(),
            address: "a:8300".into(),
            downstream: String::new(),
            shape: Shape {
                table: 42,
                replica: "replica".into(),
                span: Some(crate::source::Span {
                    table_id: 42,
                    start: vec![1],
                    end: vec![2],
                }),
            },
            layout_revision: 20,
            discovery: None,
        }
    }
    #[test]
    fn coordinator_fencing_retains_same_generation_queues_but_pause_revokes_them() {
        let work = writer();
        let root = json!({"run":false,"entry":{"state":"normal","generation":"g",
            "redo":{"level":"eventual"}},"binding":{"cluster_id":7}});
        assert!(work.retained_by_parent(&root));
        for state in ["stopped", "removing", "failed", "finished"] {
            let mut paused = root.clone();
            paused["entry"]["state"] = json!(state);
            assert!(!work.retained_by_parent(&paused), "{state}");
        }
        for (field, replacement) in [
            ("generation", json!("new-generation")),
            ("redo", json!({"level":"none"})),
        ] {
            let mut replaced = root.clone();
            replaced["entry"][field] = replacement;
            assert!(!work.retained_by_parent(&replaced), "{field}");
        }
        let mut other_source = root.clone();
        other_source["binding"]["cluster_id"] = json!(8);
        assert!(!work.retained_by_parent(&other_source));
        assert!(!work.retained_by_parent(&Value::Null));
    }
    #[test]
    fn writer_birth_is_independent_of_delivery_epochs_but_bound_to_physical_identity() {
        let work = writer();
        let mut next = work.clone();
        next.parent_epoch = 30;
        next.coordinator = "new-owner".into();
        next.coordinator_epoch = 25;
        next.layout_revision = 40;
        next.address = "a:8301".into();
        next.discovery = Some(crate::redo::discovery::Stage {
            descriptor_revision: 12,
            session_revision: 13,
            layout_revision: 14,
            discovered_ts: 100,
        });
        assert!(work.same_writer(&next));
        for field in [
            "kind",
            "archive",
            "owner",
            "source",
            "parent",
            "capture",
            "downstream",
            "shape",
        ] {
            let mut changed = serde_json::to_value(&next).unwrap();
            changed[field] = match field {
                "kind" => json!("replay"),
                "source" => json!(8),
                "shape" => json!({"table":42,"replica":"other","span":next.shape.span}),
                _ => json!("other"),
            };
            assert!(
                !work.same_writer(&serde_json::from_value(changed).unwrap()),
                "{field}"
            );
        }
    }
    #[test]
    fn accepted_create_reports_no_data_progress_or_delivery_credentials() {
        let mut work = writer();
        work.downstream = "mysql://user:secret@db".into();
        let value = report(&work.role().unwrap(), &work, 20, 10);
        assert_eq!(value["instance"], 10);
        assert_eq!(value["revision"], 20);
        for field in [
            "checkpoint",
            "bytes",
            "downstream",
            "authority",
            "sql_connection_reuses",
        ] {
            assert!(value.get(field).is_none(), "{field}");
        }
        assert!(!value.to_string().contains("secret"));
    }
