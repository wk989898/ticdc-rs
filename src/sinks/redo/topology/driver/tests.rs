    use super::*;

    #[test]
    fn redo_merge_admission_waits_for_both_real_parent_instances() {
        let replicas = [0_u8, 10].map(|start| Replica {
            id: format!("parent-{start}"),
            capture: "capture".into(),
            span: crate::source::Span {
                table_id: 42,
                start: vec![start],
                end: vec![start + 10],
            },
        });
        let operation = Operation {
            id: "merge".into(),
            table: 42,
            kind: "merge".into(),
            before: Some(Layout {
                physical: vec![42],
                spans: replicas.to_vec(),
            }),
            after: Some(Layout {
                physical: vec![42],
                spans: vec![Replica {
                    id: "child".into(),
                    capture: "capture".into(),
                    span: crate::source::Span {
                        table_id: 42,
                        start: vec![0],
                        end: vec![20],
                    },
                }],
            }),
            parents: BTreeMap::new(),
        };
        operation.children().unwrap();
        let items = replicas
            .iter()
            .enumerate()
            .map(|(index, replica)| {
                json!({
                    "kind":"writer", "namespace":"feed", "state":"ready",
                    "shape":{"table":42,"replica":replica.id,"span":replica.span},
                    "instance":index + 11
                })
            })
            .collect::<Vec<_>>();
        let mut observed = BTreeMap::from([("capture".into(), json!({"items":items}))]);
        observed.get_mut("capture").unwrap()["items"][1]["state"] = json!("creating");
        let error = parents("feed", &operation, &replicas, &observed).unwrap_err();
        assert!(error.is::<MergeParentsInitializing>());
        observed.get_mut("capture").unwrap()["items"][1]["state"] = json!("ready");
        let admitted = parents("feed", &operation, &replicas, &observed).unwrap();
        assert_eq!(
            admitted.iter().map(|p| p.instance).collect::<Vec<_>>(),
            vec![11, 12]
        );
        assert_eq!(
            admitted.iter().map(|p| &p.replica).collect::<Vec<_>>(),
            replicas.iter().collect::<Vec<_>>()
        );
        observed.get_mut("capture").unwrap()["items"][1]["instance"] = json!(0);
        let error = parents("feed", &operation, &replicas, &observed).unwrap_err();
        assert!(!error.is::<MergeParentsInitializing>());
        assert_eq!(error.to_string(), "redo parent instance absent");
    }
