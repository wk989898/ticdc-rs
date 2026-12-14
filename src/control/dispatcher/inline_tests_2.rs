#[cfg(test)]
#[test]
fn range_replication_starts_preserve_safe_mode_and_full_ddl_context() {
    let route = crate::span_sink::Route {
        table: 12,
        replica: "partition-range".into(),
        span: crate::source::Span {
            table_id: 34,
            start: vec![1],
            end: vec![2],
        },
        capture: "capture".into(),
        layout_revision: 7,
        catalog_revision: 8,
        hint_revision: None,
    };
    let rows = Operation::Span {
        route: route.clone(),
        memory: 4096,
        block: None,
    };
    let mut starts = BTreeMap::from([(12, 100), (34, 200), (56, 300)]);
    let own = rows.replication_starts(&starts);
    let mut writer = crate::sql_writer::Writer::default();
    for forced in [false, true] {
        for commit in [89, 90, 99, 100, 101, 199, 200, 201] {
            assert_eq!(
                writer.safe(forced, commit, own.get(&12).copied().unwrap_or(90)),
                writer.safe(forced, commit, starts.get(&12).copied().unwrap_or(90))
            );
        }
    }
    // A new table or another partition's timestamp cannot change this role's
    // durable value or safe-mode boundary.
    let serialized = serde_json::to_vec(&own).unwrap();
    starts.extend((13..1013).filter(|id| *id != 12).map(|id| (id, 999)));
    assert_eq!(
        serialized,
        serde_json::to_vec(&rows.replication_starts(&starts)).unwrap()
    );
    for block in [Some(false), Some(true)] {
        let participant = Operation::Span {
            route: route.clone(),
            memory: 4096,
            block,
        };
        assert_eq!(participant.replication_starts(&starts), starts);
    }
    for operation in [
        Operation::Rows,
        Operation::PulsarWindow {
            tables: vec![12, 56],
            placements: vec![],
        },
        Operation::KafkaWindow {
            tables: vec![12, 56],
            placements: vec![],
        },
        Operation::Parallel {
            writer: 1,
            commits: vec![100],
            target: "capture".into(),
            cache: 1,
            memory: 4096,
        },
        Operation::Ddl {
            job: json!({}),
            witness: None,
            replay: true,
        },
    ] {
        assert_eq!(operation.replication_starts(&starts), starts);
    }
    starts.remove(&12);
    let missing = rows.replication_starts(&starts);
    assert!(missing.is_empty());
    assert!(writer.safe(false, 89, missing.get(&12).copied().unwrap_or(90)));
    assert!(!writer.safe(false, 90, missing.get(&12).copied().unwrap_or(90)));
    writer.duplicate("replication-start-test");
    assert!(writer.safe(false, 1000, missing.get(&12).copied().unwrap_or(90)));
}
#[cfg(test)]
#[test]
fn kafka_catalog_windows_keep_backend_and_legacy_wire_boundaries() {
    let kafka = crate::mq::Spec::Kafka(
        crate::kafka::Spec::parse("kafka://127.0.0.1:9092/windows", vec![]).unwrap(),
    );
    let pulsar = crate::mq::Spec::Pulsar(
        crate::pulsar::Spec::parse(
            "pulsar://127.0.0.1:6650/windows?protocol=canal-json",
            vec![],
        )
        .unwrap(),
    );
    for (operation, kind, own, other) in [
        (
            Operation::KafkaWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
            "kafka_window",
            &kafka,
            &pulsar,
        ),
        (
            Operation::PulsarWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
            "pulsar_window",
            &pulsar,
            &kafka,
        ),
    ] {
        let wire = serde_json::to_vec(&operation).unwrap();
        let decoded: Operation = serde_json::from_slice(&wire).unwrap();
        assert!(decoded == operation);
        assert_eq!(
            serde_json::from_slice::<Value>(&wire).unwrap()["kind"],
            kind
        );
        assert_eq!(decoded.window_tables(), Some(&vec![12, 56]));
        assert!(decoded.mq_rows() && decoded.window_sink(Some(own)));
        assert!(!decoded.window_sink(Some(other)) && !decoded.window_sink(None));
        assert_eq!(
            decoded.replication_starts(&BTreeMap::from([(12, 100), (56, 200)])),
            BTreeMap::from([(12, 100), (56, 200)])
        );
    }
    assert!(Operation::Rows.window_tables().is_none());
}

#[cfg(test)]
#[test]
fn storage_catalog_windows_reject_foreign_backends_and_keep_full_replication_starts() {
    let kafka = crate::mq::Spec::Kafka(
        crate::kafka::Spec::parse("kafka://127.0.0.1:9092/windows", vec![]).unwrap(),
    );
    let pulsar = crate::mq::Spec::Pulsar(
        crate::pulsar::Spec::parse(
            "pulsar://127.0.0.1:6650/windows?protocol=canal-json",
            vec![],
        )
        .unwrap(),
    );
    for protocol in ["csv", "canal-json"] {
        let storage = crate::mq::Spec::Storage(
            crate::storage::Spec::parse(&format!(
                "file:///tmp/storage-windows?protocol={protocol}"
            ))
            .unwrap(),
        );
        let operation = Operation::StorageWindow {
            tables: vec![12, 56],
            placements: vec![],
        };
        let wire = serde_json::to_vec(&operation).unwrap();
        let restored: Operation = serde_json::from_slice(&wire).unwrap();
        assert!(restored == operation);
        assert_eq!(
            serde_json::from_slice::<Value>(&wire).unwrap()["kind"],
            "storage_window"
        );
        assert_eq!(restored.window_tables(), Some(&vec![12, 56]));
        assert!(restored.mq_rows() && restored.window_sink(Some(&storage)));
        for foreign in [Some(&kafka), Some(&pulsar), None] {
            assert!(!restored.window_sink(foreign));
        }
        for foreign in [
            Operation::KafkaWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
            Operation::PulsarWindow {
                tables: vec![12, 56],
                placements: vec![],
            },
        ] {
            assert!(!foreign.window_sink(Some(&storage)));
        }
        let starts = BTreeMap::from([(12, 100), (56, 200)]);
        assert_eq!(restored.replication_starts(&starts), starts);
        assert_eq!(lane_key("feed", &restored), slot("feed"));
    }
}

#[cfg(test)]
#[test]
fn storage_windows_bind_mixed_placements_and_reject_incomplete_or_stale_manifests() {
    let operation = Operation::StorageWindow {
        tables: vec![12, 56, 78],
        placements: vec![17, 0, 29],
    };
    let wire = serde_json::to_vec(&operation).unwrap();
    let restored: Operation = serde_json::from_slice(&wire).unwrap();
    assert!(restored == operation);
    let bindings = vec![
        (hint("feed", 12), 17),
        (hint("feed", 56), 0),
        (hint("feed", 78), 29),
    ];
    for (primary, revision) in [(12, 17), (56, 0), (78, 29)] {
        assert_eq!(
            restored.window_bindings("feed", primary, revision).unwrap(),
            bindings
        );
        assert!(restored
            .window_bindings("feed", primary, revision + 1)
            .is_err());
    }
    assert!(restored.window_bindings("feed", 99, 0).is_err());
    for placements in [vec![17, 0], vec![17, 0, 29, 0], vec![17, u64::MAX, 29]] {
        assert!(Operation::StorageWindow {
            tables: vec![12, 56, 78],
            placements
        }
        .window_bindings("feed", 12, 17)
        .is_err());
    }
    let legacy: Operation =
        serde_json::from_value(json!({"kind":"storage_window", "tables":[12,56]})).unwrap();
    assert_eq!(
        legacy.window_bindings("feed", 12, 0).unwrap(),
        vec![(hint("feed", 12), 0), (hint("feed", 56), 0)]
    );
    assert!(legacy.window_bindings("feed", 12, 17).is_err());
    for broker in [
        Operation::KafkaWindow {
            tables: vec![12, 56],
            placements: vec![],
        },
        Operation::PulsarWindow {
            tables: vec![12, 56],
            placements: vec![],
        },
    ] {
        assert!(broker.window_bindings("feed", 12, 17).is_err());
        assert_eq!(
            broker.window_bindings("feed", 56, 0).unwrap(),
            legacy.window_bindings("feed", 56, 0).unwrap()
        );
    }
    let largest = Operation::StorageWindow {
        tables: (1..=64).collect(),
        placements: (1..=64).collect(),
    };
    assert_eq!(largest.window_bindings("feed", 64, 64).unwrap().len(), 64);
    assert_eq!(lane_key("feed", &largest), slot("feed"));
}

#[cfg(test)]
#[test]
fn broker_windows_pin_explicit_nonprimary_and_absent_placement_revisions() {
    let tables = vec![12, 56, 78];
    let placements = vec![17, 0, 29];
    for operation in [
        Operation::KafkaWindow { tables: tables.clone(), placements: placements.clone() },
        Operation::PulsarWindow { tables: tables.clone(), placements: placements.clone() },
        Operation::StorageWindow { tables: tables.clone(), placements: placements.clone() },
    ] {
        let wire = serde_json::to_vec(&operation).unwrap();
        let restored: Operation = serde_json::from_slice(&wire).unwrap();
        assert!(restored == operation);
        let expected = vec![(hint("feed",12),17),(hint("feed",56),0),(hint("feed",78),29)];
        assert_eq!(restored.window_bindings("feed", 12, 17).unwrap(), expected);
        assert_eq!(restored.window_bindings("feed", 56, 0).unwrap(), expected);
        assert!(restored.window_bindings("feed", 78, 30).is_err());
        let mut invalid = serde_json::to_value(&restored).unwrap();
        invalid["placements"] = json!([17, 0]);
        let invalid: Operation = serde_json::from_value(invalid).unwrap();
        assert!(invalid.window_bindings("feed", 12, 17).is_err());
        assert_eq!(lane_key("feed", &restored), slot("feed"));
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
async fn native_mq_broker_window_nonprimary_moves_fence_the_entire_ordered_slot() {
    let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
    let cluster = format!("mq-broker-window-{}", uuid::Uuid::new_v4());
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence = crate::presence::Presence::register(&endpoint, &cluster, "127.0.0.1:1", failed).await.unwrap();
    assert!(presence.try_lead().await.unwrap());
    let root = presence.authority().unwrap();
    for (kind, feed) in [("kafka", "window-kafka"), ("pulsar", "window-pulsar")] {
        let parent = root.assign(feed, b"maintainer".to_vec(), &root.capture_id).await.unwrap();
        let primary = root.assign(&hint(feed, 12), b"primary".to_vec(), &root.capture_id).await.unwrap().epoch;
        let other = root.assign(&hint(feed, 78), b"other".to_vec(), &root.capture_id).await.unwrap().epoch;
        let tables = vec![12, 56, 78];
        let placements = vec![primary, 0, other];
        let operation = match kind {
            "kafka" => Operation::KafkaWindow { tables, placements },
            _ => Operation::PulsarWindow { tables, placements },
        };
        let bindings = operation.window_bindings(feed, 12, primary).unwrap();
        let bound = parent.bind_assignment_revisions(&bindings).await.unwrap();
        bound.check().await.unwrap();
        root.assign(&hint(feed, 78), b"other-moved".to_vec(), &root.capture_id).await.unwrap();
        assert!(bound.check().await.is_err());
        assert!(parent.bind_assignment_revisions(&bindings).await.is_err());
        parent.check().await.unwrap();
        root.check().await.unwrap();
        // Installing a previously absent hint also invalidates the complete
        // window, even while its primary and all other placements remain valid.
        let current = root.assignment(&hint(feed, 78)).await.unwrap().unwrap().1;
        let observed = vec![(hint(feed,12),primary),(hint(feed,56),0),(hint(feed,78),current)];
        let bound = parent.bind_assignment_revisions(&observed).await.unwrap();
        root.assign(&hint(feed, 56), b"new-placement".to_vec(), &root.capture_id).await.unwrap();
        assert!(bound.check().await.is_err());
        parent.check().await.unwrap();
    }
    presence.close().await;
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires BLACKHOLE_TEST_PD pointing to an owned test PD/etcd"]
async fn native_wide_mq_window_pins_all_placements_with_atomic_move_barrier() {
    let endpoint = std::env::var("BLACKHOLE_TEST_PD").unwrap();
    let cluster = format!("wide-mq-window-{}", uuid::Uuid::new_v4());
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence = crate::presence::Presence::register(
        &endpoint, &cluster, "127.0.0.1:1", failed,
    ).await.unwrap();
    assert!(presence.try_lead().await.unwrap());
    let root = presence.authority().unwrap();
    let feed = "wide-ordered";
    let parent = root.assign(feed, b"maintainer".to_vec(), &root.capture_id).await.unwrap();
    let tables = (1..=192).collect::<Vec<i64>>();
    let target = Target {capture: root.capture_id.clone(), address:"127.0.0.1:1".into()};
    let placements = window_placements(&parent, feed, &tables).await.unwrap();
    assert_eq!(placements, vec![0;192]);
    let operation = Operation::KafkaWindow {tables:tables.clone(),placements:vec![]};
    let bindings=operation.window_bindings(feed,1,0).unwrap();
    let bound=parent.bind_assignments(&[(barrier(feed),0),(hint(feed,1),0)]).await.unwrap();
    let admitted=bind_window_revisions(&bound,&bindings).await.unwrap();
    admitted.check().await.unwrap();
    let revision=publish_table_move(&root,feed,192,&target).await.unwrap();
    let observed=root.assignment(&hint(feed,192)).await.unwrap().unwrap();
    let gate=root.assignment(&barrier(feed)).await.unwrap().unwrap();
    assert_eq!((observed.1,gate.1),(revision,revision));
    assert_eq!(gate.0,b"true");
    assert!(admitted.check().await.is_err());
    parent.check().await.unwrap();
    let cleared=root.assign(&barrier(feed),b"false".to_vec(),&root.capture_id).await.unwrap().epoch;
    let bound=parent.bind_assignments(&[(barrier(feed),cleared),(hint(feed,1),0)]).await.unwrap();
    assert!(bind_window_revisions(&bound,&bindings).await.is_err());
    let current=window_placements(&parent,feed,&tables).await.unwrap();
    assert_eq!(current[191],revision);
    assert_eq!(current.iter().filter(|r|**r!=0).count(),1);
    for operation in [
        Operation::KafkaWindow{tables:tables.clone(),placements:current.clone()},
        Operation::PulsarWindow{tables:tables.clone(),placements:current.clone()},
        Operation::StorageWindow{tables:tables.clone(),placements:current.clone()},
    ] {
        let bindings=operation.window_bindings(feed,1,0).unwrap();
        let admitted=bind_window_revisions(&bound,&bindings).await.unwrap();
        admitted.check().await.unwrap();
    }
    parent.check().await.unwrap();
    root.check().await.unwrap();
    presence.close().await;
    println!("WIDE_MQ_WINDOW_NATIVE 192 catalog_hint_revisions_verified=true atomic_nonprimary_hint_and_barrier=true stale_manifest_rejected=true");
}
