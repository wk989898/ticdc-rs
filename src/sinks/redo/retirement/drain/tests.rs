    use super::*;
    use crate::redo::{actors, ranges::Shape};
    use serde_json::Value;
    #[tokio::test]
    async fn cancelling_a_complete_private_attempt_cleans_only_before_a_possible_index_commit() {
        for may_be_indexed in [false, true] {
            let (root, table, scope, decoded) = super::super::tests::fixture();
            let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
            let written = super::super::tests::receipt(&scope, &decoded, Compression::None);
            let (_, index) = keeper
                .retain(&table, &decoded, Compression::None, written.clone())
                .unwrap();
            let directory = keeper.directory.clone();
            let certificate = directory.join("coverage.json");
            // The guard owns the entire private directory, including a fully
            // written certificate. Source verification is a separate step.
            fs::write(&certificate, b"complete private coverage").unwrap();
            let pending = root.join(format!("{}.pending", written.name));
            fs::write(&pending, &decoded).unwrap();
            let mut retention = Retention(Attempt {
                keeper: keeper.clone(),
                writes: vec![written.clone()],
                referenced: false,
            });
            if may_be_indexed {
                retention.preserve();
            }
            let (started, waiting) = tokio::sync::oneshot::channel();
            let task = tokio::spawn(async move {
                let _retention = retention;
                started.send(()).unwrap();
                std::future::pending::<()>().await;
            });
            waiting.await.unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            assert_eq!(directory.exists(), may_be_indexed);
            assert_eq!(pending.exists(), may_be_indexed);
            if may_be_indexed {
                keeper.load(&table, &written.name, &index).unwrap();
                assert_eq!(fs::read(&pending).unwrap(), decoded);
                assert_eq!(
                    fs::read(&certificate).unwrap(),
                    b"complete private coverage"
                );
            }
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn incomplete_attempt_cleanup_cannot_remove_a_successors_retained_or_native_bytes() {
        let (root, table, scope, decoded) = super::super::tests::fixture();
        let first = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = super::super::tests::receipt(&scope, &decoded, Compression::None);
        first
            .retain(&table, &decoded, Compression::None, written.clone())
            .unwrap();
        let pending = root.join(format!("{}.pending", written.name));
        fs::write(&pending, &decoded).unwrap();
        let mut next_scope = scope.clone();
        next_scope.attempt = uuid::Uuid::new_v4().to_string();
        let second = Keeper::new(&root, next_scope.clone(), &table).unwrap();
        let next = super::super::tests::receipt(&next_scope, &decoded, Compression::None);
        let (_, index) = second
            .retain(&table, &decoded, Compression::None, next.clone())
            .unwrap();
        let next_pending = root.join(format!("{}.pending", next.name));
        fs::write(&next_pending, &decoded).unwrap();
        assert_ne!(first.directory, second.directory);
        let first_path = first.directory.clone();
        drop(Attempt {
            keeper: first,
            writes: vec![written],
            referenced: false,
        });
        assert!(!first_path.exists() && !pending.exists());
        second.load(&table, &next.name, &index).unwrap();
        assert_eq!(fs::read(&next_pending).unwrap(), decoded);
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn complete_coverage_requires_source_eof_exact_identity_totals_and_every_durable_file() {
        let (root, table, scope, decoded) = super::super::tests::fixture();
        let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let fact = Fact {
            owner: scope.owner.clone(),
            archive: scope.archive.clone(),
            source: 7,
            schema: schema.clone(),
            after: 10,
            drop_ts: 30,
            descriptor_revision: 40,
            session_revision: 35,
            cursor_revision: 41,
        };
        let mut meta = Meta::new(10, json!({"owner":scope.owner,"cluster_id":7})).unwrap();
        meta.id = scope.archive.clone();
        meta.resolved = 20;
        let target = Target {
            revision: 60,
            instance: 50,
            work: actors::Work {
                kind: actors::Kind::Writer,
                archive: scope.archive.clone(),
                owner: scope.owner.clone(),
                source: 7,
                parent: "7:managed:c:f".into(),
                parent_epoch: 10,
                coordinator: "owner".into(),
                coordinator_epoch: 3,
                capture: "00000000-0000-4000-8000-000000000001".into(),
                address: "127.0.0.1:8300".into(),
                downstream: String::new(),
                shape: Shape {
                    table: table.id,
                    replica: "writer".into(),
                    span: Some(scope.span.clone()),
                },
                layout_revision: 15,
                discovery: None,
            },
        };
        let location = Location::file(&root).unwrap();
        let command = Command {
            fact_key: fact.key().unwrap(),
            fact_revision: 45,
            target: target.clone(),
            uri: location.uri.clone(),
        };
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = super::super::tests::receipt(&scope, &decoded, Compression::Lz4);
        let (segment, index_sha) = keeper
            .retain(&table, &decoded, Compression::Lz4, written)
            .unwrap();
        let coverage = Coverage {
            version: 1,
            scope,
            fact_key: command.fact_key.clone(),
            fact_revision: 45,
            target,
            source_resolved: 30,
            published_through: 10,
            drop_job_sha: hash(b"verified native DROP job"),
            rows: segment.frames.len(),
            decoded_bytes: segment.decoded_size,
            segments: vec![Reference {
                name: segment.written.name.clone(),
                index_sha,
            }],
        };
        coverage.verify(&location, &command, &fact, &meta).unwrap();
        for changed in [
            {
                let mut c = coverage.clone();
                c.source_resolved = 29;
                c
            },
            {
                let mut c = coverage.clone();
                c.target.instance += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.fact_revision += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.published_through = meta.resolved + 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.scope.after += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.rows += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.decoded_bytes += 1;
                c
            },
            {
                let mut c = coverage.clone();
                c.segments.push(c.segments[0].clone());
                c
            },
            {
                let mut c = coverage.clone();
                c.segments[0].index_sha = hash(b"wrong index");
                c
            },
        ] {
            assert!(changed.verify(&location, &command, &fact, &meta).is_err());
        }
        fs::remove_file(keeper.directory.join(&segment.written.name)).unwrap();
        assert!(coverage.verify(&location, &command, &fact, &meta).is_err());
        fs::remove_dir_all(root).unwrap();
    }
