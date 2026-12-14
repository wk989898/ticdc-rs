    use super::*;
    use crate::redo::{
        actors,
        archive::{Reader, Writer},
        codec,
        ranges::Shape,
    };
    use std::{fs, io::Cursor};
    pub(in crate::redo::retirement) struct Fixture {
        pub(in crate::redo::retirement) root: std::path::PathBuf,
        pub(in crate::redo::retirement) location: Location,
        pub(in crate::redo::retirement) meta: Meta,
        pub(in crate::redo::retirement) fact: Fact,
        pub(in crate::redo::retirement) receipt: Receipt,
        records: Vec<Record>,
    }
    impl Fixture {
        pub(in crate::redo::retirement) fn new() -> Self {
            let (root, table, scope, decoded) = super::super::tests::fixture();
            Self::from_parts(root, table, scope, decoded)
        }
        fn from_parts(
            root: std::path::PathBuf,
            table: Table,
            scope: Scope,
            decoded: Vec<u8>,
        ) -> Self {
            let schema = serde_json::from_str(&table.fingerprint).unwrap();
            let fact = Fact {
                owner: scope.owner.clone(),
                archive: scope.archive.clone(),
                source: 7,
                schema,
                after: scope.after,
                drop_ts: scope.before,
                descriptor_revision: 40,
                session_revision: 35,
                cursor_revision: 41,
            };
            let mut meta =
                Meta::new(10, serde_json::json!({"owner":scope.owner,"cluster_id":7})).unwrap();
            meta.id = scope.archive.clone();
            let target = super::super::protocol::Target {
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
            let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
            let written =
                super::super::tests::receipt(&scope, &decoded, crate::redo::Compression::Lz4);
            let (segment, index_sha) = keeper
                .retain(&table, &decoded, crate::redo::Compression::Lz4, written)
                .unwrap();
            let coverage = Coverage {
                version: 1,
                scope: scope.clone(),
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                target,
                source_resolved: 30,
                published_through: 10,
                drop_job_sha: hash(b"source DROP job"),
                rows: 2,
                decoded_bytes: segment.decoded_size,
                segments: vec![super::super::drain::Reference {
                    name: segment.written.name,
                    index_sha,
                }],
            };
            let bytes = serde_json::to_vec(&coverage).unwrap();
            super::super::store(&keeper.directory.join("coverage.json"), &bytes).unwrap();
            let receipt = Receipt {
                fact_key: fact.key().unwrap(),
                fact_revision: 45,
                scope,
                sha: hash(&bytes),
            };
            let mut cursor = Cursor::new(decoded);
            let mut records = Vec::new();
            while let Some(record) = codec::read_frame(&mut cursor).unwrap() {
                records.push(record);
            }
            let location = Location::file(&root).unwrap();
            Self {
                root,
                location,
                meta,
                fact,
                receipt,
                records,
            }
        }
        fn snapshot(&self) -> Snapshot {
            let loaded = self
                .receipt
                .load(&self.location, &self.fact, &self.meta)
                .unwrap();
            Snapshot {
                bindings: Vec::new(),
                items: BTreeMap::from([(self.receipt.scope.table, vec![Arc::new(loaded)])]),
            }
        }
    }
    #[test]
    fn immutable_slots_reject_overlaps_changed_lifecycles_and_malformed_saved_indices() {
        let f = Fixture::new();
        let mut index = Index::default();
        index.insert(f.receipt.clone()).unwrap();
        let mut repeated = f.receipt.clone();
        repeated.scope.attempt = uuid::Uuid::new_v4().to_string();
        index.insert(repeated).unwrap();
        assert_eq!(index.entries.len(), 1);
        assert_eq!(
            index.entries.values().next().unwrap().scope,
            f.receipt.scope
        );
        let mut changed = f.receipt.clone();
        changed.scope.after += 1;
        assert!(index.insert(changed).is_err());
        let mut overlap = f.receipt.clone();
        overlap.scope.span.start.push(0);
        assert!(index.insert(overlap.clone()).is_err());
        let invalid = Index {
            entries: BTreeMap::from([
                (f.receipt.slot().unwrap(), f.receipt.clone()),
                (overlap.slot().unwrap(), overlap),
            ]),
        };
        assert!(Index::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
        let invalid = Index {
            entries: BTreeMap::from([("wrong slot".into(), f.receipt)]),
        };
        assert!(Index::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
        fs::remove_dir_all(f.root).unwrap();
    }
    #[test]
    fn replay_matches_exact_native_frames_and_keeps_data_proof_separate_from_close_birth() {
        let f = Fixture::new();
        let snapshot = f.snapshot();
        for record in &f.records {
            snapshot.matched(record).unwrap().unwrap();
        }
        let changed = f.records[0]
            .clone()
            .for_timezone(chrono_tz::Asia::Shanghai)
            .unwrap();
        assert!(snapshot.matched(&changed).is_err());
        let loaded = f.receipt.load(&f.location, &f.fact, &f.meta).unwrap();
        let mut target = loaded.coverage.target.clone();
        target.instance += 1;
        let command = super::super::Command {
            fact_key: f.fact.key().unwrap(),
            fact_revision: 45,
            target,
            uri: f.location.uri.clone(),
        };
        loaded
            .coverage
            .verify_source(&f.location, &f.fact, &f.meta)
            .unwrap();
        assert!(loaded
            .coverage
            .verify(&f.location, &command, &f.fact, &f.meta)
            .is_err());
        let mut bad = f.receipt.clone();
        bad.sha = hash(b"another certificate");
        assert!(bad.load(&f.location, &f.fact, &f.meta).is_err());
        fs::remove_dir_all(f.root).unwrap();
    }
    #[tokio::test]
    async fn retained_replay_refuses_partial_or_duplicate_matches_and_recovers_after_abort() {
        let (root, table, scope, decoded) = super::super::tests::fixture();
        let mut initial =
            Meta::new(10, serde_json::json!({"owner":scope.owner,"cluster_id":7})).unwrap();
        initial.id = scope.archive.clone();
        drop(Writer::open(&root, Some(initial), 1 << 20).await.unwrap());
        let f = Fixture::from_parts(root, table, scope, decoded);
        let snapshot = f.snapshot();
        let capture = f.meta.capture.clone();
        let mut writer = Writer::open(&f.root, Some(f.meta.clone()), 1 << 20)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        writer
            .append_retained(snapshot.matched(&f.records[0]).unwrap().unwrap())
            .await
            .unwrap();
        assert!(writer.commit(capture.clone(), 20, 20).await.is_err());
        assert_eq!(writer.meta.resolved, 10);
        let mut reader = Reader::open(&f.root).await.unwrap();
        assert!(reader.first(10, 20).await.unwrap().is_none());
        drop(reader);
        writer.abort().await.unwrap();
        drop(writer);
        let mut writer = Writer::open(&f.root, None, 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer
            .append_retained(snapshot.matched(&f.records[0]).unwrap().unwrap())
            .await
            .unwrap();
        assert!(writer
            .append_retained(snapshot.matched(&f.records[0]).unwrap().unwrap())
            .await
            .is_err());
        writer
            .append_retained(snapshot.matched(&f.records[1]).unwrap().unwrap())
            .await
            .unwrap();
        writer.commit(capture, 20, 20).await.unwrap();
        drop(writer);
        let mut reader = Reader::open(&f.root).await.unwrap();
        assert_eq!(reader.batch(20, 0, 1 << 20).await.unwrap().len(), 2);
        drop(reader);
        let loaded = f.receipt.load(&f.location, &f.fact, &f.meta).unwrap();
        assert!(f.root.join(&loaded.coverage.segments[0].name).is_file());
        fs::remove_dir_all(f.root).unwrap();
    }
