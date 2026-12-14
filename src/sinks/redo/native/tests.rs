    use super::*;
    use crate::redo::{
        archive::{Reader, Writer},
        codec::Record,
        msgpack::Value as M,
        remote::Location,
    };

    const DDL_TS: u64 = 20;

    pub(in crate::redo) fn without_rust_extension(mut record: Record) -> Record {
        if let M::Map(fields) = &mut record.value {
            fields.retain(|(key, _)| !matches!(key, M::String(key) if key == "_ticdc_rs"));
        }
        record
    }

    pub(in crate::redo) fn sample_row(db: &str, ts: u64, payload: &[u8]) -> Result<Record> {
        let schema = serde_json::json!({
            "id": 1,
            "pk_is_handle": true,
            "cols": [
                {"id": 1, "name": {"O": "id", "L": "id"}, "offset": 0, "state": 5,
                 "type": {"Tp": 3, "Flag": 3, "Charset": "binary", "Collate": "binary"}},
                {"id": 2, "name": {"O": "payload", "L": "payload"}, "offset": 1, "state": 5,
                 "type": {"Tp": 15, "Flag": 0, "Charset": "binary", "Collate": "binary"}}
            ]
        });
        let table = crate::codec::Table::from_value(&schema, db, "items")?;
        let values = ["1".into(), crate::codec::hex_literal(payload)];
        Ok(without_rust_extension(Record::from_values(
            &table, ts - 1, ts, table.id, Some(&values), None, None, None, None,
        )?))
    }

    pub(in crate::redo) fn sample_archive() -> [(&'static str, Vec<u8>); 3] {
        let mut meta = Vec::new();
        M::map([("checkpointTs", M::UInt(10)), ("resolvedTs", M::UInt(40))])
            .encode(&mut meta)
            .unwrap();
        let mut rows = Vec::new();
        for (ts, payload) in [(12, b"".as_slice()), (15, b"first"), (30, b"second")] {
            codec::write_frame(&mut rows, &sample_row("test", ts, payload).unwrap()).unwrap();
        }
        let record = without_rust_extension(
            Record::ddl(
                "test",
                "items",
                1,
                DDL_TS,
                5,
                "ALTER TABLE test.items ADD COLUMN tag INT",
                Default::default(),
            )
            .unwrap(),
        );
        let mut ddl = Vec::new();
        codec::write_frame(&mut ddl, &record).unwrap();
        [
            ("capture_default_legacy_meta_id.meta", meta),
            ("capture_legacy_row_30_id.log", rows),
            ("capture_legacy_ddl_20_id.log", ddl),
        ]
    }

    #[test]
    fn native_snapshot_rejects_watermark_or_identity_changes_before_sql_replay() {
        let meta = Metadata {
            identity: Some("default_feed".into()),
            checkpoint: 10,
            resolved: 20,
        }
        .finish(b"storage")
        .unwrap();
        check_snapshot(&meta, &meta).unwrap();
        for field in ["id", "checkpoint", "resolved"] {
            let mut changed = meta.clone();
            match field {
                "id" => changed.id = "different archive".into(),
                "checkpoint" => changed.checkpoint += 1,
                _ => changed.resolved += 1,
            }
            assert!(check_snapshot(&meta, &changed).is_err());
        }
    }

    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "ticdc-native-test-{}",
                crate::redo::archive::unique_id().unwrap()
            ));
            fs::create_dir(&path).unwrap();
            for (name, bytes) in sample_archive() {
                fs::write(path.join(name), bytes).unwrap();
            }
            Self(path)
        }
        fn extra_meta(&self, group: &str, bytes: &[u8]) {
            fs::write(self.0.join(format!("other_{group}_meta_new.meta")), bytes).unwrap();
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn native_metadata_rotation_uses_maxima_and_stable_identity() {
        let fixture = Fixture::new();
        let first = metadata(&fixture.0).unwrap();
        let mut bytes = Vec::new();
        // The original legacy LogMeta has no version field.
        M::map([
            ("checkpointTs", M::UInt(first.checkpoint + 1)),
            ("resolvedTs", M::UInt(first.resolved - 1)),
        ])
        .encode(&mut bytes)
        .unwrap();
        fixture.extra_meta("default_legacy", &bytes);
        let next = metadata(&fixture.0).unwrap();
        assert_eq!(first.id, next.id);
        assert_eq!(next.checkpoint, first.checkpoint + 1);
        assert_eq!(next.resolved, first.resolved);
        assert_eq!(next.base, next.checkpoint - 1);
        assert!(next.valid());
    }

    #[test]
    fn native_metadata_rejects_mixed_feeds_versions_and_bad_watermarks() {
        let fixture = Fixture::new();
        fs::write(fixture.0.join("remote.json"), "{}").unwrap();
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("private S3 cache"));
        fs::remove_file(fixture.0.join("remote.json")).unwrap();
        fixture.extra_meta("other", &codec::meta(1, 2).unwrap());
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("multiple changefeeds"));
        fs::remove_file(fixture.0.join("other_other_meta_new.meta")).unwrap();
        let mut bytes = Vec::new();
        M::map([
            ("checkpointTs", M::UInt(1)),
            ("resolvedTs", M::UInt(2)),
            ("version", M::UInt(2)),
        ])
        .encode(&mut bytes)
        .unwrap();
        fixture.extra_meta("default_legacy", &bytes);
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("version"));
        let mut invalid = Vec::new();
        M::map([
            ("checkpointTs", M::UInt(u64::MAX)),
            ("resolvedTs", M::UInt(2)),
        ])
        .encode(&mut invalid)
        .unwrap();
        fixture.extra_meta("default_legacy", &invalid);
        assert!(metadata(&fixture.0)
            .unwrap_err()
            .to_string()
            .contains("watermarks"));
        let path = fixture.0.join("other_default_legacy_meta_new.meta");
        fs::write(path, [0x81, 0xa1, b'x']).unwrap();
        assert!(metadata(&fixture.0).is_err());
    }

    #[tokio::test]
    async fn native_checkpoint_includes_ddl_but_excludes_earlier_rows() {
        let fixture = Fixture::new();
        let initial = metadata(&fixture.0).unwrap();
        fixture.extra_meta(
            "default_legacy",
            &codec::meta(DDL_TS, initial.resolved).unwrap(),
        );
        let mut reader = Reader::open_location(&Location::file(&fixture.0).unwrap())
            .await
            .unwrap();
        let meta = reader.meta().await.unwrap();
        assert_eq!(
            reader.first(meta.base, meta.resolved).await.unwrap(),
            Some(DDL_TS)
        );
        let batch = reader.batch(DDL_TS, 0, 64 << 20).await.unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].1.kind().unwrap(), 2);
        let counts: (i64, i64) = sqlx::query_as("SELECT SUM(kind=1),SUM(kind=2) FROM events")
            .fetch_one(&mut reader.db)
            .await
            .unwrap();
        assert_eq!(counts, (1, 1));
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn finalized_corruption_fails_while_a_temporary_incomplete_tail_is_ignored() {
        let fixture = Fixture::new();
        let row = logs(&fixture.0, &metadata(&fixture.0).unwrap())
            .unwrap()
            .into_iter()
            .find(|l| l.kind == 1)
            .unwrap()
            .path;
        use std::io::Write;
        let mut file = fs::OpenOptions::new().append(true).open(&row).unwrap();
        file.write_all(&[1, 2, 3, 4]).unwrap();
        drop(file);
        let location = Location::file(&fixture.0).unwrap();
        assert!(Reader::open_location(&location).await.is_err());
        fs::rename(&row, row.with_extension("log.tmp")).unwrap();
        let mut reader = Reader::open_location(&location).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&mut reader.db)
            .await
            .unwrap();
        assert_eq!(count, 4);
        reader.close().await.unwrap();
    }

    #[tokio::test]
    async fn native_redo_is_indexed_in_private_storage_without_source_changes() {
        let fixture = Fixture::new();
        let location = Location::file(&fixture.0).unwrap().resolve().await.unwrap();
        let meta = metadata(&fixture.0).unwrap();
        let before = entries(&fixture.0)
            .unwrap()
            .into_iter()
            .map(|p| (p.clone(), fs::read(p).unwrap()))
            .collect::<Vec<_>>();
        let mut reader = Reader::open_location(&location).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().id, meta.id);
        let mut ts = meta.base;
        let mut rows = 0;
        let mut ddls = 0;
        let mut empty_bytes = false;
        while let Some(next) = reader.first(ts, meta.resolved).await.unwrap() {
            let mut after = 0;
            loop {
                let batch = reader.batch(next, after, 64 << 20).await.unwrap();
                if batch.is_empty() {
                    break;
                }
                after = batch.last().unwrap().0;
                for (_, record) in batch {
                    assert!(record.extension().unwrap().is_none());
                    if record.kind().unwrap() == 1 {
                        rows += 1;
                        for value in record.value.get("row").get("columns").array().unwrap() {
                            empty_bytes |=
                                matches!(value.get("value-is-empty-bytes"), M::Bool(true));
                        }
                    } else {
                        ddls += 1;
                        assert!(record
                            .value
                            .get("ddl")
                            .get("ddl")
                            .get("query")
                            .text()
                            .unwrap()
                            .contains("ADD COLUMN"));
                    }
                }
            }
            ts = next;
        }
        assert_eq!((rows, ddls, empty_bytes), (3, 1, true));
        reader.close().await.unwrap();
        for (path, bytes) in &before {
            assert_eq!(fs::read(path).unwrap(), *bytes);
        }
        assert_eq!(entries(&fixture.0).unwrap().len(), before.len());
        let result = Writer::open_location(&location, None, u64::MAX).await;
        assert!(result.err().unwrap().to_string().contains("read-only"));
        assert!(!fixture.0.join("archive.sqlite").exists());
    }
