    use super::*;

    #[test]
    fn capturing_a_transaction_across_destinations_disables_regrouping_until_the_next_stamp() {
        let mut rows = BufferedRows::default();
        assert!(rows.can_buffer(20, Some(1)));
        assert!(rows.can_buffer(21, Some(2)));
        assert!(rows.can_buffer(21, Some(2)));
        assert!(!rows.can_buffer(21, Some(1)));
        assert!(!rows.can_buffer(21, Some(2)));
        assert!(rows.can_buffer(22, Some(1)));
    }

    #[tokio::test]
    async fn capture_coalesces_rows_until_ddl_and_discards_unpublished_rows_on_abort() {
        fn row(ts: u64, id: u64) -> Record {
            use super::super::msgpack::Value as M;
            Record {
                value: M::map([
                    ("type", M::UInt(1)),
                    (
                        "row",
                        M::map([("row", M::map([("commit-ts", M::UInt(ts))]))]),
                    ),
                    ("id", M::UInt(id)),
                ]),
            }
        }

        let root =
            std::env::temp_dir().join(format!("ticdc-rs-redo-batch-{}", unique_id().unwrap()));
        let initial = Meta::new(10, serde_json::json!({})).unwrap();
        let mut writer = Writer::open(&root, Some(initial), 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer
            .append_capture_rows(15, vec![row(15, 99)], None)
            .await
            .unwrap();
        assert!(writer.publication_bytes() > 0 && writer.added.is_empty());
        writer.abort().await.unwrap();
        assert_eq!(writer.publication_bytes(), 0);

        writer.begin().await.unwrap();
        for (ts, id) in [(20, 1), (21, 2), (21, 3)] {
            writer
                .append_capture_rows(ts, vec![row(ts, id)], None)
                .await
                .unwrap();
        }
        assert!(writer.added.is_empty());
        writer.append(vec![ddl_at(21)]).await.unwrap();
        assert_eq!(writer.added.len(), 2);
        assert_eq!((writer.added[0].min_ts, writer.added[0].max_ts), (20, 21));
        writer.commit(serde_json::json!({}), 21, 10).await.unwrap();
        writer.close().await.unwrap();

        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(10, 21).await.unwrap(), Some(20));
        assert_eq!(
            reader.batch(20, 0, 1024).await.unwrap()[0]
                .1
                .value
                .get("id")
                .uint()
                .unwrap(),
            1
        );
        let at_ddl = reader.batch(21, 0, 1024).await.unwrap();
        assert_eq!(at_ddl.len(), 3);
        assert_eq!(at_ddl[0].1.value.get("id").uint().unwrap(), 2);
        assert_eq!(at_ddl[1].1.value.get("id").uint().unwrap(), 3);
        assert_eq!(at_ddl[2].1.kind().unwrap(), 2);
        reader.close().await.unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn publication_spill_keeps_committed_metadata_readable_until_commit() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-publication-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            8 << 20,
        )
        .await
        .unwrap();
        sqlx::query("PRAGMA cache_size=-32")
            .execute(&mut writer.db)
            .await
            .unwrap();
        sqlx::query("PRAGMA temp.cache_size=-32")
            .execute(&mut writer.db)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        writer
            .append((0..512).map(|_| ddl_at(20)).collect())
            .await
            .unwrap();
        // A range writer reads the committed archive while its publisher is
        // awaiting the next private segment. It must not wait for that same
        // publication to commit, even after the writer's index cache spills.
        let committed = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            let mut reader = Reader::open(&root).await?;
            let meta = reader.meta().await?;
            let first = reader.first(10, 20).await?;
            reader.close().await?;
            Ok::<_, anyhow::Error>((meta.resolved, first))
        })
        .await;
        // Release the publication lock before asserting, including on the
        // regression path, so a timed-out SQLite reader can finish closing.
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 20);
        let (mut after, mut count) = (0, 0);
        loop {
            let batch = reader.batch(20, after, 1 << 20).await.unwrap();
            if batch.is_empty() {
                break;
            }
            after = batch.last().unwrap().0;
            count += batch.len();
        }
        assert_eq!(count, 512);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
        assert_eq!(committed.unwrap().unwrap(), (10, None));
    }

    #[tokio::test]
    async fn unpublished_segment_quota_and_abort_preserve_the_committed_prefix() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-staging-{}", unique_id().unwrap()));
        let mut frame = Vec::new();
        codec::write_frame(&mut frame, &ddl_at(20)).unwrap();
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            2 * frame.len() as u64,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.append(vec![ddl_at(21)]).await.unwrap();
        let error = writer.append(vec![ddl_at(22)]).await.unwrap_err();
        assert!(format!("{error:#}").contains("quota exhausted"));
        writer.abort().await.unwrap();
        assert_eq!(writer.publication_bytes(), 0);
        assert_eq!(writer.committed_bytes, 0);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 10);
        assert_eq!(reader.first(10, 30).await.unwrap(), None);
        reader.close().await.unwrap();
        drop(reader);
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
        assert_eq!(writer.committed_bytes, frame.len() as u64);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 30);
        assert_eq!(reader.batch(30, 0, 1 << 20).await.unwrap().len(), 1);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(reader);
        drop(writer);

        let mut writer = Writer::open(&root, None, frame.len() as u64).await.unwrap();
        assert_eq!(writer.committed_bytes, frame.len() as u64);
        writer.begin().await.unwrap();
        assert!(writer.append(vec![ddl_at(31)]).await.is_err());
        writer.abort().await.unwrap();
        writer.checkpoint(30).await.unwrap();
        let collected = writer.collect(30).await.unwrap();
        assert_eq!(collected.bytes, frame.len() as u64);
        assert_eq!(writer.committed_bytes, 0);
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(31)]).await.unwrap();
        writer.abort().await.unwrap();
        writer.close().await.unwrap();
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn late_unacknowledged_range_writes_never_enter_native_replay() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-redo-private-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        writer.abort().await.unwrap();
        // A timed-out range RPC may finish after abort. Its timestamp can now
        // be within the published prefix, so a native .log would duplicate it.
        let name = format!(
            "ticdc-rs_default_{}_ddl_20_{}.log.pending",
            writer.meta.id,
            unique_id().unwrap()
        );
        let mut file = secure_file(&root.join(&name)).unwrap();
        codec::write_frame(&mut file, &ddl_at(20)).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let mut native = Reader::open_native(&root).await.unwrap();
        assert_eq!(native.first(10, 20).await.unwrap(), Some(20));
        assert_eq!(native.batch(20, 0, 1 << 20).await.unwrap().len(), 1);
        native.close().await.unwrap();
        writer.abort().await.unwrap();
        assert!(!root.join(name).exists());
        writer.close().await.unwrap();
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn plain_local_ack_skips_index_scans_and_preserves_replay_history() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-ack-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        for ts in [20, 30] {
            writer.begin().await.unwrap();
            writer.append(vec![ddl_at(ts)]).await.unwrap();
            writer.commit(serde_json::json!({}), ts, 10).await.unwrap();
        }
        writer.close().await.unwrap();
        drop(writer);
        let before = Sha256::digest(fs::read(root.join("archive.sqlite")).unwrap());
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(10, 30).await.unwrap(), Some(20));
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap().len(), 1);
        assert!(reader.cloud.is_none() && reader.decoded.is_empty());
        // An unrelated empty database makes any accidental history query
        // fail. A plain reader's acknowledgement needs no index access.
        let db = std::mem::replace(
            &mut reader.db,
            SqliteConnection::connect("sqlite::memory:").await.unwrap(),
        );
        db.close().await.unwrap();
        reader.acknowledge(20).await.unwrap();
        reader.acknowledge(20).await.unwrap();
        reader.acknowledge(30).await.unwrap();
        reader.close().await.unwrap();
        drop(reader);
        assert_eq!(
            before,
            Sha256::digest(fs::read(root.join("archive.sqlite")).unwrap())
        );
        let mut reader = Reader::open(&root).await.unwrap();
        let meta = reader.meta().await.unwrap();
        assert_eq!((meta.base, meta.checkpoint, meta.resolved), (10, 10, 30));
        for (after, ts) in [(10, 20), (20, 30)] {
            assert_eq!(reader.first(after, 30).await.unwrap(), Some(ts));
            assert_eq!(reader.batch(ts, 0, 1024).await.unwrap().len(), 1);
        }
        reader.close().await.unwrap();
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn legacy_wal_archives_migrate_without_losing_committed_records() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-journal-{}", unique_id().unwrap()));
        {
            let mut writer = Writer::open(
                &root,
                Some(Meta::new(10, serde_json::json!({})).unwrap()),
                1 << 20,
            )
            .await
            .unwrap();
            sqlx::query("PRAGMA journal_mode=WAL")
                .execute(&mut writer.db)
                .await
                .unwrap();
            writer.begin().await.unwrap();
            writer
                .append(vec![Record::ddl(
                    "db",
                    "t",
                    1,
                    20,
                    3,
                    "CREATE TABLE db.t(id INT PRIMARY KEY)",
                    Default::default(),
                )
                .unwrap()])
                .await
                .unwrap();
            writer
                .commit(serde_json::json!({"legacy":true}), 20, 10)
                .await
                .unwrap();
            writer.close().await.unwrap();
            // Finish SQLx's asynchronous close before simulating a new process
            // changing the persisted WAL journal mode. Dropping alone can race it.
            writer.db.close().await.unwrap();
        }
        let mut writer = Writer::open(&root, None, 1 << 20).await.unwrap();
        let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(mode, "delete");
        assert_eq!(writer.meta.resolved, 20);
        assert_eq!(writer.meta.capture["legacy"], true);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.first(10, 20).await.unwrap(), Some(20));
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap().len(), 1);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }
    use std::time::{SystemTime, UNIX_EPOCH};
    #[test]
    fn malformed_archive_identity_and_regressed_watermarks_are_rejected() {
        let mut meta = Meta::new(10, serde_json::json!({})).unwrap();
        assert!(meta.valid());
        meta.id = "-".repeat(36);
        assert!(!meta.valid());
        meta.id = unique_id().unwrap();
        meta.checkpoint = 9;
        assert!(!meta.valid());
        meta.checkpoint = 11;
        assert!(!meta.valid());
        meta.checkpoint = 10;
        meta.retained_from = Some(11);
        assert!(!meta.valid());
        meta.retained_from = Some(9);
        assert!(!meta.valid());
    }
    fn ddl_at(ts: u64) -> Record {
        Record::ddl(
            "db",
            "t",
            1,
            ts,
            18,
            "ALTER TABLE t COMMENT='gc'",
            Default::default(),
        )
        .unwrap()
    }
    #[tokio::test]
    async fn compressed_indexes_keep_logical_offsets_quota_gc_and_mixed_history() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-lz4-archive-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.compression = super::super::Compression::Lz4;
        let query = "x".repeat(2 << 20);
        let record = Record::ddl("db", "t", 1, 20, 18, &query, Default::default()).unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![record]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 20).await.unwrap();
        let (name, size, hash): (String, i64, String) =
            sqlx::query_as("SELECT name,size,sha FROM segments")
                .fetch_one(&mut writer.db)
                .await
                .unwrap();
        let logical: i64 = sqlx::query_scalar("SELECT SUM(size) FROM events")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert!(logical > 2 << 20 && size < 1 << 20);
        assert!(super::super::compression::is_lz4(&root.join(&name)).unwrap());
        drop(writer);
        let mut writer = Writer::open(&root, None, 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 30).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        let first = reader.batch(20, 0, 1024).await.unwrap()[0].0;
        assert_eq!(
            reader.batch(20, 0, 1024).await.unwrap()[0]
                .1
                .value
                .get("ddl")
                .get("ddl")
                .get("query")
                .text()
                .unwrap(),
            query
        );
        assert!(reader.scratch.is_some());
        reader.acknowledge(20).await.unwrap();
        assert!(reader.decoded.is_empty());
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap()[0].0, first);
        assert!(reader.batch(30, 0, 1024).await.unwrap()[0].0 > first);
        drop(reader);
        assert!(!fs::read_dir(root.join("readers")).unwrap().any(|p| p
            .unwrap()
            .file_type()
            .unwrap()
            .is_dir()));
        // Recompute the outer digest to exercise LZ4 checksum failure itself.
        let original = fs::read(root.join(&name)).unwrap();
        let mut damaged = original.clone();
        *damaged.last_mut().unwrap() ^= 1;
        fs::write(root.join(&name), &damaged).unwrap();
        sqlx::query("UPDATE segments SET sha=? WHERE name=?")
            .bind(format!("{:x}", Sha256::digest(&damaged)))
            .bind(&name)
            .execute(&mut writer.db)
            .await
            .unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert!(reader.batch(20, 0, 1024).await.is_err());
        drop(reader);
        fs::write(root.join(&name), original).unwrap();
        sqlx::query("UPDATE segments SET sha=? WHERE name=?")
            .bind(hash)
            .bind(&name)
            .execute(&mut writer.db)
            .await
            .unwrap();
        let collected = writer.collect(20).await.unwrap();
        assert_eq!(collected.bytes, size as u64);
        assert_eq!(collected.segments, 1);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn record_identity_is_not_reused_after_complete_gc_and_writer_restart() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-sequence-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 20).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        let first = reader.batch(20, 0, 1024).await.unwrap()[0].0;
        assert_eq!(writer.collect(20).await.unwrap().segments, 1);
        drop(reader);
        drop(writer);
        let mut writer = Writer::open(&root, None, 1 << 20).await.unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 30).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert!(reader.batch(30, 0, 1024).await.unwrap()[0].0 > first);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn gc_honors_replay_pins_and_never_removes_part_of_a_mixed_segment() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-gc-pins-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(20)]).await.unwrap();
        writer.append(vec![ddl_at(25), ddl_at(30)]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 25).await.unwrap();
        assert!(writer.collect(26).await.is_err());
        let pin = replay_lock(&root).unwrap();
        pin.try_lock_shared().unwrap();
        let blocked = writer.collect(25).await.unwrap();
        assert!(blocked.blocked_by_replay);
        assert_eq!(writer.meta.floor(), 10);
        drop(pin);
        let collected = writer.collect(25).await.unwrap();
        assert_eq!(collected.segments, 1);
        assert!(collected.bytes > 0);
        assert_eq!(writer.meta.floor(), 25);
        let mut reader = Reader::open(&root).await.unwrap();
        // The segment's older record stays physical, while the logical replay
        // floor rejects consumers that would need the now missing timestamp 20.
        assert_eq!(reader.first(25, 30).await.unwrap(), Some(30));
        assert_eq!(reader.batch(30, 0, 1024).await.unwrap().len(), 1);
        assert_eq!(reader.batch(25, 0, 1024).await.unwrap().len(), 1);
        assert!(writer.collect(24).await.is_err());
        writer.checkpoint(30).await.unwrap();
        assert_eq!(writer.collect(30).await.unwrap().segments, 1);
        assert_eq!(reader.first(10, 30).await.unwrap(), None);
        // Reusing SQLite row IDs after all events were removed cannot skip a
        // future timestamp: replay seeks by both timestamp and sequence.
        writer.begin().await.unwrap();
        writer.append(vec![ddl_at(40)]).await.unwrap();
        writer.commit(serde_json::json!({}), 40, 30).await.unwrap();
        assert_eq!(reader.batch(40, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn gc_commits_the_retained_floor_before_unlink_and_recovers_orphans_after_failure() {
        let root = std::env::temp_dir().join(format!("ticdc-rs-gc-crash-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        for ts in [20, 30] {
            writer.begin().await.unwrap();
            writer.append(vec![ddl_at(ts)]).await.unwrap();
            writer.commit(serde_json::json!({}), ts, 20).await.unwrap();
        }
        let name: String = sqlx::query_scalar("SELECT name FROM events WHERE ts=?")
            .bind(stamp(20))
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        let path = root.join(&name);
        let saved = root.join("saved-segment");
        fs::rename(&path, &saved).unwrap();
        fs::create_dir(&path).unwrap();
        // A real unlink failure occurs after the FULL-synchronous index commit.
        assert!(writer.collect(20).await.is_err());
        assert_eq!(writer.meta.floor(), 20);
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().floor(), 20);
        assert_eq!(reader.first(10, 30).await.unwrap(), Some(30));
        let native = root.join(format!(
            "ticdc-rs_default_{}_meta_{}.meta",
            writer.meta.id, writer.meta.id
        ));
        assert_eq!(fs::read(native).unwrap(), codec::meta(20, 30).unwrap());
        // Restoring the already retired file models a crash before unlink.
        fs::remove_dir(&path).unwrap();
        fs::rename(&saved, &path).unwrap();
        drop(reader);
        drop(writer);
        let writer = Writer::open(&root, None, 10 << 20).await.unwrap();
        assert_eq!(writer.meta.floor(), 20);
        assert!(!path.exists());
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.batch(30, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn retention_is_measured_from_delivery_tso_and_retries_after_a_reader_leaves() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-gc-retention-{}", unique_id().unwrap()));
        let base = 1_000_000u64 << 18;
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(base, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        for ts in [base + (100 << 18), base + (2000 << 18), base + (3000 << 18)] {
            writer.begin().await.unwrap();
            writer.append(vec![ddl_at(ts)]).await.unwrap();
            writer
                .commit(serde_json::json!({}), ts, base)
                .await
                .unwrap();
        }
        writer.retention_seconds = Some(1);
        let pin = replay_lock(&root).unwrap();
        pin.try_lock_shared().unwrap();
        writer.checkpoint(base + (2000 << 18)).await.unwrap();
        assert_eq!(writer.meta.floor(), base);
        drop(pin);
        // No new checkpoint is needed to retry a previously pinned pass.
        writer.checkpoint(writer.meta.checkpoint).await.unwrap();
        assert_eq!(writer.meta.floor(), base + (1000 << 18));
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM segments")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(count, 2);
        writer.retention_seconds = Some(0);
        writer.checkpoint(writer.meta.checkpoint).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM segments")
            .fetch_one(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(writer.meta.floor(), base + (2000 << 18));
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn replay_batches_bound_bytes_and_rows_without_skipping_lookahead() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-redo-batches-{}", unique_id().unwrap()));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        let mut records = Vec::new();
        for i in 0..300 {
            let query = if i == 150 {
                "x".repeat(4096)
            } else {
                format!("ALTER TABLE t COMMENT='row{i}'")
            };
            records.push(Record::ddl("db", "t", 1, 20, 18, &query, Default::default()).unwrap());
        }
        writer.begin().await.unwrap();
        writer.append(records).await.unwrap();
        writer.commit(serde_json::json!({}), 20, 10).await.unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.batch(20, 0, 1 << 20).await.unwrap().len(), 256);
        let mut after = 0;
        let mut seen = 0;
        let mut oversized = 0;
        loop {
            let batch = reader.batch(20, after, 1000).await.unwrap();
            if batch.is_empty() {
                break;
            }
            let bytes = batch
                .iter()
                .map(|(_, record)| {
                    let mut data = Vec::new();
                    codec::write_frame(&mut data, record).unwrap()
                })
                .sum::<usize>();
            if bytes > 1000 {
                assert_eq!(batch.len(), 1);
                oversized += 1;
            }
            assert!(batch.len() <= 256);
            for (seq, _) in &batch {
                assert_eq!(*seq, after + 1);
                after = *seq;
                seen += 1;
            }
        }
        assert_eq!(seen, 300);
        assert_eq!(oversized, 1);
        drop(reader);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn oversized_native_frames_never_share_a_segment_with_preceding_records() {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-redo-large-segment-{}",
            unique_id().unwrap()
        ));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            16 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        let small = Record::ddl(
            "db",
            "t",
            1,
            20,
            18,
            &"x".repeat(1 << 20),
            Default::default(),
        )
        .unwrap();
        let large = Record::ddl(
            "db",
            "t",
            1,
            30,
            18,
            &"x".repeat(4 << 20),
            Default::default(),
        )
        .unwrap();
        writer.append(vec![small, large]).await.unwrap();
        writer.commit(serde_json::json!({}), 30, 10).await.unwrap();
        let sizes: Vec<i64> = sqlx::query_scalar("SELECT size FROM segments ORDER BY max_ts")
            .fetch_all(&mut writer.db)
            .await
            .unwrap();
        assert_eq!(sizes.len(), 2);
        assert!(sizes[0] < 2 << 20);
        assert!(sizes[1] > 4 << 20 && sizes[1] < 5 << 20);
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn only_fsynced_published_records_are_visible_and_corruption_is_fatal() {
        let root = std::env::temp_dir().join(format!(
            "ticdc-rs-redo-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let mut writer = Writer::open(
            &root,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            10 << 20,
        )
        .await
        .unwrap();
        writer.begin().await.unwrap();
        writer
            .append(vec![Record::ddl(
                "db",
                "t",
                1,
                20,
                3,
                "CREATE TABLE t(id INT)",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 10);
        assert_eq!(reader.first(10, 20).await.unwrap(), None);
        writer
            .commit(serde_json::json!({"capture":20}), 20, 10)
            .await
            .unwrap();
        assert_eq!(reader.first(10, 20).await.unwrap(), Some(20));
        assert_eq!(reader.batch(20, 0, 1024).await.unwrap().len(), 1);
        drop(reader);
        drop(writer);
        let file = fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|s| s == "log"))
            .unwrap();
        let mut bytes = fs::read(&file).unwrap();
        bytes[20] ^= 1;
        fs::write(&file, bytes).unwrap();
        let mut reader = Reader::open(&root).await.unwrap();
        assert!(reader.batch(20, 0, 1024).await.is_err());
        drop(reader);
        fs::remove_dir_all(root).unwrap();
    }
