    use super::*;
    pub(super) fn fixture() -> (PathBuf, Table, Scope, Vec<u8>) {
        let schema = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let table = Table::from_value_mode(&schema, "test", "weak", true).unwrap();
        let (start, end) = table.spans().remove(0);
        let scope = Scope {
            attempt: uuid::Uuid::new_v4().to_string(),
            owner: "7:managed:c:f/redo/g".into(),
            archive: "efb382c8-f970-4483-a1b2-f772311821f1".into(),
            table: table.id,
            fingerprint: table.fingerprint.clone(),
            span: Span {
                table_id: table.physical[0],
                start,
                end,
            },
            after: 10,
            before: 30,
        };
        let mut decoded = Vec::new();
        for handle in [10_u64, 20] {
            let mut key = table.prefix.clone();
            key.extend_from_slice(&(handle ^ (1 << 63)).to_be_bytes());
            let row = crate::cdcpb::event::Row {
                key,
                value: vec![0],
                start_ts: 11,
                commit_ts: 20,
                op_type: 1,
                ..Default::default()
            };
            codec::write_frame(
                &mut decoded,
                &codec::Record::row(&table, &row, None).unwrap().unwrap(),
            )
            .unwrap();
        }
        let root = std::env::temp_dir().join(format!("redo-retirement-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        (root, table, scope, decoded)
    }
    pub(super) fn receipt(scope: &Scope, decoded: &[u8], compression: Compression) -> Written {
        let encoded = compression.encode(decoded.to_vec()).unwrap();
        Written {
            capture: "00000000-0000-4000-8000-000000000001".into(),
            name: format!(
                "ticdc-rs_default_{}_row_20_{}.log",
                scope.archive,
                uuid::Uuid::new_v4()
            ),
            size: encoded.len() as u64,
            sha: hash(&encoded),
        }
    }
    #[test]
    fn rejects_a_symlink_before_creating_any_descendants_outside_the_archive() {
        let (root, table, scope, _) = fixture();
        let external = root.with_extension("external");
        fs::create_dir(&external).unwrap();
        std::os::unix::fs::symlink(&external, root.join("retained-redo")).unwrap();
        assert!(Keeper::new(&root, scope.clone(), &table).is_err());
        assert!(!external.join(&scope.archive).exists());
        fs::remove_dir_all(root).unwrap();
        fs::remove_dir_all(external).unwrap();
    }
    #[test]
    fn retains_exact_acknowledged_raw_and_compressed_rows_with_distinct_source_identities() {
        let (root, table, scope, decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        for compression in [Compression::None, Compression::Lz4] {
            let written = receipt(&scope, &decoded, compression);
            let (segment, index) = keeper
                .retain(&table, &decoded, compression, written.clone())
                .unwrap();
            assert_eq!(segment.frames.len(), 2);
            assert_ne!(segment.frames[0].sha, segment.frames[1].sha);
            assert_eq!(
                keeper
                    .load(&table, &written.name, &index)
                    .unwrap()
                    .written
                    .sha,
                written.sha
            );
            assert_eq!(
                keeper
                    .retain(&table, &decoded, compression, written)
                    .unwrap()
                    .1,
                index
            );
        }
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn rejects_foreign_history_wrong_acknowledgements_and_rows_outside_the_drop_interval() {
        let (root, table, scope, decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let mut written = receipt(&scope, &decoded, Compression::None);
        written.sha = "0".repeat(64);
        assert!(keeper
            .retain(&table, &decoded, Compression::None, written)
            .is_err());
        for (after, before) in [(20, 30), (10, 20)] {
            let mut changed = scope.clone();
            changed.after = after;
            changed.before = before;
            let keeper = Keeper::new(&root, changed, &table).unwrap();
            assert!(keeper
                .retain(
                    &table,
                    &decoded,
                    Compression::None,
                    receipt(&scope, &decoded, Compression::None)
                )
                .is_err());
        }
        let mut changed = scope;
        changed.fingerprint.push('x');
        assert!(Keeper::new(&root, changed, &table).is_err());
        fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn refuses_corrupted_files_indexes_and_foreign_owner_receipts() {
        let (root, table, scope, decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = receipt(&scope, &decoded, Compression::None);
        let (_, index) = keeper
            .retain(&table, &decoded, Compression::None, written.clone())
            .unwrap();
        let mut other = scope;
        other.owner.push_str("-replacement");
        assert!(Keeper::new(&root, other, &table)
            .unwrap()
            .load(&table, &written.name, &index)
            .is_err());
        assert!(keeper.load(&table, &written.name, &"0".repeat(64)).is_err());
        fs::write(keeper.directory.join(&written.name), b"truncated").unwrap();
        assert!(keeper.load(&table, &written.name, &index).is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn exact_row_references_keep_source_identity_and_cannot_span_source_commits() {
        let (root, table, scope, mut decoded) = fixture();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let (segment, _) = keeper
            .retain(
                &table,
                &decoded,
                Compression::None,
                receipt(&scope, &decoded, Compression::None),
            )
            .unwrap();
        let first = codec::read_frame(&mut decoded.as_slice()).unwrap().unwrap();
        assert_eq!(segment.frame(&first).unwrap().offset, 0);
        let mut key = table.prefix.clone();
        key.extend_from_slice(&(40_u64 ^ (1 << 63)).to_be_bytes());
        let mut row = crate::cdcpb::event::Row {
            key,
            value: vec![0],
            start_ts: 11,
            commit_ts: 20,
            op_type: 1,
            ..Default::default()
        };
        let foreign = codec::Record::row(&table, &row, None).unwrap().unwrap();
        assert!(segment.frame(&foreign).is_err());
        row.commit_ts = 21;
        codec::write_frame(
            &mut decoded,
            &codec::Record::row(&table, &row, None).unwrap().unwrap(),
        )
        .unwrap();
        let mut written = receipt(&scope, &decoded, Compression::None);
        written.name = written.name.replacen("_row_20_", "_row_21_", 1);
        assert!(keeper
            .retain(&table, &decoded, Compression::None, written)
            .is_err());
        fs::remove_dir_all(root).unwrap();
    }
    #[tokio::test]
    async fn acknowledged_retained_bytes_survive_actual_archive_abort_and_reopen() {
        let (root, table, scope, decoded) = fixture();
        let mut meta = super::super::archive::Meta::new(
            10,
            serde_json::json!({"owner":scope.owner,"cluster_id":7}),
        )
        .unwrap();
        meta.id = scope.archive.clone();
        let mut writer = super::super::archive::Writer::open(&root, Some(meta), 1 << 20)
            .await
            .unwrap();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = receipt(&scope, &decoded, Compression::None);
        fs::write(root.join(format!("{}.pending", written.name)), &decoded).unwrap();
        let (_, index) = keeper
            .retain(&table, &decoded, Compression::None, written.clone())
            .unwrap();
        writer.abort().await.unwrap();
        assert!(!root.join(format!("{}.pending", written.name)).exists());
        drop(writer);
        let reopened = Keeper::new(&root, scope, &table).unwrap();
        assert_eq!(
            reopened
                .load(&table, &written.name, &index)
                .unwrap()
                .decoded_size,
            decoded.len() as u64
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn retained_transaction_import_is_atomic_repeatable_and_recoverable_with_other_tables() {
        let (root, table, scope, decoded) = fixture();
        let mut meta = super::super::archive::Meta::new(
            10,
            serde_json::json!({"owner":scope.owner,"cluster_id":7}),
        )
        .unwrap();
        meta.id = scope.archive.clone();
        let mut writer = super::super::archive::Writer::open(&root, Some(meta), 1 << 20)
            .await
            .unwrap();
        let keeper = Keeper::new(&root, scope.clone(), &table).unwrap();
        let written = receipt(&scope, &decoded, Compression::Lz4);
        let (_, index) = keeper
            .retain(&table, &decoded, Compression::Lz4, written.clone())
            .unwrap();
        let first = codec::read_frame(&mut decoded.as_slice()).unwrap().unwrap();
        let mut other_schema = first.extension().unwrap().unwrap().schema.unwrap();
        other_schema["id"] = serde_json::json!(table.id + 10);
        other_schema["name"] = serde_json::json!({"O":"other","L":"other"});
        other_schema["table_name"] = serde_json::json!("other");
        let other_table = Table::from_value_mode(&other_schema, "test", "other", true).unwrap();
        let mut key = other_table.prefix.clone();
        key.extend_from_slice(&(40_u64 ^ (1 << 63)).to_be_bytes());
        let row = crate::cdcpb::event::Row {
            key,
            value: vec![0],
            start_ts: 11,
            commit_ts: 20,
            op_type: 1,
            ..Default::default()
        };
        let other = codec::Record::row(&other_table, &row, None)
            .unwrap()
            .unwrap();

        writer.begin().await.unwrap();
        assert!(writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        assert!(!writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        writer.append(vec![other.clone()]).await.unwrap();
        let mut reader = super::super::archive::Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 10);
        assert_eq!(reader.first(10, 20).await.unwrap(), None);
        drop(reader);
        writer.abort().await.unwrap();
        assert!(keeper.load(&table, &written.name, &index).is_ok());
        drop(writer);

        let mut writer = super::super::archive::Writer::open(&root, None, 1 << 20)
            .await
            .unwrap();
        writer.begin().await.unwrap();
        assert!(writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        writer.append(vec![other]).await.unwrap();
        writer
            .commit(writer.meta.capture.clone(), 20, 10)
            .await
            .unwrap();
        let mut reader = super::super::archive::Reader::open(&root).await.unwrap();
        assert_eq!(reader.meta().await.unwrap().resolved, 20);
        let rows = reader.batch(20, 0, 1 << 20).await.unwrap();
        assert_eq!(rows.len(), 3);
        let mut counts = std::collections::BTreeMap::new();
        for (_, record) in rows {
            let schema = record.extension().unwrap().unwrap().schema.unwrap();
            let id = Table::from_value(&schema, "", "").unwrap().id;
            *counts.entry(id).or_insert(0) += 1;
        }
        assert_eq!(
            counts,
            [(table.id, 2), (other_table.id, 1)].into_iter().collect()
        );
        drop(reader);
        writer.begin().await.unwrap();
        assert!(!writer
            .import_retained(&keeper, &table, &written.name, &index)
            .await
            .unwrap());
        writer.abort().await.unwrap();
        drop(writer);
        fs::remove_dir_all(root).unwrap();
    }
