    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real MySQL or TiDB"]
    async fn offline_apply_waits_for_managed_session_and_excludes_other_appliers() -> Result<()> {
        let url = std::env::var("ADMISSION_TEST_TARGET")?;
        let meta = Meta::new(100, serde_json::json!({"owner": "1:managed:test"}))?;
        let (previous, _) = connect(&url, &meta, None, None).await?;

        // A disconnected capture's SQL session can outlive it during DDL.
        let mut takeover = std::pin::pin!(connect(&url, &meta, None, None));
        assert!(tokio::time::timeout(Duration::from_secs(2), &mut takeover)
            .await
            .is_err());
        previous.close().await?;
        let (current, checkpoint) = takeover.await?;
        assert_eq!(checkpoint, meta.base);

        let error = connect(&url, &meta, None, None).await.unwrap_err();
        assert!(error.to_string().contains("another redo applier"));
        current.close().await?;
        Ok(())
    }

    #[test]
    fn decoded_schema_cache_tracks_complete_metadata_and_bounds_retained_memory() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/sql-batch-native.json"))
                .unwrap();
        let mut schema = fixture["tables"]["pk"].clone();
        schema["db_name"] = "cache_db".into();
        schema["table_name"] = "items".into();
        let mut cache = DecodedSchemas::default();
        let first = cache.get(&schema).unwrap();
        assert!(std::sync::Arc::ptr_eq(&first, &cache.get(&schema).unwrap()));
        let mut changed = schema.clone();
        changed["cols"][1]["name"] = serde_json::json!({"O":"renamed","L":"renamed"});
        let renamed = cache.get(&changed).unwrap();
        assert!(!std::sync::Arc::ptr_eq(&first, &renamed));
        assert_eq!(renamed.columns[1].name, "renamed");
        changed["ticdc_rs_filtered_data"] = true.into();
        let filtered = cache.get(&changed).unwrap();
        assert!(filtered.filtered_data && !renamed.filtered_data);
        changed["cols"][0]["state"] = 0.into();
        assert!(cache.get(&changed).is_err());
        assert!(std::sync::Arc::ptr_eq(&first, &cache.get(&schema).unwrap()));
        for i in 0..100 {
            let mut next = schema.clone();
            next["table_name"] = format!("items_{i}").into();
            cache.get(&next).unwrap();
            assert!(cache.entries.len() <= 32 && cache.bytes <= DECODED_SCHEMA_BUDGET);
        }
        let mut oversized = schema.clone();
        oversized["comment"] = "x".repeat(1 << 18).into();
        let before = (cache.entries.len(), cache.bytes);
        let large = cache.get(&oversized).unwrap();
        assert!(!std::sync::Arc::ptr_eq(
            &large,
            &cache.get(&oversized).unwrap()
        ));
        assert_eq!((cache.entries.len(), cache.bytes), before);
        let wide: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/redo-wide-ycsb-schema.json"
        ))
        .unwrap();
        let decoded = cache.get(&wide).unwrap();
        assert_eq!(decoded.columns.len(), 101);
        assert!(std::sync::Arc::ptr_eq(&decoded, &cache.get(&wide).unwrap()));
        assert!(cache.bytes <= DECODED_SCHEMA_BUDGET);
    }
    #[test]
    fn validation_proofs_expire_change_root_and_exclude_unversioned_schemas() {
        let mut cache = ValidationCache::default();
        let (mut schemas, since) = cache.begin("root-a");
        schemas.insert("schema-v1".into());
        schemas.insert("native:db.table".into());
        cache.finish("root-a", schemas, since);
        assert_eq!(cache.begin("root-a").0, HashSet::from(["schema-v1".into()]));
        let (_, original_since) = cache.begin("root-a");
        assert_eq!(original_since, since); // Reuse must not extend the proof.
        assert!(cache.begin("root-b").0.is_empty());
        cache.finish(
            "root-b",
            HashSet::from(["schema-v2".into()]),
            Instant::now() - Duration::from_secs(2),
        );
        assert!(cache.begin("root-b").0.is_empty());
        cache.finish(
            "root-b",
            (0..129).map(|n| format!("schema-{n}")).collect(),
            Instant::now(),
        );
        assert!(cache.begin("root-b").0.is_empty());
        cache.finish(
            "root-b",
            HashSet::from(["x".repeat((1 << 20) + 1)]),
            Instant::now(),
        );
        assert!(cache.begin("root-b").0.is_empty());
    }

    use crate::ddl_audit::{Chunk, Row};
    use serde_json::Value;

    #[test]
    fn native_redo_text_and_binary_have_distinct_sql_encodings() {
        let bytes = M::Binary("中国".as_bytes().to_vec());
        assert_eq!(
            native_sql(&bytes, 254, 0, "gbk", chrono_tz::UTC).unwrap(),
            "CONVERT(X'e4b8ade59bbd' USING utf8mb4)"
        );
        assert_eq!(
            native_sql(&bytes, 252, 1, "binary", chrono_tz::UTC).unwrap(),
            "X'e4b8ade59bbd'"
        );
        assert_eq!(
            native_sql(&M::Nil, 254, 0, "gbk", chrono_tz::UTC).unwrap(),
            "NULL"
        );
        assert_eq!(
            native_sql(
                &M::String("2001-09-09 09:46:40.123456".into()),
                7,
                0,
                "binary",
                crate::sql_timestamp::zone("Asia/Shanghai").unwrap()
            )
            .unwrap(),
            "CONVERT_TZ('2001-09-09 09:46:40.123456','Asia/Shanghai','+00:00')"
        );
    }

    #[test]
    fn managed_session_identity_uses_the_manifest_generation_and_rejects_missing_binding() {
        let state =
            serde_json::json!({"cluster_id":7,"owner":"7:managed:controller:feed/redo/generation"});
        let first = Meta::new(10, state.clone()).unwrap();
        let second = Meta::new(10, state).unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(
            session_feed(&first).unwrap(),
            session_feed(&second).unwrap()
        );
        assert_eq!(source_cluster(&first).unwrap(), 7);
        let unbound = Meta::new(10, serde_json::json!({"cluster_id":0,"owner":null})).unwrap();
        assert!(session_feed(&unbound).is_err());
        assert!(source_cluster(&unbound).is_err());
    }

    #[test]
    fn exchange_needs_two_schemas_and_declared_ordinary_row_proofs() -> Result<()> {
        let f: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/exchange-job.json"))?;
        let exchange = crate::exchange::Exchange::from_job(&f["job"])?;
        let before = f["before"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| Table::from_value(s, "", ""))
            .collect::<Result<Vec<_>>>()?;
        let after = before
            .iter()
            .map(|t| Ok(serde_json::from_str(&exchange.after(t)?.fingerprint)?))
            .collect::<Result<Vec<Value>>>()?;
        let ext = Extension {
            before: before
                .iter()
                .map(|t| serde_json::from_str(&t.fingerprint))
                .collect::<std::result::Result<_, _>>()?,
            after,
            job: Some(f["job"].clone()),
            ..Default::default()
        };
        let record =
            |ext| Record::ddl("exchange_probe", "nt", 115, 100, 42, &exchange.query(), ext);
        assert!(declare_ddl(&record(Extension::default())?, &mut HashMap::new()).is_err());
        assert!(declare_ddl(&record(ext.clone())?, &mut HashMap::new()).is_err());
        let mut checks = HashMap::new();
        declare_ddl(
            &record(Extension {
                ddl_totals: Some(vec![Some(2), Some(1)]),
                ..ext
            })?,
            &mut checks,
        )?;
        assert_eq!(checks.len(), 2);
        Ok(())
    }

    #[test]
    fn ddl_proofs_require_declarations_and_preserve_native_none_frames() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/generated-tables.json"))
                .unwrap();
        let table = Table::from_value(&fixture["tables"][0]["table_info"], "db", "t").unwrap();
        let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let ext = Extension {
            before: vec![schema.clone()],
            after: vec![schema],
            job: Some(serde_json::json!({"id":1})),
            ..Default::default()
        };
        let record = |ext| {
            Record::ddl(
                "db",
                "t",
                table.id,
                100,
                60,
                "ALTER TABLE t COMMENT='x'",
                ext,
            )
            .unwrap()
        };
        let mut checks = HashMap::new();
        let error = declare_ddl(&record(ext.clone()), &mut checks)
            .err()
            .unwrap();
        assert!(error.is::<ddl::Fatal>());
        assert!(checks.is_empty());
        let legacy = record(Extension::default()).encode().unwrap();
        assert!(!Record::decode(&legacy)
            .unwrap()
            .value
            .get("_ticdc_rs")
            .text()
            .unwrap()
            .contains("ddl_totals"));
        declare_ddl(
            &record(Extension {
                ddl_totals: Some(vec![Some(1)]),
                ..ext
            }),
            &mut checks,
        )
        .unwrap();
        assert_eq!(checks[&table.fingerprint].total, 1);
        let proof = Record::ddl_proof(
            &table,
            100,
            Chunk {
                rows: vec![Row {
                    keys: Some(vec!["1".into()]),
                    values: vec![(7, serde_json::json!({"json":1.0,"types":["DOUBLE"]}))],
                    count: 1,
                }],
                total: Some(1),
            },
        )
        .unwrap();
        let mut bytes = Vec::new();
        super::super::codec::write_frame(&mut bytes, &proof).unwrap();
        let decoded = super::super::codec::read_frame(&mut bytes.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(decoded.kind().unwrap(), 2);
        assert_eq!(decoded.ts().unwrap(), 100);
        assert_eq!(decoded.value.get("ddl").get("type").uint().unwrap(), 0);
        let ext = decoded.extension().unwrap().unwrap();
        assert_eq!(
            proof_schema(&decoded, &ext).unwrap().fingerprint,
            table.fingerprint
        );
        let chunk = ext.ddl_rows.unwrap();
        assert_eq!(chunk.total, Some(1));
        assert_eq!(chunk.rows[0].values[0].1["types"][0], "DOUBLE");
        assert_eq!(chunk.rows[0].keys.as_ref().unwrap()[0], "1");
    }
