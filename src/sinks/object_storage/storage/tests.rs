    use super::*;
    #[path = "tests/header_file_tests.rs"]
    mod header_file_tests;
    #[path = "tests/header_tests.rs"]
    mod header_tests;
    fn memory() -> Storage {
        Storage {
            selectors: None,
            spec: Spec::parse("s3://test/data?protocol=canal-json").unwrap(),
            feed: "test".into(),
            prefix: "data".into(),
            store: Backend::Object(Arc::new(object_store::memory::InMemory::new())),
            registry: MySqlPoolOptions::new()
                .connect_lazy("mysql://root@127.0.0.1:1/unused")
                .unwrap(),
            session: Mutex::new(Session::new()),
            published: Arc::new(AtomicU64::new(0)),
            group: None,
            _cleanup: None,
        }
    }
    #[tokio::test]
    async fn storage_selectors_project_canal_data_and_csv_headers_and_values() {
        use base64::Engine;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let original = &fixture["original_wire_input"];
        let table = Table::from_value(&original["table_info"], "test", "t").unwrap();
        let decode = |v: &Value| {
            base64::engine::general_purpose::STANDARD
                .decode(v.as_str().unwrap())
                .unwrap()
        };
        let values = table
            .wire_values(&decode(&original["row_key"]), &decode(&original["after"]["row_v2"]))
            .unwrap();
        let mut sink = memory();
        let config = serde_json::json!({"sink":{"column_selectors":[
            {"matcher":["*.*"],"columns":["id"]},
            {"matcher":["*.*"],"columns":["*"]}
        ]}});
        sink.spec = Spec::native("file:///tmp/test?protocol=canal-json", &config).unwrap();
        sink.selectors = Some(sink.spec.column_selectors.as_ref().unwrap().compile(None).unwrap());
        let encoded = sink.encode(&table, 123, Some(&values), None).unwrap();
        let event: Value = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(event["data"][0].as_object().unwrap().len(), 1);
        assert!(event["data"][0].get("id").is_some());

        sink.spec.protocol = Protocol::Csv;
        sink.spec.csv.output_field_header = true;
        sink.spec.csv.output_old_value = true;
        let header = sink.spec.csv.header_selected(&table, "\n", sink.selector(&table)).unwrap();
        assert!(header.ends_with(b"ticdc-meta$is-update,id\n"));
        let bytes = sink.encode(&table, 123, Some(&values), Some(&values)).unwrap();
        let csv = String::from_utf8(bytes).unwrap();
        assert_eq!(csv.lines().count(), 2);
        for row in csv.lines() {
            assert_eq!(row.split(',').count(), 5, "{row}");
        }
    }
    #[tokio::test]
    async fn canal_storage_encoder_keeps_source_rowkey_distinct_from_snapshot_absence() {
        let mut sink = memory();
        sink.spec.canal.output_row_key = true;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let original = &fixture["original_wire_input"];
        let table = Table::from_value(&original["table_info"], "test", "t").unwrap();
        use base64::Engine;
        let key = base64::engine::general_purpose::STANDARD
            .decode(original["row_key"].as_str().unwrap())
            .unwrap();
        let value = base64::engine::general_purpose::STANDARD
            .decode(original["after"]["row_v2"].as_str().unwrap())
            .unwrap();
        let values = table.wire_values(&key, &value).unwrap();
        let ts = original["commit_ts"].as_u64().unwrap();
        for (key, expected) in [
            (Some(key.as_slice()), original["row_key"].clone()),
            (None, Value::Null),
        ] {
            let encoded = sink
                .encode_with_key(&table, ts, Some(&values), None, key)
                .unwrap();
            assert!(encoded.ends_with(sink.spec.terminator.as_bytes()));
            let packet: Value = serde_json::from_slice(&encoded).unwrap();
            assert_eq!(packet["_tidb"]["rowkey"], expected);
            assert_eq!(packet["_tidb"]["commitTs"], original["commit_ts"]);
        }
    }
    #[tokio::test]
    async fn physical_snapshot_records_keep_key_value_pairs_through_the_shared_sink() {
        let mut storage = memory();
        storage.spec.canal.output_row_key = true;
        storage.spec.date_separator = "none".into();
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-encoder-options-native.json"
        ))
        .unwrap();
        let input = &fixture["original_wire_input"];
        let table = Table::from_value(&input["table_info"], "test", "t").unwrap();
        let ts = input["commit_ts"].as_u64().unwrap();
        storage
            .session
            .lock()
            .await
            .versions
            .insert(schema_identity(&table).unwrap(), 1);
        use base64::Engine;
        let mut key = base64::engine::general_purpose::STANDARD
            .decode(input["row_key"].as_str().unwrap())
            .unwrap();
        let base = input["after"]["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["value"].clone())
            .collect::<Vec<_>>();
        let mut records = vec![];
        for id in [1u64, 2] {
            let offset = key.len() - 8;
            key[offset..].copy_from_slice(&(id ^ (1 << 63)).to_be_bytes());
            let mut values = base.clone();
            values[0] = json!(id);
            records.push(crate::mq::SnapshotRecord {
                values,
                row_key: key.clone(),
            });
        }
        let storage = Arc::new(storage);
        let sink: Arc<crate::mq::Sink> = storage.clone();
        assert!(sink.snapshot_row_keys());
        sink.snapshot_records(&table, ts, None, &records)
            .await
            .unwrap();
        let session = storage.session.lock().await;
        let bytes = session
            .pending
            .values()
            .flatten()
            .copied()
            .collect::<Vec<_>>();
        let packets = bytes
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice::<Value>(line).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(packets.len(), 2);
        for (packet, record) in packets.iter().zip(&records) {
            assert_eq!(
                packet["_tidb"]["rowkey"],
                base64::engine::general_purpose::STANDARD.encode(&record.row_key)
            );
            assert_eq!(packet["data"][0]["id"], record.values[0].to_string());
            assert_eq!(packet["_tidb"]["commitTs"], json!(ts));
        }
        drop(session);
        sink.flush_rows().await.unwrap();
        assert!(storage.session.lock().await.pending.is_empty());
        assert_eq!(storage.delivery_checkpoint(), 0);
        // Flushing a batch must not acknowledge the whole snapshot TSO: a
        // following batch at the same TSO still has to reach durable files.
        sink.snapshot_records(&table, ts, None, &records[..1])
            .await
            .unwrap();
        assert!(!storage.session.lock().await.pending.is_empty());
        sink.flush_rows().await.unwrap();
        let Backend::Object(store) = &storage.store else {
            unreachable!()
        };
        use tokio_stream::StreamExt;
        let mut objects = store.list(None);
        let mut durable = vec![];
        while let Some(object) = objects.next().await {
            let object = object.unwrap();
            if !object.location.as_ref().ends_with(".json") {
                continue;
            }
            let bytes = store
                .get(&object.location)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            for line in bytes.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
                if let Ok(value) = serde_json::from_slice::<Value>(line) {
                    if value["data"].is_array() {
                        durable.push(value);
                    }
                }
            }
        }
        assert_eq!(durable.len(), 3);
        assert_eq!(storage.delivery_checkpoint(), 0);
    }
    #[test]
    fn storage_options_preserve_only_backend_settings_in_the_uri() {
        let spec=Spec::parse("s3://bucket/prefix?protocol=csv&include-commit-ts=true&binary-encoding-method=hex&endpoint=http%3A%2F%2F127.0.0.1%3A9000&allow-http=true&region=us-east-1").unwrap();
        assert!(spec.csv.include_commit_ts);
        assert_eq!(spec.csv.binary_encoding_method, "hex");
        assert!(!spec.uri.contains("protocol") && !spec.uri.contains("include-commit-ts"));
        assert_eq!(
            serde_json::from_str::<Spec>(&serde_json::to_string(&spec).unwrap()).unwrap(),
            spec
        );
        for uri in [
            "s3://bucket/",
            "s3://bucket/x?access-key=secret",
            "s3://bucket/x?protocol=open-protocol",
            "s3://bucket/x?file-size=1",
            "s3://bucket/x?protocol=canal-json&include-commit-ts=true",
            "s3://bucket/x?protocol=canal-json&enable-tidb-extension=false",
            "s3://bucket/x?file-size=1024&file-size=2048",
        ] {
            assert!(Spec::parse(uri).is_err(), "{uri}");
        }
    }
    #[tokio::test]
    async fn native_storage_projection_consumes_csv_config_and_preserves_uri_precedence() {
        let uri = "file:///tmp/native-storage?flush-interval=20s&delimiter=%7C";
        let request = json!({"sink_uri":uri,"replica_config":{"sink":{"protocol":"csv","terminator":"\n","date_separator":"none","csv":{"include_commit_ts":true,"delimiter":";"},"cloud_storage_config":{"flush_interval":"10s","file_size":2048}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let spec = Spec::native(uri, &prepared.replica).unwrap();
        assert_eq!(spec.protocol, Protocol::Csv);
        assert_eq!(spec.csv.delimiter, "|");
        assert!(spec.csv.include_commit_ts);
        assert_eq!(spec.terminator, "\n");
        assert_eq!(spec.date_separator, "none");
        assert_eq!(spec.file_size, 2048);
        assert_eq!(spec.flush_interval_ms, 20000);
        assert_eq!(spec.uri, "file:///tmp/native-storage");
        let old = serde_json::to_value(Spec::parse("s3://test/data").unwrap()).unwrap();
        assert!(old.get("flush_interval_ms").is_none());
        assert!(old.get("cleanup").is_none());
        let mut configured = prepared.replica.clone();
        configured["sink"]["cloud_storage_config"]["file_expiration_days"] = json!(1);
        configured["sink"]["cloud_storage_config"]["file_cleanup_cron_spec"] = json!("@every 1ms");
        crate::native_create::runtime_guard(&configured, uri)
            .await
            .unwrap();
        let policy = Spec::native(uri, &configured).unwrap().cleanup.unwrap();
        assert_eq!(policy.file_expiration_days, 1);
        assert_eq!(policy.file_cleanup_cron_spec, "@every 1ms");
        let mut unsupported = prepared.replica.clone();
        unsupported["sink"]["cloud_storage_config"]["use_table_id_as_path"] = json!(true);
        assert!(crate::native_create::runtime_guard(&unsupported, uri)
            .await
            .is_err());
        unsupported = prepared.replica;
        unsupported["sink"]["csv"]["output_field_header"] = json!(true);
        crate::native_create::runtime_guard(&unsupported, uri)
            .await
            .unwrap();
        assert!(
            Spec::native(uri, &unsupported)
                .unwrap()
                .csv
                .output_field_header
        );
    }
    #[test]
    fn transient_http_causes_survive_error_wrapping_but_auth_does_not_retry() {
        let error = anyhow::Error::new(HttpError::new(
            HttpErrorKind::Timeout,
            std::io::Error::from(std::io::ErrorKind::TimedOut),
        ))
        .context("object SDK request");
        assert!(unavailable(&classify(error)));
        let error = anyhow::Error::new(object_store::Error::PermissionDenied {
            path: "x".into(),
            source: Box::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        });
        let error = classify(error);
        assert!(error.is::<Fatal>() && !unavailable(&error));
    }
    #[tokio::test]
    async fn metadata_cas_preserves_ahead_publication_and_rejects_stale_writes() {
        let sink = memory();
        sink.probe().await.unwrap();
        sink.resolved(10).await.unwrap();
        let (_, old) = sink.get("metadata", 1024).await.unwrap().unwrap();
        sink.resolved(20).await.unwrap();
        sink.resolved(9).await.unwrap();
        let error = sink
            .put(
                "metadata",
                br#"{"checkpoint-ts":8}"#.to_vec(),
                PutMode::Update(old),
            )
            .await
            .unwrap_err();
        assert!(conflict(&error));
        let (bytes, _) = sink.get("metadata", 1024).await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap()["checkpoint-ts"],
            20
        );
    }
    #[tokio::test]
    async fn explicit_reset_is_token_idempotent_and_reopens_the_skipped_interval() {
        let sink = memory();
        sink.resolved(100).await.unwrap();
        sink.reset_checkpoint(10, "first").await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 10);
        let (bytes, version) = sink.get("metadata", 1024).await.unwrap().unwrap();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["checkpoint-ts"], 10);
        assert_eq!(value["_ticdc_rs_resume_token"], "first");
        sink.reset_checkpoint(10, "first").await.unwrap();
        let (_, same) = sink.get("metadata", 1024).await.unwrap().unwrap();
        assert_eq!(version, same);
        sink.resolved(50).await.unwrap();
        sink.resolved(9).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 50);
        sink.reset_checkpoint(10, "first").await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 50);
        sink.reset_checkpoint(5, "second").await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 5);
    }
    #[tokio::test]
    async fn confirmed_publication_skips_old_rows_without_masking_new_decode_errors() {
        let sink = memory();
        sink.resolved(10).await.unwrap();
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/decimal-rows.json")).unwrap();
        let table = Table::from_value(&fixture["table_info"], "db", "table").unwrap();
        // These bytes cannot decode. A confirmed replay must not encode again;
        // an unconfirmed transaction must still validate its source row.
        let mut row = Row {
            commit_ts: 9,
            op_type: 1,
            value: vec![1, 2, 3],
            ..Default::default()
        };
        sink.rows(&table, &[row.clone()]).await.unwrap();
        sink.snapshot_rows(&table, 9, None, &[vec![]])
            .await
            .unwrap();
        row.commit_ts = 11;
        assert!(sink.rows(&table, &[row]).await.is_err());
        assert_eq!(sink.published.load(Ordering::Acquire), 10);
    }
    #[tokio::test]
    async fn abandoned_dispatcher_indices_never_overwrite_a_later_session() {
        let sink = memory();
        let mut session = Session::new();
        let first = session.id.clone();
        sink.file(&mut session, "db/table/10", b"first".to_vec())
            .await
            .unwrap();
        session.rotate();
        let second = session.id.clone();
        assert_ne!(first, second);
        sink.file(&mut session, "db/table/10", b"replay".to_vec())
            .await
            .unwrap();
        for (id, expected) in [(first, b"first".to_vec()), (second, b"replay".to_vec())] {
            let path = format!("db/table/10/CDC_{id}_{:020}.json", 1);
            assert_eq!(sink.get(&path, 1024).await.unwrap().unwrap().0, expected);
            let (bytes, _) = sink
                .get(&format!("db/table/10/meta/CDC_{id}.index"), 1024)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                String::from_utf8(bytes).unwrap(),
                format!("CDC_{id}_{:020}.json\n", 1)
            );
        }
    }
    #[tokio::test]
    async fn stale_successful_retry_cannot_regress_an_index_within_one_session() {
        let sink = memory();
        let mut session = Session::new();
        sink.file(&mut session, "db/table/10", b"one".to_vec())
            .await
            .unwrap();
        let index = format!("db/table/10/meta/CDC_{}.index", session.id);
        let (_, old) = sink.get(&index, 1024).await.unwrap().unwrap();
        sink.file(&mut session, "db/table/10", b"two".to_vec())
            .await
            .unwrap();
        sink.file(&mut session, "db/table/10", b"three".to_vec())
            .await
            .unwrap();
        let late = format!("CDC_{}_{:020}.json\n", session.id, 2).into_bytes();
        assert!(conflict(
            &sink
                .put(&index, late, PutMode::Update(old))
                .await
                .unwrap_err()
        ));
        let (current, _) = sink.get(&index, 1024).await.unwrap().unwrap();
        assert!(String::from_utf8(current)
            .unwrap()
            .ends_with("00000000000000000003.json\n"));
    }
    fn buffered_table(sink: &Storage) -> Table {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/decimal-rows.json")).unwrap();
        let table = Table::from_value(&fixture["table_info"], "db", "table").unwrap();
        // Isolate file publication from the SQL schema-version registry.
        sink.session
            .try_lock()
            .unwrap()
            .versions
            .insert(hash(table.fingerprint.as_bytes()), 123);
        table
    }
    async fn objects(sink: &Storage, suffix: &str) -> Vec<(String, Vec<u8>)> {
        use tokio_stream::StreamExt;
        let Backend::Object(store) = &sink.store else {
            unreachable!()
        };
        let all = store.list(None).collect::<Vec<_>>().await;
        let mut result = Vec::new();
        for item in all {
            let path = item.unwrap().location;
            if path.as_ref().ends_with(suffix) {
                result.push((
                    path.to_string(),
                    store
                        .get(&path)
                        .await
                        .unwrap()
                        .bytes()
                        .await
                        .unwrap()
                        .to_vec(),
                ));
            }
        }
        result.sort();
        result
    }
    #[tokio::test]
    async fn filtered_delivery_reuses_the_published_storage_schema_version() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        let table = buffered_table(&sink);
        let identity = schema_identity(&table).unwrap();
        for (deferred, filtered) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut delivered = table.clone();
            delivered.delivery(deferred, filtered).unwrap();
            assert_eq!(schema_identity(&delivered).unwrap(), identity);
            tokio::time::timeout(
                Duration::from_secs(1),
                sink.messages(&delivered, vec![(200, None, b"row\n".to_vec())]),
            )
            .await
            .expect("delivery policy must reuse the known schema without a registry connection")
            .unwrap();
        }
        sink.resolved(200).await.unwrap();
        let data = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(path, _)| !path.contains("/meta/"))
            .collect::<Vec<_>>();
        assert_eq!(data.len(), 1);
        assert!(data[0].0.contains("/db/table/123/"));
        assert_eq!(data[0].1, b"row\nrow\nrow\nrow\n");
        let mut changed: Value = serde_json::from_str(&table.fingerprint).unwrap();
        changed["update_timestamp"] = json!(124);
        let changed = Table::from_value(&changed, "db", "table").unwrap();
        assert_ne!(schema_identity(&changed).unwrap(), identity);
    }

    #[tokio::test]
    #[ignore = "requires disposable STORAGE_VERSION_TEST_TARGET"]
    async fn real_storage_schema_versions_preserve_legacy_policy_aliases() -> Result<()> {
        let target = std::env::var("STORAGE_VERSION_TEST_TARGET")?;
        let pool = MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&target)
            .await?;
        sqlx::query("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .execute(&pool)
            .await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.storage_schemas (feed VARBINARY(512),fingerprint VARBINARY(64),version BIGINT UNSIGNED NOT NULL,PRIMARY KEY(feed,fingerprint)) ENGINE=InnoDB").execute(&pool).await?;
        let mut sink = memory();
        sink.registry = pool.clone();
        sink.feed = format!("storage-version-{}", uuid::Uuid::new_v4().simple());
        let mut info: Value = serde_json::from_str(&buffered_table(&sink).fingerprint)?;
        info["update_timestamp"] = json!(10);
        let table = Table::from_value(&info, "db", "table")?;
        sink.session.lock().await.versions.clear();
        sink.ddl(
            &[("db".into(), "table".into())],
            &[&table],
            100,
            3,
            "CREATE TABLE t(id INT)",
        )
        .await?;
        let mut delivered = table.clone();
        delivered.delivery(false, true)?;
        assert_eq!(
            sink.version(&mut *sink.session.lock().await, &delivered, None)
                .await?,
            100
        );

        let legacy_feed = format!("{}-legacy", sink.feed);
        let original_feed = sink.feed.clone();
        sink.feed = legacy_feed.clone();
        sink.session.lock().await.versions.clear();
        delivered.delivery(true, true)?;
        let legacy = hash(delivered.fingerprint.as_bytes());
        sqlx::query("INSERT INTO tidb_cdc.storage_schemas VALUES (?,?,?)")
            .bind(&legacy_feed)
            .bind(&legacy)
            .bind(500_u64)
            .execute(&pool)
            .await?;
        for (deferred, filtered) in [(true, true), (false, false), (false, true), (true, false)] {
            delivered.delivery(deferred, filtered)?;
            sink.session.lock().await.versions.clear();
            assert_eq!(
                sink.version(&mut *sink.session.lock().await, &delivered, None)
                    .await?,
                500
            );
        }
        let canonical: u64 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
        )
        .bind(&legacy_feed)
        .bind(schema_identity(&table)?)
        .fetch_one(&pool)
        .await?;
        let retained: u64 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.storage_schemas WHERE feed=? AND fingerprint=?",
        )
        .bind(&legacy_feed)
        .bind(&legacy)
        .fetch_one(&pool)
        .await?;
        assert_eq!((canonical, retained), (500, 500));
        info["id"] = json!(table.id + 1);
        let other = Table::from_value(&info, "db", "table")?;
        assert_eq!(
            sink.version(&mut *sink.session.lock().await, &other, None)
                .await?,
            10
        );
        let published = objects(&sink, ".json").await;
        sink.observe_schema(&other, 600).await?;
        // Reconnecting must preserve a filtered TRUNCATE's new physical ID
        // without publishing its query or changing Source TableInfo metadata.
        sink.session.lock().await.versions.clear();
        assert_eq!(
            sink.version(&mut *sink.session.lock().await, &other, None)
                .await?,
            600
        );
        assert_eq!(objects(&sink, ".json").await, published);
        assert_eq!(
            serde_json::from_str::<Value>(&other.fingerprint)?["update_timestamp"],
            json!(10)
        );
        sqlx::query("DELETE FROM tidb_cdc.storage_schemas WHERE feed=? OR feed=?")
            .bind(&original_feed)
            .bind(&legacy_feed)
            .execute(&pool)
            .await?;
        pool.close().await;
        println!("STORAGE_SCHEMA_VERSION_RECEIPT {{\"ddl_dml_version\":100,\"migrated_legacy_version\":500,\"legacy_row_retained\":true,\"cold_policy_variants\":4,\"other_table_version\":10,\"filtered_truncate_version\":600,\"filtered_ddl_unpublished\":true,\"raw_update_timestamp\":10}}");
        Ok(())
    }

    #[tokio::test]
    async fn transport_batches_join_until_the_resolved_publication_barrier() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        let table = buffered_table(&sink);
        for bytes in [
            b"first\n".to_vec(),
            b"second\n".to_vec(),
            b"third\n".to_vec(),
        ] {
            sink.messages(&table, vec![(20, None, bytes)])
                .await
                .unwrap();
        }
        assert!(objects(&sink, ".json")
            .await
            .iter()
            .all(|(path, _)| path.contains("/meta/schema_")));
        assert!(objects(&sink, ".index").await.is_empty());
        assert!(sink.get("metadata", 1024).await.unwrap().is_none());
        sink.resolved(20).await.unwrap();
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].1, b"first\nsecond\nthird\n");
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.published.load(Ordering::Acquire), 20);
    }
    fn native_transaction_rows(sink: &Storage) -> (Table, Vec<Row>, u64) {
        use base64::Engine;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-transaction-native.json"
        ))
        .unwrap();
        let input = &fixture["observations"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| {
                r["root"] == "TestCanalJSONAppendTxnEventEncoderWithCallback"
                    && r["kind"] == "append_txn"
            })
            .unwrap()["data"]["input"];
        let table = Table::from_value(&input["table_info"], "test", "t").unwrap();
        sink.session
            .try_lock()
            .unwrap()
            .versions
            .insert(schema_identity(&table).unwrap(), 123);
        let ts = input["commit_ts"].as_u64().unwrap();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(input["rows"][0]["after"]["row_v2"].as_str().unwrap())
            .unwrap();
        let rows = (1u64..=6)
            .map(|id| {
                let mut key = vec![b't'];
                key.extend_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
                key.extend_from_slice(b"_r");
                key.extend_from_slice(&(id ^ (1 << 63)).to_be_bytes());
                let mut value = bytes.clone();
                *value.last_mut().unwrap() = b'a' + id as u8;
                Row {
                    key,
                    value,
                    commit_ts: ts,
                    op_type: 1,
                    ..Default::default()
                }
            })
            .collect();
        (table, rows, ts)
    }
    #[tokio::test]
    async fn canal_transaction_is_not_split_at_file_size_or_limited_as_one_row() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        sink.spec.max_message_bytes = 512;
        sink.spec.file_size = 1024;
        let (table, rows, ts) = native_transaction_rows(&sink);
        sink.rows(&table, &rows).await.unwrap();
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        assert!(files[0].1.len() > sink.spec.file_size);
        let values = serde_json::Deserializer::from_slice(&files[0].1)
            .into_iter::<Value>()
            .map(|value| value.unwrap())
            .collect::<Vec<_>>();
        assert_eq!(values.len(), 6);
        assert_eq!(
            values
                .iter()
                .map(|v| v["data"][0]["a"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["ab", "ac", "ad", "ae", "af", "ag"]
        );
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.resolved(ts).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), ts);
        assert_eq!(objects(&sink, ".index").await.len(), 1);
    }
    #[tokio::test]
    async fn canal_snapshot_batch_uses_the_transaction_limit_and_framing() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        sink.spec.max_message_bytes = 512;
        sink.spec.file_size = 1024;
        let (table, rows, ts) = native_transaction_rows(&sink);
        let values = rows
            .iter()
            .map(|r| table.wire_values(&r.key, &r.value).unwrap())
            .collect::<Vec<_>>();
        sink.snapshot_rows(&table, ts, None, &values).await.unwrap();
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        assert_eq!(
            serde_json::Deserializer::from_slice(&files[0].1)
                .into_iter::<Value>()
                .map(|value| value.unwrap())
                .count(),
            6
        );
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.flush_rows().await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.resolved(ts).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), ts);
    }
    #[tokio::test]
    async fn file_size_flushes_early_and_metadata_failure_cannot_acknowledge_pending_rows() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        sink.spec.file_size = 1024;
        let table = buffered_table(&sink);
        sink.messages(&table, vec![(20, None, vec![b'a'; 1024])])
            .await
            .unwrap();
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.messages(&table, vec![(21, None, b"last".to_vec())])
            .await
            .unwrap();
        sink.put("metadata", b"invalid".to_vec(), PutMode::Create)
            .await
            .unwrap();
        assert!(sink.resolved(21).await.is_err());
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        let Backend::Object(store) = &sink.store else {
            unreachable!()
        };
        store.delete(&sink.path("metadata")).await.unwrap();
        sink.resolved(21).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 21);
        let files = objects(&sink, ".json")
            .await
            .into_iter()
            .filter(|(p, _)| !p.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 2);
        assert!(files.iter().any(|(_, b)| b == b"last"));
    }
    #[tokio::test]
    async fn dispatcher_rotation_preserves_other_buffered_directories() {
        let sink = memory();
        let mut session = Session::new();
        for i in 0..4096 {
            session.indices.insert(
                format!("old/{i}"),
                (
                    1,
                    UpdateVersion {
                        e_tag: None,
                        version: None,
                    },
                ),
            );
        }
        session
            .pending
            .insert("db/second/10".into(), b"second".to_vec());
        session.pending_bytes = 6;
        sink.file(&mut session, "db/first/10", b"first".to_vec())
            .await
            .unwrap();
        let id = session.id.clone();
        sink.flush_pending(&mut session).await.unwrap();
        for (dir, expected) in [("first", b"first".to_vec()), ("second", b"second".to_vec())] {
            assert_eq!(
                sink.get(&format!("db/{dir}/10/CDC_{id}_{:020}.json", 1), 1024)
                    .await
                    .unwrap()
                    .unwrap()
                    .0,
                expected
            );
        }
        assert!(session.pending.is_empty());
        assert_eq!(session.pending_bytes, 0);
    }
    #[tokio::test]
    async fn ddl_intent_row_barrier_preserves_same_tso_delete_across_writer_replacement() {
        let mut storage = memory();
        storage.spec.date_separator = "none".into();
        storage.spec.canal.enable_tidb_extension = true;
        let (table, mut rows, ts) = native_transaction_rows(&storage);
        let mut row = rows.pop().unwrap();
        row.op_type = 2;
        row.old_value = std::mem::take(&mut row.value);
        let storage = Arc::new(storage);
        let sink: Arc<crate::mq::Sink> = storage.clone();
        sink.rows(&table, &[row]).await.unwrap();
        assert!(storage.session.lock().await.pending_bytes > 0);
        assert!(objects(&storage, ".index").await.is_empty());
        // Same barrier used before committing the catalog intent. No DDL or
        // resolved metadata is published yet, so a successor may safely replay.
        sink.flush_rows().await.unwrap();
        assert_eq!(objects(&storage, ".index").await.len(), 1);
        assert_eq!(storage.session.lock().await.pending_bytes, 0);
        assert_eq!(storage.delivery_checkpoint(), 0);
        assert!(storage.get("metadata", 1024).await.unwrap().is_none());
        let Backend::Object(store) = &storage.store else {
            unreachable!()
        };
        let mut replacement = memory();
        replacement.spec = storage.spec.clone();
        replacement.store = Backend::Object(store.clone());
        // Discard the old writer and all its in-memory file/session state.
        drop(sink);
        drop(storage);
        replacement
            .ddl(
                &[("db".into(), "".into())],
                &[],
                ts,
                1,
                "CREATE DATABASE db",
            )
            .await
            .unwrap();
        assert_eq!(replacement.delivery_checkpoint(), 0);
        replacement.resolved(ts).await.unwrap();
        assert_eq!(replacement.delivery_checkpoint(), ts);
        let files = objects(&replacement, ".json")
            .await
            .into_iter()
            .filter(|(path, _)| !path.contains("/meta/schema_"))
            .collect::<Vec<_>>();
        assert_eq!(files.len(), 1);
        let packets = serde_json::Deserializer::from_slice(&files[0].1)
            .into_iter::<Value>()
            .map(|v| v.unwrap())
            .collect::<Vec<_>>();
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0]["type"], "DELETE");
        assert_eq!(packets[0]["_tidb"]["commitTs"], ts);
        assert_eq!(objects(&replacement, ".index").await.len(), 1);
    }

    #[tokio::test]
    async fn ddl_barrier_flushes_old_rows_before_publishing_the_new_schema() {
        let mut sink = memory();
        sink.spec.date_separator = "none".into();
        let table = buffered_table(&sink);
        sink.messages(&table, vec![(20, None, b"old".to_vec())])
            .await
            .unwrap();
        sink.ddl(
            &[("db".into(), "".into())],
            &[],
            21,
            1,
            "CREATE DATABASE db",
        )
        .await
        .unwrap();
        assert_eq!(objects(&sink, ".index").await.len(), 1);
        assert_eq!(sink.session.lock().await.pending_bytes, 0);
        assert_eq!(sink.published.load(Ordering::Acquire), 0);
        sink.resolved(21).await.unwrap();
        assert_eq!(sink.published.load(Ordering::Acquire), 21);
    }
