    use super::*;
    #[test]
    fn local_aliases_follow_go_path_bytes_and_child_paths() {
        use std::os::unix::ffi::OsStrExt;
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/redo-local-native.json"))
                .unwrap();
        for case in cases.as_array().unwrap() {
            let raw = case["uri"].as_str().unwrap();
            let result = archive::storage(raw);
            if case.get("error").is_some() {
                assert!(result.is_err(), "{raw}");
                continue;
            }
            let root = result.unwrap();
            let hex = root
                .as_os_str()
                .as_bytes()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            assert_eq!(hex, case["value"]["root_hex"].as_str().unwrap(), "{raw}");
            let location = Location::parse(raw).unwrap();
            assert!(!location.s3);
            assert_eq!(location.root, root);
            let child = location
                .child(&["controller", "feed", "generation"])
                .unwrap();
            assert_eq!(child.root, root.join("controller/feed/generation"), "{raw}");
            assert_eq!(Location::parse(&child.uri).unwrap().root, child.root);
        }
    }
    #[tokio::test]
    async fn local_aliases_share_capture_locks_and_discover_one_generation() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-local-{}", archive::unique_id().unwrap()));
        std::fs::create_dir(&root).unwrap();
        let prefix = reqwest::Url::from_directory_path(&root)
            .unwrap()
            .to_string();
        let uri = |scheme: &str| format!("{scheme}:{}", &prefix["file:".len()..]);
        let child = Location::parse(&uri("nfs"))
            .unwrap()
            .child(&["controller", "feed", "generation"])
            .unwrap();
        let mut writer = archive::Writer::open_location(
            &child,
            Some(Meta::new(10, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        for scheme in ["file", "local", "nfs"] {
            let selected = Location::parse(&uri(scheme))
                .unwrap()
                .resolve()
                .await
                .unwrap();
            assert_eq!(selected.root, child.root);
            assert!(archive::Writer::open_location(&selected, None, 1 << 20)
                .await
                .is_err());
        }
        writer.close().await.unwrap();
        drop(writer);
        let selected = Location::parse(&uri("local"))
            .unwrap()
            .resolve()
            .await
            .unwrap();
        archive::Writer::open_location(&selected, None, 1 << 20)
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        let second = Location::parse(&uri("file"))
            .unwrap()
            .child(&["second"])
            .unwrap();
        archive::Writer::open_location(
            &second,
            Some(Meta::new(20, serde_json::json!({})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
        assert!(Location::parse(&uri("nfs"))
            .unwrap()
            .resolve()
            .await
            .is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
    fn client() -> Arc<Client> {
        let store = Arc::new(object_store::memory::InMemory::new());
        Arc::new(Client {
            probe_store: store.clone(),
            control_store: store.clone(),
            store,
            prefix: "test".into(),
            native_identity: b"test-store".to_vec(),
            attributes: Attributes::new(),
            mutex: Mutex::new(()),
            probed: AtomicBool::new(false),
            catalog: Mutex::new((None, BTreeMap::new())),
        })
    }
    #[tokio::test]
    async fn paged_index_supports_cold_reads_sweep_and_retirement() {
        let client = client();
        let writer = client.claim(None).await.unwrap();
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        let segments = (1..=4).map(|seq| Segment {
            name: format!("ticdc-rs_default_{}_row_{seq}.log", meta.id),
            size: 128,
            sha: "a".repeat(64),
            min_ts: 10,
            max_ts: 10,
            first_seq: seq,
            last_seq: seq,
        }).collect::<Vec<_>>();
        let head = client.compact_index(segments.clone(), 300).await.unwrap();
        let pages = client.read_index(&head).await.unwrap().pages;
        assert_eq!(pages.len(), segments.len());
        let (mut root, version) = client.owned(&writer.token).await.unwrap();
        root.head = Some(head.clone());
        root.meta = Some(meta.clone());
        root.last_seq = 4;
        root.depth = 128;
        assert!(client.cas(&root, Some(version)).await.unwrap());
        client.sweep(&writer.token).await.unwrap();
        let catalog = client.catalog(&root).await.unwrap();
        assert_eq!(catalog.into_values().collect::<Vec<_>>(), segments);
        assert!(client.publish(&writer.token, &meta, &[], &[segments[0].name.clone()], false)
            .await.unwrap());
        client.finish(&writer.token).await.unwrap();
        let root = client.root().await.unwrap().unwrap();
        assert_eq!(client.catalog(&root).await.unwrap().len(), 3);
        for pointer in pages.iter().chain(std::iter::once(&head)) {
            assert!(client.get(&pointer.key, LIMIT).await.unwrap().is_none());
        }
    }
    async fn native_fixture(client: &Client, directory: &str) {
        for (name, bytes) in crate::redo::native::tests::sample_archive() {
            client
                .store
                .put(&client.path(&format!("{directory}{name}")), bytes.into())
                .await
                .unwrap();
        }
    }
    fn native_location(client: Arc<Client>) -> Location {
        let mut location =
            Location::parse("s3://bucket/test?endpoint=http://127.0.0.1:1&region=us-east-1")
                .unwrap();
        location.client = Arc::new(tokio::sync::OnceCell::new_with(Some(client)));
        location.root =
            std::env::temp_dir().join(format!("native-s3-test-{}", archive::unique_id().unwrap()));
        location
    }
    #[tokio::test]
    async fn s3_multi_tso_publication_keeps_aborted_prefix_private_and_publishes_every_commit() {
        let client = client();
        let location = native_location(client.clone());
        let mut writer = archive::Writer::open_location(
            &location,
            Some(Meta::new(10, serde_json::json!({"source_ts":10})).unwrap()),
            1 << 20,
        )
        .await
        .unwrap();
        let record = |ts| {
            codec::Record::ddl(
                "db",
                "items",
                1,
                ts,
                3,
                "CREATE TABLE db.items(id INT)",
                Default::default(),
            )
            .unwrap()
        };
        writer.begin().await.unwrap();
        for ts in [11, 12] {
            writer.append(vec![record(ts)]).await.unwrap();
        }
        assert!(writer.publication_bytes() > 0);
        let committed = client.root().await.unwrap().unwrap();
        assert_eq!(committed.meta.as_ref().unwrap().resolved, 10);
        assert_eq!(committed.meta.as_ref().unwrap().capture["source_ts"], 10);
        assert!(client.catalog(&committed).await.unwrap().is_empty());
        writer.abort().await.unwrap();
        assert_eq!(writer.publication_bytes(), 0);
        let aborted = client.root().await.unwrap().unwrap();
        assert_eq!(aborted.last_seq, committed.last_seq);
        assert_eq!(aborted.meta.as_ref().unwrap().resolved, 10);
        assert!(client.catalog(&aborted).await.unwrap().is_empty());
        writer.begin().await.unwrap();
        for ts in 11..=42 {
            writer.append(vec![record(ts)]).await.unwrap();
        }
        writer
            .commit(serde_json::json!({"source_ts":42}), 42, 10)
            .await
            .unwrap();
        let published = client.root().await.unwrap().unwrap();
        assert_eq!(published.meta.as_ref().unwrap().resolved, 42);
        assert_eq!(published.meta.as_ref().unwrap().capture["source_ts"], 42);
        assert_eq!(client.catalog(&published).await.unwrap().len(), 32);
        let cold = native_location(client.clone());
        let mut reader = archive::Reader::open_location(&cold).await.unwrap();
        let mut after = 10;
        for expected in 11..=42 {
            let ts = reader.first(after, 42).await.unwrap().unwrap();
            assert_eq!(ts, expected);
            let rows = reader.batch(ts, 0, 1 << 20).await.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1.ts().unwrap(), ts);
            after = ts;
        }
        assert_eq!(reader.first(after, 42).await.unwrap(), None);
        reader.close().await.unwrap();
        writer.close().await.unwrap();
        drop(reader);
        drop(writer);
        std::fs::remove_dir_all(location.root).unwrap();
        std::fs::remove_dir_all(cold.root).unwrap();
    }
    #[tokio::test]
    async fn native_s3_cold_reader_indexes_objects_without_publication_writes() {
        let client = client();
        native_fixture(&client, "").await;
        // A similarly named sibling prefix must not be included.
        client
            .store
            .put(&ObjectPath::from("test-other/invalid.meta"), vec![1].into())
            .await
            .unwrap();
        let location = native_location(client.clone()).resolve().await.unwrap();
        let before = client.objects().await.unwrap();
        let meta = archive::read_meta(&location).await.unwrap();
        let mut reader = archive::Reader::open_location(&location).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
            .fetch_one(&mut reader.db)
            .await
            .unwrap();
        assert_eq!(count, 4);
        let ts = reader
            .first(meta.base, meta.resolved)
            .await
            .unwrap()
            .unwrap();
        let batch = reader.batch(ts, 0, 64 << 20).await.unwrap();
        assert!(!batch.is_empty());
        assert!(batch.iter().all(|(_, r)| r.extension().unwrap().is_none()));
        reader.close().await.unwrap();
        std::fs::remove_dir_all(&location.root).unwrap();
        let cold = native_location(client.clone());
        assert_eq!(archive::read_meta(&cold).await.unwrap().id, meta.id);
        assert_eq!(before, client.objects().await.unwrap());
        assert!(!client.probed.load(Ordering::Acquire));
        assert!(client.root().await.unwrap().is_none());
    }
    #[tokio::test]
    async fn native_s3_lz4_index_reuses_private_decoded_files_during_replay() {
        let client = client();
        native_fixture(&client, "").await;
        for (name, object) in client.objects().await.unwrap() {
            if name.ends_with(".log") {
                let bytes = client
                    .store
                    .get(&object.location)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap();
                let compressed = crate::redo::Compression::Lz4
                    .encode(bytes.to_vec())
                    .unwrap();
                client
                    .store
                    .put(&object.location, compressed.into())
                    .await
                    .unwrap();
            }
        }
        let location = native_location(client);
        let mut reader = archive::Reader::open_location(&location).await.unwrap();
        let meta = reader.meta().await.unwrap();
        let ts = reader
            .first(meta.base, meta.resolved)
            .await
            .unwrap()
            .unwrap();
        assert!(!reader.batch(ts, 0, 64 << 20).await.unwrap().is_empty());
        reader.close().await.unwrap();
        std::fs::remove_dir_all(location.root).unwrap();
    }
    #[tokio::test]
    async fn native_s3_large_plain_and_lz4_segments_are_not_limited_by_rust_publication_size() {
        let mut record = codec::Record::ddl(
            "db",
            "t",
            1,
            20,
            3,
            &format!("CREATE TABLE db.t(id INT) /*{}*/", "x".repeat(1 << 20)),
            Default::default(),
        )
        .unwrap();
        if let msgpack::Value::Map(fields) = &mut record.value {
            fields.retain(|(key, _)| !matches!(key,msgpack::Value::String(s) if s=="_ticdc_rs"));
        }
        let mut bytes = Vec::new();
        for _ in 0..65 {
            codec::write_frame(&mut bytes, &record).unwrap();
        }
        assert!(bytes.len() as u64 > super::super::compression::MAX_DECODED);
        for compressed in [false, true] {
            let client = client();
            let data = if compressed {
                use std::io::Write;
                let mut writer = lz4_flex::frame::FrameEncoder::new(Vec::new());
                writer.write_all(&bytes).unwrap();
                writer.finish().unwrap()
            } else {
                bytes.clone()
            };
            client
                .store
                .put(
                    &client.path("capture_default_large_meta_id.meta"),
                    codec::meta(10, 30).unwrap().into(),
                )
                .await
                .unwrap();
            client
                .store
                .put(
                    &client.path("capture_default_large_ddl_20_id.log"),
                    data.into(),
                )
                .await
                .unwrap();
            let location = native_location(client);
            let mut reader = archive::Reader::open_location(&location).await.unwrap();
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
                .fetch_one(&mut reader.db)
                .await
                .unwrap();
            assert_eq!(count, 65);
            let batch = reader.batch(20, 0, 1 << 20).await.unwrap();
            assert_eq!(batch.len(), 1);
            assert!(batch[0].1.extension().unwrap().is_none());
            reader.close().await.unwrap();
            std::fs::remove_dir_all(location.root).unwrap();
        }
    }
    #[tokio::test]
    async fn native_s3_rejects_stale_etags_rust_fragments_and_writer_takeover() {
        let client = client();
        native_fixture(&client, "").await;
        let objects = client.objects().await.unwrap();
        let object = objects
            .iter()
            .find(|(n, _)| n.ends_with(".meta"))
            .unwrap()
            .1;
        client
            .store
            .put(&object.location, vec![0].into())
            .await
            .unwrap();
        assert!(client.native_get(object, 65536).await.is_err());
        native_fixture(&client, "").await;
        assert!(client.claim(None).await.is_err());
        assert!(!client.probed.load(Ordering::Acquire));
        client
            .store
            .put(&client.path("_ticdc_rs/data/orphan.bin"), vec![1].into())
            .await
            .unwrap();
        assert!(client
            .native_metadata()
            .await
            .unwrap_err()
            .to_string()
            .contains("publication"));
        client
            .store
            .put(
                &client.path(CONTROL),
                b"broken control manifest".to_vec().into(),
            )
            .await
            .unwrap();
        let location = native_location(client);
        assert!(archive::read_meta(&location).await.is_err());
    }
    #[tokio::test]
    async fn native_s3_discovers_one_directory_and_rejects_multiple_even_for_one_feed() {
        let client = client();
        native_fixture(&client, "a/").await;
        let one = native_location(client.clone()).resolve().await.unwrap();
        assert!(one.uri.starts_with("s3://bucket/test/a?"));
        native_fixture(&client, "b/").await;
        assert!(native_location(client)
            .resolve()
            .await
            .err()
            .unwrap()
            .to_string()
            .contains("multiple archives"));
    }
    #[test]
    fn locations_use_native_s3_options_and_reject_incomplete_credentials() {
        let uri="s3://bucket/prefix?endpoint=http%3A%2F%2F127.0.0.1%3A19000&allow-http=true&region=us-east-1";
        let location = Location::parse(uri).unwrap();
        assert!(location.s3);
        assert!(location.root.is_absolute());
        let child = location
            .child(&["controller", "feed", "generation"])
            .unwrap();
        assert!(child.uri.contains("/prefix/controller/feed/generation?"));
        for uri in [
            "s3:///prefix",
            "s3://bucket/prefix?access-key=x",
            "s3://bucket/prefix?acl=private",
        ] {
            assert!(Location::parse(uri).is_err(), "{uri}");
        }
        let role = Location::parse(
            "s3://bucket/prefix?role-arn=arn:aws:iam::123456789012:role/rust-reference-fixture",
        )
        .unwrap();
        assert!(role.s3);
        assert!(role
            .child(&["controller", "feed", "generation"])
            .unwrap()
            .uri
            .contains("role-arn="));
    }
    #[test]
    fn cache_bindings_hide_uri_credentials_and_accept_legacy_markers() {
        let uri = "s3://bucket/prefix?access-key=fake-id&secret-access-key=fake-secret";
        let location = Location::parse(uri).unwrap();
        assert!(location.cache_matches(uri));
        let marker = location.cache_identity();
        assert!(marker.starts_with("sha256:"));
        assert!(!marker.contains("fake-id") && !marker.contains("fake-secret"));
        assert!(location.cache_matches(&marker));
        let different = Location::parse("s3://bucket/other").unwrap();
        assert!(!different.cache_matches(&marker));
    }
    #[tokio::test]
    async fn conditional_owner_claims_fence_previous_sessions() {
        let client = client();
        let first = client.claim(None).await.unwrap();
        assert!(client.claim(None).await.is_err());
        let second = client.claim(Some(&first.token)).await.unwrap();
        assert!(client.renew(&first.token, true).await.is_err());
        assert!(client.renew(&second.token, true).await.is_ok());
    }
    #[tokio::test]
    async fn expired_leases_cannot_publish_or_resurrect_after_gc_can_proceed() {
        let client = client();
        let writer = client.claim(None).await.unwrap();
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        client
            .publish(&writer.token, &meta, &[], &[], false)
            .await
            .unwrap();
        let (_, pin) = client.pin(None).await.unwrap();
        let (mut root, version) = client.load().await.unwrap().unwrap();
        let expired = now().unwrap() - 1;
        root.owner.as_mut().unwrap().expires = expired;
        root.readers.get_mut(&pin.token).unwrap().expires = expired;
        assert!(client.cas(&root, Some(version)).await.unwrap());
        assert!(!root.has_readers().unwrap());
        assert!(client.owned(&writer.token).await.is_err());
        assert!(client.renew(&writer.token, true).await.is_err());
        assert!(client.renew(&pin.token, false).await.is_err());
        assert!(client.pin(Some(&writer.token)).await.is_err());
        // A process can resume before its heartbeat task is scheduled.
        pin.expires.store(expired, Ordering::Release);
        assert!(pin.check().is_err());
        assert!(client.claim(None).await.is_ok());
    }
    #[tokio::test]
    async fn takeover_reclaims_only_the_fenced_writers_delivery_pins() {
        let client = client();
        let first = client.claim(None).await.unwrap();
        let meta = Meta::new(10, serde_json::json!({})).unwrap();
        client
            .publish(&first.token, &meta, &[], &[], false)
            .await
            .unwrap();
        let (_, delivery) = client.pin(Some(&first.token)).await.unwrap();
        let (_, independent) = client.pin(None).await.unwrap();
        let second = client.claim(Some(&first.token)).await.unwrap();
        let root = client.root().await.unwrap().unwrap();
        assert!(!root.readers.contains_key(&delivery.token));
        assert!(root.readers.contains_key(&independent.token));
        assert!(client.pin(Some(&first.token)).await.is_err());
        assert!(client.pin(Some(&second.token)).await.is_ok());
    }
    #[tokio::test]
    async fn only_published_catalogs_are_visible_and_reader_pins_fence_gc() {
        let client = client();
        let writer = client.claim(None).await.unwrap();
        let mut meta = Meta::new(10, serde_json::json!({})).unwrap();
        assert!(client
            .publish(&writer.token, &meta, &[], &[], false)
            .await
            .unwrap());
        client.finish(&writer.token).await.unwrap();
        let (root, pin) = client.pin(None).await.unwrap();
        assert_eq!(root.meta.unwrap().resolved, 10);
        meta.checkpoint = 20;
        meta.resolved = 20;
        meta.retained_from = Some(20);
        assert!(!client
            .publish(&writer.token, &meta, &[], &[], true)
            .await
            .unwrap());
        client.release(&pin.token, false).await.unwrap();
        assert!(client
            .publish(&writer.token, &meta, &[], &[], true)
            .await
            .unwrap());
        client.finish(&writer.token).await.unwrap();
        let root = client.root().await.unwrap().unwrap();
        assert_eq!(root.meta.unwrap().floor(), 20);
    }
    async fn renewal_hold(lease: &Lease, role: &str) {
        if std::env::var("TEST_REDO_RENEWAL_ROLE").ok().as_deref() != Some(role) {
            return;
        }
        let initial = lease.expires.load(Ordering::Acquire);
        tokio::time::timeout(Duration::from_secs(45), async {
            loop {
                lease.check().unwrap();
                if lease.expires.load(Ordering::Acquire) > initial {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap();
    }
    #[tokio::test]
    #[ignore = "requires a disposable S3 bucket via TEST_REDO_S3_URI"]
    async fn real_s3_conditional_publication_native_promotion_and_cold_read() {
        let base = std::env::var("TEST_REDO_S3_URI").unwrap();
        let mut location = Location::parse(&base)
            .unwrap()
            .child(&[&archive::unique_id().unwrap()])
            .unwrap();
        let client = location.client().await.unwrap();
        let writer = client.claim(None).await.unwrap();
        renewal_hold(&writer, "writer").await;
        let mut meta = Meta::new(10, serde_json::json!({})).unwrap();
        client
            .publish(&writer.token, &meta, &[], &[], false)
            .await
            .unwrap();
        client.finish(&writer.token).await.unwrap();
        let record = codec::Record::ddl(
            "db",
            "t",
            1,
            20,
            3,
            &format!(
                "CREATE TABLE db.t(id INT PRIMARY KEY) /*{}*/",
                "x".repeat(super::super::multipart::PART_SIZE * 2)
            ),
            Default::default(),
        )
        .unwrap();
        let mut bytes = Vec::new();
        codec::write_frame(&mut bytes, &record).unwrap();
        let name = format!(
            "ticdc-rs_default_{}_ddl_20_{}.log",
            meta.id,
            archive::unique_id().unwrap()
        );
        let segment = Segment {
            name: name.clone(),
            size: bytes.len() as u64,
            sha: hash(&bytes),
            min_ts: 20,
            max_ts: 20,
            first_seq: 101,
            last_seq: 101,
        };
        let local = std::env::temp_dir().join(format!(
            "ticdc-rs-s3-test-{}",
            archive::unique_id().unwrap()
        ));
        std::fs::create_dir(&local).unwrap();
        std::fs::write(local.join(&name), &bytes).unwrap();
        client.stage(&local, &segment, 2).await.unwrap();
        assert!(client.stage(&local, &segment, 2).await.is_err());
        assert!(client.get(&name, LIMIT).await.unwrap().is_none());
        assert_eq!(
            client.root().await.unwrap().unwrap().meta.unwrap().resolved,
            10
        );
        meta.resolved = 20;
        client
            .publish(
                &writer.token,
                &meta,
                std::slice::from_ref(&segment),
                &[],
                false,
            )
            .await
            .unwrap();
        assert!(client.get(&name, LIMIT).await.unwrap().is_none());
        let (root, pin) = client.pin(None).await.unwrap();
        renewal_hold(&pin, "reader").await;
        assert_eq!(root.meta.as_ref().unwrap().resolved, 20);
        assert_eq!(client.catalog(&root).await.unwrap()[&name], segment);
        let download = local.join("download");
        client.download(&segment, &download).await.unwrap();
        assert_eq!(std::fs::read(download.join(&name)).unwrap(), bytes);
        location.root = local.join("cache");
        for checkpoint in [10, 15] {
            let mut reader = archive::Reader::open_location(&location).await.unwrap();
            assert_eq!(reader.first(checkpoint, 20).await.unwrap(), Some(20));
            assert_eq!(reader.batch(20, 0, 1024).await.unwrap()[0].0, 101);
            reader.close().await.unwrap();
        }
        client.finish(&writer.token).await.unwrap();
        assert!(client.get(&name, LIMIT).await.unwrap().is_some());
        assert!(client.get(&stage(&name), LIMIT).await.unwrap().is_none());
        let independent = Client::open(&location.uri).await.unwrap();
        assert!(independent.claim(None).await.is_err());
        let replacement = independent.claim(Some(&writer.token)).await.unwrap();
        assert!(client.owned(&writer.token).await.is_err());
        meta.checkpoint = 20;
        meta.retained_from = Some(20);
        assert!(!independent
            .publish(
                &replacement.token,
                &meta,
                &[],
                std::slice::from_ref(&name),
                true
            )
            .await
            .unwrap());
        pin.close().await.unwrap();
        assert!(independent
            .publish(
                &replacement.token,
                &meta,
                &[],
                std::slice::from_ref(&name),
                true
            )
            .await
            .unwrap());
        independent.collect(&replacement.token).await.unwrap();
        assert!(independent.get(&name, LIMIT).await.unwrap().is_none());
        assert!(independent
            .catalog(&independent.root().await.unwrap().unwrap())
            .await
            .unwrap()
            .is_empty());
        replacement.close().await.unwrap();
        drop(writer);
        assert_eq!(independent.root().await.unwrap().unwrap().last_seq, 101);
        // Even an entirely pruned catalog keeps the allocation cursor. A cold
        // writer must not reuse a DDL witness/intent identity after GC.
        let mut resumed = archive::Writer::open_location(&location, None, 1 << 20)
            .await
            .unwrap();
        resumed.begin().await.unwrap();
        resumed
            .append(vec![codec::Record::ddl(
                "db",
                "t",
                1,
                30,
                3,
                "CREATE TABLE db.t(id INT PRIMARY KEY)",
                Default::default(),
            )
            .unwrap()])
            .await
            .unwrap();
        resumed.commit(serde_json::json!({}), 30, 20).await.unwrap();
        resumed.close().await.unwrap();
        drop(resumed);
        std::fs::remove_dir_all(&location.root).unwrap();
        let mut reader = archive::Reader::open_location(&location).await.unwrap();
        assert_eq!(reader.first(20, 30).await.unwrap(), Some(30));
        assert_eq!(reader.batch(30, 0, 1024).await.unwrap()[0].0, 102);
        reader.close().await.unwrap();
        std::fs::remove_dir_all(local).unwrap();
    }
