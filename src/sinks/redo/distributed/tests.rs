    use super::*;
    use serde_json::json;

    #[test]
    fn ddl_private_recovery_requires_identical_bytes_and_an_unshared_regular_file() {
        let root = std::env::temp_dir().join(format!("redo-ddl-recovery-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("segment.pending");
        let mut file = archive::secure_file(&path).unwrap();
        file.write_all(b"durable DDL").unwrap();
        file.sync_all().unwrap();
        drop(file);
        recover_private_segment(&path, b"durable DDL").unwrap();
        assert!(recover_private_segment(&path, b"different!!").is_err());
        let link = root.join("link");
        std::os::unix::fs::symlink(&path, &link).unwrap();
        assert!(recover_private_segment(&link, b"durable DDL").is_err());
        let hard = root.join("hard");
        fs::hard_link(&path, &hard).unwrap();
        assert!(recover_private_segment(&path, b"durable DDL").is_err());
        assert_eq!(fs::read(&path).unwrap(), b"durable DDL");
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn s3_transport_cache_is_bounded_and_keys_complete_archive_credentials() {
        let cache = Mutex::new(VecDeque::new());
        let uri = "s3://bucket/archive?endpoint=http://127.0.0.1:1&region=us-east-1&provider=minio&access-key=test&secret-access-key=test";
        let first = cached_location(&cache, uri)
            .unwrap()
            .client()
            .await
            .unwrap();
        let second = cached_location(&cache, uri)
            .unwrap()
            .client()
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        let changed = cached_location(&cache, &format!("{uri}&session-token=changed"))
            .unwrap()
            .client()
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &changed));
        for i in 0..16 {
            let next = uri.replace("/archive?", &format!("/archive_{i}?"));
            cached_location(&cache, &next).unwrap();
            assert!(cache.lock().unwrap().len() <= 8);
        }
        let reopened = cached_location(&cache, uri)
            .unwrap()
            .client()
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&first, &reopened));
        let count = cache.lock().unwrap().len();
        assert!(
            !cached_location(&cache, "file:///tmp/redo-cache-local-test")
                .unwrap()
                .s3
        );
        assert_eq!(cache.lock().unwrap().len(), count);
    }
    #[test]
    fn an_evicted_receipt_reconnects_without_overwriting_private_segment_bytes() {
        let root = std::env::temp_dir().join(format!("redo-receipt-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let path = root.join("segment.log.pending");
        let bytes = b"a segment persisted before its receipt was evicted";
        let mut file = new_private_segment(&path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let error = new_private_segment(&path).unwrap_err();
        assert!(error.is::<Retry>());
        assert!(!crate::retry::terminal(&error));
        assert_eq!(persist_error(error).0, StatusCode::CONFLICT);
        assert_eq!(fs::read(&path).unwrap(), bytes);
        let error = new_private_segment(&root.join("absent/segment.log.pending")).unwrap_err();
        assert!(!error.is::<Retry>());
        assert_eq!(persist_error(error).0, StatusCode::INTERNAL_SERVER_ERROR);
        let error = object_store::Error::AlreadyExists {
            path: "private/segment.log".into(),
            source: std::io::Error::new(std::io::ErrorKind::AlreadyExists, "private object exists")
                .into(),
        };
        assert_eq!(persist_error(error.into()).0, StatusCode::CONFLICT);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn only_a_completed_exact_redo_request_can_reuse_its_segment_receipt() {
        let value = json!({
            "actor_revision":17,"source":7,"feed":"7:redo:archive",
            "coordinator":"coordinator","epoch":11,"capture":"writer",
            "assignment":{"table":42,"revision":13,"replica":"range"},
            "span":{"table_id":42,"start":[1],"end":[9]},
            "uri":"file:///tmp/redo-test","owner":"parent/redo/epoch",
            "name":"segment.log","compression":"none","remaining":1024,
            "concurrency":1,"data":STANDARD.encode(b"the complete native segment")
        });
        let request: Request = serde_json::from_value(value.clone()).unwrap();
        let fingerprint = request.fingerprint().unwrap();
        let mut history = VecDeque::from([json!({
            "request_sha256":fingerprint,"acknowledged":false,
            "segment":{"capture":"writer","name":"segment.log","size":34,"sha":"a".repeat(64)}
        })]);
        assert!(completed_write(&history, &fingerprint).unwrap().is_none());
        history[0]["acknowledged"] = json!(true);
        let receipt = completed_write(&history, &fingerprint).unwrap().unwrap();
        assert_eq!(receipt.name, request.name);
        assert_eq!(receipt.capture, request.capture);
        for (field, changed) in [
            ("actor_revision", json!(18)),
            ("source", json!(8)),
            ("feed", json!("7:redo:replacement")),
            ("coordinator", json!("replacement")),
            ("epoch", json!(12)),
            ("capture", json!("replacement")),
            (
                "assignment",
                json!({"table":42,"revision":14,"replica":"range"}),
            ),
            ("span", json!({"table_id":42,"start":[2],"end":[9]})),
            ("uri", json!("file:///tmp/replacement")),
            ("owner", json!("parent/redo/replacement")),
            ("name", json!("replacement.log")),
            ("compression", json!("lz4")),
            ("remaining", json!(32)),
            ("concurrency", json!(2)),
            (
                "data",
                json!(STANDARD.encode(b"different data with the same name")),
            ),
        ] {
            let mut changed_request = value.clone();
            changed_request[field] = changed;
            let changed_request: Request = serde_json::from_value(changed_request).unwrap();
            assert!(
                completed_write(&history, &changed_request.fingerprint().unwrap())
                    .unwrap()
                    .is_none(),
                "reused a receipt after changing {field}"
            );
        }
    }
