    use super::*;

    #[tokio::test]
    async fn native_local_probe_differs_from_external_file_existence_check() {
        let root =
            std::env::temp_dir().join(format!("ticdc-rs-preflight-{}", uuid::Uuid::new_v4()));
        tokio::fs::create_dir_all(&root).await.unwrap();
        let probe = root.join("file.test");
        tokio::fs::write(&probe, b"keep for file backend")
            .await
            .unwrap();
        let raw = format!("file://{}", root.display());
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        assert_eq!(
            tokio::fs::read(&probe).await.unwrap(),
            b"keep for file backend"
        );
        let raw = format!("local://{}", root.display());
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        assert!(!probe.exists());
        tokio::fs::create_dir(&probe).await.unwrap();
        let raw = format!("nfs://{}", root.display());
        let error = check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap_err();
        assert_eq!(error.code, Some("CDC:ErrStorageInitialize"));
        assert!(probe.is_dir());
        let raw = "noop://owned-fixture".to_string();
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        let external = root.join("new-external/deep");
        let raw = format!("file://{}", external.display());
        check(StorageCheck {
            uri: Uri::parse(&raw).unwrap(),
            raw_uri: raw,
        })
        .await
        .unwrap();
        assert_eq!(
            std::fs::metadata(&external).unwrap().permissions().mode() & 0o777,
            0o777
        );
        assert_eq!(
            std::fs::metadata(external.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o777
        );
        tokio::fs::remove_dir_all(root).await.unwrap();
    }
