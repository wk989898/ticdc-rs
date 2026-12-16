    use super::*;
    #[test]
    fn expired_child_context_is_terminal_but_socket_timeout_retries() {
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            sqlx::mysql::ExecutionTimeout,
        ));
        let error = anyhow::Error::from(error).context("source transaction");
        assert!(crate::sql_timeout::terminal(&error));
        assert!(!retryable(&error));
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "socket read deadline",
        ));
        assert!(retryable(&error.into()));
    }
    #[test]
    fn native_error_window_is_five_seconds_and_repeated_duplicates_do_not_extend_it() {
        let windows = Windows::default();
        let base = Instant::now();
        windows.enter("a", base);
        windows.enter("a", base + Duration::from_secs(4));
        assert!(windows.active("a", base + Duration::from_secs(5)));
        assert!(!windows.active("a", base + Duration::from_secs(5) + Duration::from_nanos(1)));
        assert!(!windows.active("b", base + Duration::from_secs(5)));
        windows.enter("a", base + Duration::from_secs(6));
        assert!(windows.active("a", base + Duration::from_secs(6)));
    }
    #[test]
    fn native_safe_mode_is_strictly_before_dispatcher_creation() {
        let writer = Writer::default();
        assert!(writer.safe(false, 9, 10));
        assert!(!writer.safe(false, 10, 10));
        assert!(writer.safe(true, 11, 10));
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL target via HISTORY_TEST_DOWNSTREAM"]
    async fn ordered_lock_rechecks_catalog_and_pending_progress() -> Result<()> {
        let mut down = MySqlConnection::connect(&std::env::var("HISTORY_TEST_DOWNSTREAM")?).await?;
        crate::worker::metadata(&mut down).await?;
        let feed = format!("ordered-lock-{}", uuid::Uuid::new_v4().simple());
        let catalog = crate::catalog::Catalog {
            catalog_version: 1,
            filter: crate::filter::Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        let mut tx = down.begin().await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,10,?)")
            .bind(&feed)
            .bind(serde_json::to_string(&catalog)?)
            .execute(&mut *tx)
            .await?;
        let root = std::env::temp_dir().join(&feed);
        let mut pipeline = crate::pipeline::Pipeline::new(
            [],
            10,
            &feed,
            &root,
            Default::default(),
            Default::default(),
        )
        .await?;
        let mut rows = Rows {
            feed: &feed,
            checkpoint: 10,
            end: 20,
            tables: &[],
            jobs: &Table::absent("mysql", "tidb_ddl_job"),
            pipeline: &mut pipeline,
            catalog: Some(&catalog),
            snapshot: false,
            children: None,
            catalog_check: CatalogCheck::Ordered {
                digest: None,
                keys: vec![feed.clone()],
                cleanup: true,
            },
        };
        let session = Session {
            feed: &feed,
            checkpoint: 10,
            end: Some(20),
            child_hash: None,
        };
        assert_eq!(rows.lock_root(&mut tx, &session).await?, 10);
        assert!(matches!(
            rows.catalog_check,
            CatalogCheck::Ordered {
                digest: Some(_),
                cleanup: false,
                ..
            }
        ));
        sqlx::query(
            "INSERT INTO tidb_cdc.pending_syncpoints(feed,ts,finished,sink_started) VALUES(?,10,1,1)",
        )
        .bind(&feed)
        .execute(&mut *tx)
        .await?;
        rows.lock_root(&mut tx, &session).await?;
        assert!(matches!(
            rows.catalog_check,
            CatalogCheck::Ordered { cleanup: true, .. }
        ));
        for (json, valid) in [
            (serde_json::to_string_pretty(&catalog)?, true),
            ("{}".to_owned(), false),
        ] {
            sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
                .bind(json)
                .bind(&feed)
                .execute(&mut *tx)
                .await?;
            let result = rows.lock_root(&mut tx, &session).await;
            if valid {
                assert_eq!(result?, 10);
            } else {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("dispatcher catalog changed"));
            }
        }
        tx.rollback().await?;
        drop(pipeline);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
