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
async fn post_flush_validates_catalog_without_advancing_the_sql_barrier() -> Result<()> {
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
    let rows = Rows {
        feed: &feed,
        checkpoint: 10,
        end: 20,
        tables: &[],
        jobs: &Table::absent("mysql", "tidb_ddl_job"),
        pipeline: &mut pipeline,
        catalog: Some(&catalog),
        snapshot: false,
        children: None,
        catalog_check: CatalogCheck::PostFlush {
            check_catalog: true,
        },
    };
    assert!(rows.post_flush_progress());
    rows.check_dispatch_catalog(&mut tx).await?;
    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=11 WHERE feed=?")
        .bind(&feed)
        .execute(&mut *tx)
        .await?;
    assert!(rows.check_dispatch_catalog(&mut tx).await.is_err());
    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=9 WHERE feed=?")
        .bind(&feed)
        .execute(&mut *tx)
        .await?;
    for (json, valid) in [
        (serde_json::to_string_pretty(&catalog)?, true),
        ("{}".to_owned(), false),
    ] {
        sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
            .bind(json)
            .bind(&feed)
            .execute(&mut *tx)
            .await?;
        let result = rows.check_dispatch_catalog(&mut tx).await;
        if valid {
            result?;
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
