use super::*;
use sqlx::Connection;

#[tokio::test]
#[ignore = "requires an owned disposable TiDB or MySQL database"]
async fn acknowledged_metadata_ddl_must_make_the_requested_table_visible() {
    let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
    let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
    metadata(&mut connection).await.unwrap();
    // Model the successful no-op returned to a member of a cancelled
    // multi-create job. Existing tables must not be issued DDL again.
    let error = crate::sql_metadata::ensure(
        &mut connection,
        &[
            ("snapshots", "unexpected DDL on an existing table"),
            (
                "missing_member",
                "SET @create_attempts = IFNULL(@create_attempts, 0) + 1",
            ),
        ],
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("tidb_cdc.missing_member"));
    let attempts: i64 = sqlx::query_scalar("SELECT CAST(@create_attempts AS SIGNED)")
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(attempts, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an owned disposable TiDB or MySQL database"]
async fn concurrent_cold_metadata_initialization_and_hot_reopen() {
    let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
    let mut admin = MySqlConnection::connect(&uri).await.unwrap();
    for round in 0..12 {
        sqlx::query("DROP DATABASE IF EXISTS tidb_cdc")
            .execute(&mut admin)
            .await
            .unwrap();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(6));
        let mut tasks = tokio::task::JoinSet::new();
        for worker in 0..6 {
            let uri = uri.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
                crate::configure_session(&mut connection).await.unwrap();
                barrier.wait().await;
                for reopen in 0..2 {
                    if let Err(error) = metadata(&mut connection).await {
                        let recheck: Result<Vec<String>, _> = sqlx::query_scalar(
                            "SELECT CAST(DATA_TYPE AS CHAR) FROM information_schema.columns WHERE table_schema='tidb_cdc' AND table_name='snapshots' AND column_name='last_key'"
                        ).fetch_all(&mut connection).await;
                        let show = sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
                            .fetch_all(&mut connection).await
                            .map(|rows| rows.into_iter().map(|row| row.try_get::<Vec<u8>, _>("Type").unwrap()).collect::<Vec<_>>());
                        panic!("metadata round={round} worker={worker} reopen={reopen}: {error:#}; recheck={recheck:?}; show={show:?}");
                    }
                    let cursor_type: Vec<u8> = sqlx::query(
                        "SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'"
                    ).fetch_one(&mut connection).await.unwrap().try_get("Type").unwrap();
                    assert_eq!(cursor_type, b"longtext".to_vec());
                }
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        let version: u32 = sqlx::query_scalar(
            "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
        )
        .fetch_one(&mut admin)
        .await
        .unwrap();
        assert_eq!(version, 1);
        println!("CONCURRENT_METADATA_ROUND {round}");
    }
}

#[tokio::test]
#[ignore = "requires an owned disposable TiDB or MySQL database"]
async fn snapshot_cursor_migration_preserves_data_and_rejects_a_missing_column() {
    let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
    let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
    sqlx::query("DROP DATABASE IF EXISTS tidb_cdc")
        .execute(&mut connection)
        .await
        .unwrap();
    metadata(&mut connection).await.unwrap();
    sqlx::query("ALTER TABLE tidb_cdc.snapshots MODIFY last_key VARCHAR(512)")
        .execute(&mut connection)
        .await
        .unwrap();
    let cursor = br#"{"id":42,"cursor":"retained snapshot position"}"#.to_vec();
    sqlx::query("INSERT INTO tidb_cdc.snapshots VALUES ('cursor-upgrade',123,?,TRUE,17)")
        .bind(&cursor)
        .execute(&mut connection)
        .await
        .unwrap();
    metadata(&mut connection).await.unwrap();
    let row: (u64, Vec<u8>, bool, u64) = sqlx::query_as(
        "SELECT ts,CAST(last_key AS BINARY),done,rows_copied FROM tidb_cdc.snapshots WHERE feed='cursor-upgrade'"
    ).fetch_one(&mut connection).await.unwrap();
    assert_eq!(row, (123, cursor, true, 17));
    let row = sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
        .fetch_one(&mut connection)
        .await
        .unwrap();
    assert_eq!(
        row.try_get::<Vec<u8>, _>("Type").unwrap(),
        b"longtext".to_vec()
    );
    sqlx::query("ALTER TABLE tidb_cdc.snapshots DROP COLUMN last_key")
        .execute(&mut connection)
        .await
        .unwrap();
    let error = metadata(&mut connection).await.unwrap_err();
    assert!(matches!(
        error.downcast_ref::<sqlx::Error>(),
        Some(sqlx::Error::RowNotFound)
    ));
    assert!(error
        .to_string()
        .contains("read snapshot cursor column directly"));
    assert!(
        sqlx::query("SHOW COLUMNS FROM tidb_cdc.snapshots WHERE Field='last_key'")
            .fetch_optional(&mut connection)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query("DROP DATABASE tidb_cdc")
        .execute(&mut connection)
        .await
        .unwrap();
    println!("SNAPSHOT_CURSOR_MIGRATION_PRESERVED_AND_MISSING_COLUMN_REJECTED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an owned disposable TiDB or MySQL database"]
async fn concurrent_legacy_membership_import_keeps_removals_and_future_versions() {
    let uri = std::env::var("CONCURRENT_METADATA_TARGET").unwrap();
    let mut admin = crate::sql_sink::connect(&uri).await.unwrap();
    sqlx::query("DROP DATABASE IF EXISTS tidb_cdc")
        .execute(&mut admin)
        .await
        .unwrap();
    metadata(&mut admin).await.unwrap();
    sqlx::query(
        "INSERT INTO tidb_cdc.table_owners VALUES ('legacy.a','feed-a'),('legacy.b','feed-b')",
    )
    .execute(&mut admin)
    .await
    .unwrap();
    sqlx::query("DELETE FROM tidb_cdc.metadata_versions WHERE name='table_members'")
        .execute(&mut admin)
        .await
        .unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(6));
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..6 {
        let uri = uri.clone();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            let mut connection = crate::sql_sink::connect(&uri).await.unwrap();
            barrier.wait().await;
            metadata(&mut connection).await.unwrap();
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    let members: Vec<(Vec<u8>, Vec<u8>)> =
        sqlx::query_as("SELECT table_name,feed FROM tidb_cdc.table_members ORDER BY table_name")
            .fetch_all(&mut admin)
            .await
            .unwrap();
    assert_eq!(
        members,
        vec![
            (b"legacy.a".to_vec(), b"feed-a".to_vec()),
            (b"legacy.b".to_vec(), b"feed-b".to_vec())
        ]
    );
    let version: u32 = sqlx::query_scalar(
        "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    assert_eq!(version, 1);
    sqlx::query("DELETE FROM tidb_cdc.table_members WHERE table_name='legacy.a'")
        .execute(&mut admin)
        .await
        .unwrap();
    metadata(&mut admin).await.unwrap();
    let members: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT table_name FROM tidb_cdc.table_members ORDER BY table_name")
            .fetch_all(&mut admin)
            .await
            .unwrap();
    assert_eq!(members, vec![b"legacy.b".to_vec()]);
    sqlx::query("UPDATE tidb_cdc.metadata_versions SET version=2 WHERE name='table_members'")
        .execute(&mut admin)
        .await
        .unwrap();
    let error = metadata(&mut admin).await.unwrap_err();
    assert!(error
        .to_string()
        .contains("unsupported SQL table membership metadata version"));
    let version: u32 = sqlx::query_scalar(
        "SELECT version FROM tidb_cdc.metadata_versions WHERE name='table_members'",
    )
    .fetch_one(&mut admin)
    .await
    .unwrap();
    assert_eq!(version, 2);
    sqlx::query("DROP DATABASE tidb_cdc")
        .execute(&mut admin)
        .await
        .unwrap();
    println!("MEMBERSHIP_MIGRATION_IMPORTED_ONCE_REMOVALS_AND_FUTURE_VERSION_PRESERVED");
}
