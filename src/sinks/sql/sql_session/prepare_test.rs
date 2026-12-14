use super::*;
use sqlx::Connection;

async fn identity(down: &mut MySqlConnection) -> Result<(u64, String)> {
    Ok(sqlx::query_as("SELECT CONNECTION_ID(),VERSION()")
        .fetch_one(down)
        .await?)
}

async fn metadata_tables(down: &mut MySqlConnection) -> Result<()> {
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_SCHEMA='tidb_cdc' AND TABLE_NAME IN ('worker_sessions','worker_connections')")
        .fetch_one(down).await?;
    ensure!(count == 2, "claim metadata tables were not recovered");
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable SQL_PREPARE_TEST_TARGET real MySQL or TiDB"]
async fn fresh_prepare_recovers_metadata_and_keeps_physical_identity() -> Result<()> {
    let url = std::env::var("SQL_PREPARE_TEST_TARGET")?;
    let mut down = crate::sql_sink::connect(&url).await?;
    let mut admin = crate::sql_sink::connect(&url).await?;
    let expected = identity(&mut down).await?;
    let db = format!("prepare_guard_{}", uuid::Uuid::new_v4().simple());
    admin.execute(format!("CREATE DATABASE `{db}`;CREATE TABLE `{db}`.marker(id INT PRIMARY KEY);INSERT INTO `{db}`.marker VALUES(7)").as_str()).await?;
    admin.execute("DROP DATABASE IF EXISTS tidb_cdc").await?;
    ensure!(
        prepare(&mut down).await? == expected,
        "cold prepare identity changed"
    );
    metadata_tables(&mut admin).await?;

    let mut timings = Vec::new();
    for _ in 0..5 {
        let start = std::time::Instant::now();
        for _ in 0..100 {
            ensure!(
                prepare(&mut down).await? == expected,
                "warm prepare identity changed"
            );
        }
        timings.push(start.elapsed().as_secs_f64());
    }
    // Removing metadata from a separate connection invalidates any warm
    // statement/server plan while the claimant's physical connection stays live.
    for table in ["worker_sessions", "worker_connections"] {
        admin
            .execute(format!("DROP TABLE tidb_cdc.{table}").as_str())
            .await?;
        ensure!(
            prepare(&mut down).await? == expected,
            "missing-table recovery reused another identity"
        );
        metadata_tables(&mut admin).await?;
    }
    admin.execute("DROP DATABASE tidb_cdc").await?;
    ensure!(
        prepare(&mut down).await? == expected,
        "missing-database recovery changed identity"
    );
    metadata_tables(&mut admin).await?;

    // Exercise the actual server's cached-statement invalidation and consume
    // its error before the production prepare path recovers the missing table.
    down.execute("PREPARE metadata_probe FROM 'SELECT COUNT(*) FROM tidb_cdc.worker_sessions';EXECUTE metadata_probe").await?;
    admin.execute("DROP TABLE tidb_cdc.worker_sessions").await?;
    let error = down.execute("EXECUTE metadata_probe").await.unwrap_err();
    let code = error
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number());
    if expected.1.contains("TiDB") {
        ensure!(
            code == Some(8113),
            "unexpected TiDB cached-schema error: {error}"
        );
    }
    ensure!(
        prepare(&mut down).await? == expected,
        "cached-schema failure did not recover"
    );
    metadata_tables(&mut admin).await?;
    down.execute("DEALLOCATE PREPARE metadata_probe").await?;

    let marker: i64 = sqlx::query_scalar(&format!("SELECT id FROM `{db}`.marker"))
        .fetch_one(&mut admin)
        .await?;
    ensure!(
        marker == 7,
        "metadata recovery changed an unrelated namespace"
    );
    let mut other = crate::sql_sink::connect(&url).await?;
    let next = identity(&mut other).await?;
    ensure!(
        next.0 != expected.0 && prepare(&mut other).await? == next,
        "prepare reused a different physical connection's identity"
    );
    admin
        .execute(
            format!(
                "KILL {} {}",
                if expected.1.contains("TiDB") {
                    "TIDB"
                } else {
                    "CONNECTION"
                },
                expected.0
            )
            .as_str(),
        )
        .await?;
    ensure!(
        prepare(&mut down).await.is_err(),
        "killed connection returned a cached successful identity"
    );
    ensure!(
        prepare(&mut other).await? == next,
        "independent connection lost its identity"
    );
    admin
        .execute(format!("DROP DATABASE `{db}`").as_str())
        .await?;
    let _ = down.close().await;
    other.close().await?;
    admin.close().await?;
    timings.sort_by(f64::total_cmp);
    println!(
        "SQL_PREPARE_RESULT {}",
        serde_json::json!({"completed":true,"calls_per_sample":100,"samples":timings,"median_seconds_per_100":timings[2],"cold_recovered":true,"both_tables_recovered":true,"database_recovered":true,"cached_schema_error_code":code,"physical_identity_fresh":true,"unrelated_namespace_preserved":true,"killed_connection_rejected":true})
    );
    Ok(())
}
