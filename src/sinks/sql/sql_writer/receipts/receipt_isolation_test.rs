use super::*;
use sqlx::{Connection, Executor};

#[tokio::test]
#[ignore = "requires RECEIPT_ISOLATION_TEST_TARGET with TiDB or MySQL"]
async fn acknowledged_receipts_remain_independent_of_a_blocked_replay_flush() -> Result<()> {
    let uri = std::env::var("RECEIPT_ISOLATION_TEST_TARGET")?;
    let mut first = crate::sql_sink::connect(&uri).await?;
    let mut second = crate::sql_sink::connect(&uri).await?;
    let mut witness = crate::sql_sink::connect_witness(&uri).await?;
    first
        .execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
        .await?;
    first.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.dml_commits(feed VARBINARY(512),ts BIGINT UNSIGNED,schema_hash BINARY(32) NOT NULL,done BOOLEAN NOT NULL,PRIMARY KEY(feed,ts)) ENGINE=InnoDB").await?;
    let feed = format!("isolation-{}", std::process::id());
    let hash = [7u8; 32];
    sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,1000,?,1)")
        .bind(&feed)
        .bind(hash.as_slice())
        .execute(&mut first)
        .await?;
    let commits = (1..=64).collect::<Vec<u64>>();
    let mut blocked = first.begin().await?;
    sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,1,?,0)")
        .bind(&feed)
        .bind(hash.as_slice())
        .execute(&mut *blocked)
        .await?;
    assert_eq!(
        pending(&mut blocked, &feed, 0, hash, &commits).await?,
        commits
    );
    let mut independent = second.begin().await?;
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        pending(&mut independent, &feed, 0, hash, &[1000, 1001]),
    )
    .await;
    // Release the first transaction before propagating a timeout. The strict
    // old-production negative must close its SQL sessions and leave a receipt.
    blocked.rollback().await?;
    let outcome = result.map_err(anyhow::Error::from).and_then(|r| r);
    if let Ok(stamps) = &outcome {
        assert_eq!(stamps, &[1001]);
        independent.commit().await?;
    } else {
        independent.rollback().await?;
    }
    println!(
        "RECEIPT_ISOLATION_INDEPENDENT_SECONDS {}",
        started.elapsed().as_secs_f64()
    );
    outcome?;
    let rows: Vec<(u64, bool)> =
        sqlx::query_as("SELECT ts,done FROM tidb_cdc.dml_commits WHERE feed=? ORDER BY ts")
            .bind(&feed)
            .fetch_all(&mut witness)
            .await?;
    assert_eq!(rows, [(1000, true)]);
    for connection in [&mut first, &mut second, &mut witness] {
        let isolation: String = sqlx::query_scalar("SELECT @@SESSION.transaction_isolation")
            .fetch_one(connection)
            .await?;
        assert_eq!(isolation, "READ-COMMITTED");
    }
    let registry = crate::sql_session::registry_pool(&uri, &feed, None).await?;
    let (old_id, isolation): (u64, String) =
        sqlx::query_as("SELECT CONNECTION_ID(),@@SESSION.transaction_isolation")
            .fetch_one(&registry)
            .await?;
    assert_eq!(isolation, "READ-COMMITTED");
    sqlx::query(&format!("KILL CONNECTION {old_id}"))
        .execute(&mut witness)
        .await?;
    let (new_id, isolation): (u64, String) =
        sqlx::query_as("SELECT CONNECTION_ID(),@@SESSION.transaction_isolation")
            .fetch_one(&registry)
            .await?;
    assert_ne!(old_id, new_id);
    assert_eq!(isolation, "READ-COMMITTED");
    registry.close().await;
    sqlx::query("DELETE FROM tidb_cdc.dml_commits WHERE feed=?")
        .bind(&feed)
        .execute(&mut witness)
        .await?;
    first.close().await?;
    second.close().await?;
    witness.close().await?;
    Ok(())
}
