use super::*;
use sqlx::{Connection, Executor};

#[tokio::test]
#[ignore = "requires RECEIPT_TEST_TARGET with TiDB or MySQL"]
async fn real_orphan_retirement_is_atomic_bounded_and_nonblocking() -> Result<()> {
    let uri = std::env::var("RECEIPT_TEST_TARGET")?;
    let mut down = MySqlConnection::connect(&uri).await?;
    down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
        .await?;
    down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.dml_commits (feed VARBINARY(512), ts BIGINT UNSIGNED, schema_hash BINARY(32) NOT NULL, done BOOLEAN NOT NULL, PRIMARY KEY(feed,ts)) ENGINE=InnoDB").await?;
    let feed = format!("receipt-test-{}-'\\雪", std::process::id());
    let other = format!("{feed}-other");
    // Adjacent real-sized TSOs must remain exact in the derived key table.
    let base = 470_273_535_000_000_000u64;
    let mut seed = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "INSERT INTO tidb_cdc.dml_commits(feed,ts,schema_hash,done) ",
    );
    seed.push_values((1..=300u64).filter(|ts| *ts != 150), |mut row, ts| {
        row.push_bind(&feed)
            .push_bind(base + ts)
            .push_bind([0u8; 32].as_slice())
            .push("1");
    });
    seed.build().execute(&mut down).await?;
    for (name, ts, done) in [
        (&feed, base + 301, false),
        (&feed, base + 400, true),
        (&other, 1, true),
    ] {
        sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,?,?,?)")
            .bind(name)
            .bind(ts)
            .bind([0u8; 32].as_slice())
            .bind(done)
            .execute(&mut down)
            .await?;
    }
    let mut child = MySqlConnection::connect(&uri).await?;
    let mut pending = child.begin().await?;
    // An uncommitted key inside the selected timestamp span must also remain
    // untouched. A range DELETE can wait here even though its predicate skips it.
    sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,?,?,0)")
        .bind(&feed)
        .bind(base + 150)
        .bind([0u8; 32].as_slice())
        .execute(&mut *pending)
        .await?;
    sqlx::query("INSERT INTO tidb_cdc.dml_commits VALUES(?,?,?,0)")
        .bind(&feed)
        .bind(base + 500)
        .bind([0u8; 32].as_slice())
        .execute(&mut *pending)
        .await?;
    let mut root = down.begin().await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        retire_receipts(&mut root, &feed, base + 300),
    )
    .await??;
    let rows: Vec<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.dml_commits WHERE feed=? ORDER BY ts")
            .bind(&feed)
            .fetch_all(&mut *root)
            .await?;
    assert_eq!(rows, [base + 301, base + 400]);
    root.rollback().await?;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed=?")
        .bind(&feed)
        .fetch_one(&mut down)
        .await?;
    assert_eq!(count, 301);
    let mut root = down.begin().await?;
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        retire_receipts(&mut root, &feed, base + 300),
    )
    .await??;
    root.commit().await?;
    pending.commit().await?;
    let rows: Vec<(u64, bool)> =
        sqlx::query_as("SELECT ts,done FROM tidb_cdc.dml_commits WHERE feed=? ORDER BY ts")
            .bind(&feed)
            .fetch_all(&mut down)
            .await?;
    assert_eq!(
        rows,
        [
            (base + 150, false),
            (base + 301, false),
            (base + 400, true),
            (base + 500, false)
        ]
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.dml_commits WHERE feed=?")
        .bind(&other)
        .fetch_one(&mut down)
        .await?;
    assert_eq!(count, 1);
    sqlx::query("DELETE FROM tidb_cdc.dml_commits WHERE feed IN (?,?)")
        .bind(&feed)
        .bind(&other)
        .execute(&mut down)
        .await?;
    Ok(())
}
