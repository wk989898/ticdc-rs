use super::*;
use sqlx::{Connection, Executor, Row};

#[tokio::test]
#[ignore = "requires a private real MySQL or TiDB target"]
async fn large_literal_dml_does_not_retain_row_bodies_in_statement_cache() -> Result<()> {
    let uri = std::env::var("LITERAL_CACHE_TEST_TARGET")
        .expect("LITERAL_CACHE_TEST_TARGET must select an owned SQL service");
    let (mut down, _) = connect_resolved(&uri).await?;
    let db = format!("literal_cache_{}", uuid::Uuid::new_v4().simple());
    down.execute(format!("CREATE DATABASE `{db}`").as_str())
        .await?;
    let checked = async {
        down.execute(
            format!("CREATE TABLE `{db}`.items(id BIGINT PRIMARY KEY,v LONGBLOB) ENGINE=InnoDB")
                .as_str(),
        )
        .await?;
        down.clear_cached_statements().await?;
        let payload = vec![b'x'; 256 << 10];
        let template = format!("INSERT INTO `{db}`.items VALUES(?,?)");
        for id in 1..=2_i64 {
            sqlx::query(&template)
                .bind(id)
                .bind(payload.as_slice())
                .execute(&mut down)
                .await?;
        }
        let bound = down.cached_statements_size();
        anyhow::ensure!(bound == 1, "bound payloads should reuse one short template");
        sqlx::query("SELECT 1").execute(&mut down).await?;
        sqlx::query("SELECT 1").execute(&mut down).await?;
        let before = down.cached_statements_size();
        anyhow::ensure!(
            before == bound + 1,
            "short literal statements should still reuse cache"
        );
        let mut largest = 0;
        for id in 100..106_i64 {
            let mut value = payload.clone();
            value[0] = id as u8;
            let statement = format!(
                "INSERT INTO `{db}`.items VALUES({id},{})",
                crate::codec::hex_literal(&value)
            );
            largest = largest.max(statement.len());
            sqlx::query(&statement).execute(&mut down).await?;
        }
        // A failing large statement and a rolled-back large write must neither
        // retain their payloads nor corrupt the next command's result stream.
        let duplicate = format!(
            "INSERT INTO `{db}`.items VALUES(100,{})",
            crate::codec::hex_literal(&payload)
        );
        let error = sqlx::query(&duplicate)
            .execute(&mut down)
            .await
            .expect_err("the pre-existing primary key must reject the statement");
        anyhow::ensure!(
            error.as_database_error().and_then(|e| e.code()).as_deref() == Some("23000"),
            "large duplicate did not preserve the SQL error: {error}"
        );
        let mut tx = down.begin().await?;
        sqlx::query(&format!(
            "INSERT INTO `{db}`.items VALUES(200,{})",
            crate::codec::hex_literal(&payload)
        ))
        .execute(&mut *tx)
        .await?;
        tx.rollback().await?;
        let after = down.cached_statements_size();
        let rows = down
            .fetch_all(format!("SELECT id,v FROM `{db}`.items ORDER BY id").as_str())
            .await?;
        anyhow::ensure!(
            rows.len() == 8,
            "large rollback or duplicate changed row count"
        );
        for row in rows {
            let id: i64 = row.try_get(0)?;
            let value: Vec<u8> = row.try_get(1)?;
            let mut expected = payload.clone();
            if id >= 100 {
                anyhow::ensure!((100..106).contains(&id), "rolled-back row became visible");
                expected[0] = id as u8;
            }
            anyhow::ensure!(
                value == expected,
                "large literal changed complete row bytes"
            );
        }
        sqlx::query(&template)
            .bind(3_i64)
            .bind(payload.as_slice())
            .execute(&mut down)
            .await?;
        anyhow::ensure!(
            down.cached_statements_size() == after,
            "large statements displaced the bound template"
        );
        println!(
            "LITERAL_CACHE_RESULT {}",
            serde_json::json!({"before":before,"after":after,"largest_sql_bytes":largest,
                "bound_template_entries":bound,"full_rows_verified":8,"large_error_verified":true,
                "large_transaction_rollback_verified":true})
        );
        anyhow::ensure!(
            after == before,
            "large literal SQL retained full row bodies in statement cache: {before} -> {after}"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;
    down.execute(format!("DROP DATABASE `{db}`").as_str())
        .await?;
    checked
}
