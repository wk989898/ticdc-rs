//! Current catalog reads and row locks are internal coordination requirements.
use sqlx::{Connection, MySql, MySqlConnection, Transaction};

pub(crate) async fn begin(
    connection: &mut MySqlConnection,
) -> sqlx::Result<Transaction<'_, MySql>> {
    // The TiDB extension selects this transaction's mode without changing the
    // configured session mode. MySQL treats the extension as an ordinary
    // comment. Keep SQLx transaction tracking and rollback-on-drop intact.
    connection.begin_with("BEGIN /*T! PESSIMISTIC */").await
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use serde_json::json;
    use sqlx::Executor;
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires disposable METADATA_TXN_TEST_TARGET TiDB or MySQL"]
    async fn metadata_current_reads_and_locks_preserve_the_configured_dml_mode() -> Result<()> {
        let uri = std::env::var("METADATA_TXN_TEST_TARGET")?;
        let mut writer = crate::sql_sink::connect(&uri).await?;
        let mut reader = crate::sql_sink::connect(&uri).await?;
        let tidb = writer
            .fetch_optional("show session variables like 'tidb_txn_mode';")
            .await?
            .is_some();
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut writer)
            .await?;
        if tidb {
            let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
                .fetch_one(&mut reader)
                .await?;
            assert_eq!(mode, "optimistic");
        }
        let db = format!("metadata_txn_{}", uuid::Uuid::new_v4().simple());
        writer
            .execute(format!("CREATE DATABASE `{db}`").as_str())
            .await?;
        let table = format!("`{db}`.items");
        writer
            .execute(
                format!("CREATE TABLE {table}(id INT PRIMARY KEY,n INT NOT NULL) ENGINE=InnoDB")
                    .as_str(),
            )
            .await?;
        writer
            .execute(format!("INSERT INTO {table} VALUES(1,100),(2,0)").as_str())
            .await?;
        let read = format!("SELECT n FROM {table} WHERE id=1");
        let mut ordinary = reader.begin().await?;
        let first: i32 = sqlx::query_scalar(&read).fetch_one(&mut *ordinary).await?;
        assert_eq!(first, 100);
        writer
            .execute(format!("UPDATE {table} SET n=110 WHERE id=1").as_str())
            .await?;
        let ordinary_after: i32 = sqlx::query_scalar(&read).fetch_one(&mut *ordinary).await?;
        assert_eq!(ordinary_after, if tidb { 100 } else { 110 });
        ordinary.rollback().await?;

        let mut coordinated = begin(&mut reader).await?;
        sqlx::query_scalar::<_, i32>(&format!("SELECT n FROM {table} WHERE id=2 FOR UPDATE"))
            .fetch_one(&mut *coordinated)
            .await?;
        let before: i32 = sqlx::query_scalar(&read)
            .fetch_one(&mut *coordinated)
            .await?;
        assert_eq!(before, 110);
        writer
            .execute(format!("UPDATE {table} SET n=125 WHERE id=1").as_str())
            .await?;
        let fresh: i32 = sqlx::query_scalar(&read)
            .fetch_one(&mut *coordinated)
            .await?;
        assert_eq!(fresh, 125);
        assert!(
            begin(&mut coordinated).await.is_err(),
            "nested custom BEGIN must be rejected before changing the live transaction"
        );
        let update = format!("UPDATE {table} SET n=n+1 WHERE id=2");
        let pending = tokio::spawn(async move {
            let changed = writer.execute(update.as_str()).await;
            (writer, changed)
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let blocked = !pending.is_finished();
        coordinated.rollback().await?;
        let (mut writer, changed) = tokio::time::timeout(Duration::from_secs(5), pending).await??;
        changed?;
        assert!(
            blocked,
            "metadata row lock did not block the competing update"
        );
        let mut rolled_back = begin(&mut reader).await?;
        rolled_back
            .execute(format!("UPDATE {table} SET n=999 WHERE id=1").as_str())
            .await?;
        rolled_back.rollback().await?;
        let final_value: i32 = sqlx::query_scalar(&read).fetch_one(&mut writer).await?;
        assert_eq!(final_value, 125);
        let final_mode = if tidb {
            let mode: String = sqlx::query_scalar("SELECT @@SESSION.tidb_txn_mode")
                .fetch_one(&mut reader)
                .await?;
            assert_eq!(mode, "optimistic");
            Some(mode)
        } else {
            None
        };
        writer
            .execute(format!("DROP DATABASE `{db}`").as_str())
            .await?;
        println!(
            "METADATA_TXN_OBSERVATION {}",
            json!({
                "version":version,"tidb":tidb,"ordinary_second_read":ordinary_after,
                "metadata_fresh_read":fresh,"competing_update_blocked":blocked,
                "rollback_preserved":final_value,"session_mode_after":final_mode,
                "owned_database_removed":true
            })
        );
        reader.close().await?;
        writer.close().await?;
        Ok(())
    }
}
