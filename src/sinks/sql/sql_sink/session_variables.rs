//! Probe native session variables before applying any CDC write settings.
use sqlx::{Executor, MySqlConnection, Row};

#[cfg(test)]
#[path = "session_variables/tests.rs"]
mod tests;

pub(crate) async fn check<'a>(
    connection: &mut MySqlConnection,
    name: &str,
    desired: &'a str,
) -> sqlx::Result<&'a str> {
    let query = format!("show session variables like '{name}';");
    let Some(row) = connection.fetch_optional(query.as_str()).await? else {
        return Ok("");
    };
    // QueryRow.Scan in Go reads both columns even though the inherited value
    // does not determine the CDC override. Preserve scan errors as errors.
    let _: String = row.try_get(0)?;
    let _: String = row.try_get(1)?;
    Ok(desired)
}

pub(super) struct Variables {
    pub(super) auto_random: bool,
    pub(super) txn_mode: String,
    pub(super) isolation: &'static str,
    pub(super) placement: bool,
    pub(super) external_read: bool,
}
impl Variables {
    pub(super) async fn probe(connection: &mut MySqlConnection, mode: &str) -> sqlx::Result<Self> {
        // Keep the native GenerateDSN probe order, including early failure.
        let auto_random = !check(connection, "allow_auto_random_explicit_insert", "1")
            .await?
            .is_empty();
        let txn_mode = check(connection, "tidb_txn_mode", mode).await?.to_owned();
        let isolation = if check(connection, "transaction_isolation", "READ-COMMITTED")
            .await?
            .is_empty()
        {
            "tx_isolation"
        } else {
            "transaction_isolation"
        };
        let placement = !check(connection, "tidb_placement_mode", "ignore")
            .await?
            .is_empty();
        let external_read = !check(connection, "tidb_enable_external_ts_read", "OFF")
            .await?
            .is_empty();
        Ok(Self {
            auto_random,
            txn_mode,
            isolation,
            placement,
            external_read,
        })
    }
}
