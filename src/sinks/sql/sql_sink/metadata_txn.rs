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
#[path = "metadata_txn/tests.rs"]
mod tests;
