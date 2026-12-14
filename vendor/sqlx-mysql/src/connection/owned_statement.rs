//! Physical prepared statements whose lifetime is controlled by a shared cache
//! and its transaction references, independently of the connection's SQLx LRU.
use crate::protocol::statement::StmtClose;
use crate::statement::MySqlStatementMetadata;
use crate::{Error, MySqlArguments, MySqlConnection, MySqlQueryResult};
use either::Either;
use futures_util::TryStreamExt;
use std::pin::pin;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, Weak,
};

#[derive(Debug)]
pub(super) struct ConnectionStatements {
    connected: AtomicBool,
    closes: Mutex<Vec<u32>>,
}
impl Default for ConnectionStatements {
    fn default() -> Self {
        Self {
            connected: AtomicBool::new(true),
            closes: Mutex::default(),
        }
    }
}
impl ConnectionStatements {
    pub(super) fn disconnect(&self) {
        self.connected.store(false, Ordering::Release);
        self.closes.lock().unwrap().clear();
    }
}

#[derive(Debug)]
struct Binding {
    id: u32,
    sql: String,
    metadata: MySqlStatementMetadata,
    connection: Weak<ConnectionStatements>,
}
impl Drop for Binding {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.upgrade() {
            let mut closes = connection.closes.lock().unwrap();
            if connection.connected.load(Ordering::Acquire) {
                closes.push(self.id);
            }
        }
    }
}

/// A cloneable physical statement binding, valid only on the connection that
/// prepared it. The final clone queues COM_STMT_CLOSE for that connection.
///
/// A global cache can retain bindings for multiple connections and a transaction
/// can keep its cache entry alive after eviction. Dropping a binding performs no
/// I/O; [`MySqlConnection::flush_owned_statement_closes`] drains pending closes.
#[derive(Debug, Clone)]
pub struct MySqlOwnedStatement(Arc<Binding>);
impl MySqlOwnedStatement {
    pub fn sql(&self) -> &str {
        &self.0.sql
    }

    pub fn is_connected(&self) -> bool {
        self.0
            .connection
            .upgrade()
            .is_some_and(|c| c.connected.load(Ordering::Acquire))
    }

    pub fn is_for(&self, connection: &MySqlConnection) -> bool {
        self.is_connected()
            && self
                .0
                .connection
                .ptr_eq(&Arc::downgrade(&connection.inner.owned_statements))
    }
}

impl MySqlConnection {
    /// Prepare a physical binding without inserting it in the SQLx LRU. This
    /// uses socket deadlines, not the reserved deadline for the next execution.
    pub async fn prepare_owned(&mut self, sql: &str) -> Result<MySqlOwnedStatement, Error> {
        self.flush_owned_statement_closes().await?;
        let prepared = self.prepare_statement(sql).await;
        let (id, metadata) = match prepared {
            Ok(value) => value,
            Err(error) => {
                if error.as_database_error().is_none() {
                    self.abort();
                }
                return Err(error);
            }
        };
        Ok(MySqlOwnedStatement(Arc::new(Binding {
            id,
            sql: sql.into(),
            metadata,
            connection: Arc::downgrade(&self.inner.owned_statements),
        })))
    }

    /// Execute this physical binding directly. A wrong connection or argument
    /// count is rejected before any command is sent; Prepare errors are never
    /// silently converted to text-protocol execution on this path.
    pub async fn execute_owned(
        &mut self,
        statement: &MySqlOwnedStatement,
        arguments: MySqlArguments,
    ) -> Result<MySqlQueryResult, Error> {
        if !statement.is_for(self) {
            return Err(Error::Protocol(
                "prepared statement belongs to another or closed MySQL connection".into(),
            ));
        }
        if arguments.types.len() != statement.0.metadata.parameters {
            return Err(Error::Protocol(
                "prepared statement argument count differs from Prepare metadata".into(),
            ));
        }
        let binding = &statement.0;
        let stream = self
            .run(
                &binding.sql,
                Some(arguments),
                false,
                Some((binding.id, binding.metadata.clone())),
            )
            .await?;
        let mut stream = pin!(stream);
        let mut result = MySqlQueryResult::default();
        while let Some(value) = stream.try_next().await? {
            if let Either::Left(done) = value {
                result.extend([done]);
            }
        }
        Ok(result)
    }

    /// Drain closes after the last owner/transaction reference is released.
    /// Other executions and prepares also drain this queue automatically.
    pub async fn flush_owned_statement_closes(&mut self) -> Result<(), Error> {
        self.inner.stream.command_deadline = None;
        self.inner.stream.command_started = false;
        self.inner.stream.wait_until_ready().await?;
        let ids = std::mem::take(&mut *self.inner.owned_statements.closes.lock().unwrap());
        for id in ids {
            if let Err(error) = self
                .inner
                .stream
                .send_packet(StmtClose { statement: id })
                .await
            {
                self.abort();
                return Err(error);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn binding(connection: &Arc<ConnectionStatements>, id: u32) -> MySqlOwnedStatement {
        MySqlOwnedStatement(Arc::new(Binding {
            id,
            sql: "INSERT INTO t VALUES (?)".into(),
            metadata: MySqlStatementMetadata::default(),
            connection: Arc::downgrade(connection),
        }))
    }

    #[test]
    fn last_reference_queues_one_close_and_closed_connections_are_not_retained() {
        let connection = Arc::new(ConnectionStatements::default());
        let original = binding(&connection, 7);
        let transaction = original.clone();
        drop(original);
        assert!(connection.closes.lock().unwrap().is_empty());
        drop(transaction);
        assert_eq!(*connection.closes.lock().unwrap(), vec![7]);
        let statement = binding(&connection, 8);
        connection.disconnect();
        assert!(!statement.is_connected());
        drop(statement);
        assert!(connection.closes.lock().unwrap().is_empty());
        let statement = binding(&connection, 9);
        drop(connection);
        assert!(!statement.is_connected());
        drop(statement);
    }
    #[test]
    fn disconnect_racing_the_last_binding_drop_leaves_no_pending_close() {
        for id in 0..128 {
            let connection = Arc::new(ConnectionStatements::default());
            let statement = binding(&connection, id);
            let dropper = std::thread::spawn(move || drop(statement));
            connection.disconnect();
            dropper.join().unwrap();
            assert!(connection.closes.lock().unwrap().is_empty());
        }
    }
}
