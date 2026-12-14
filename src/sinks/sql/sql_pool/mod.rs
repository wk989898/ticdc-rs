//! The DML pool and global statement cache. Transaction references retain an
//! evicted statement and all its physical bindings until COMMIT/ROLLBACK drains.
use sqlx::{mysql::MySqlOwnedStatement, Connection, MySqlConnection};
use std::{
    collections::BTreeMap,
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
mod registry;
pub(crate) use registry::Registry;

pub(crate) struct Statement {
    sql: Arc<str>,
    bindings: Mutex<Vec<MySqlOwnedStatement>>,
}
impl Statement {
    pub async fn bind(&self, down: &mut MySqlConnection) -> sqlx::Result<MySqlOwnedStatement> {
        {
            let mut bindings = self.bindings.lock().unwrap();
            bindings.retain(MySqlOwnedStatement::is_connected);
            if let Some(binding) = bindings.iter().find(|s| s.is_for(down)) {
                return Ok(binding.clone());
            }
        }
        // A leased connection cannot prepare this same binding concurrently.
        let binding = down.prepare_owned(&self.sql).await?;
        self.bindings.lock().unwrap().push(binding.clone());
        Ok(binding)
    }
}

struct Cache {
    entries: BTreeMap<Arc<str>, (u64, Arc<Statement>)>,
    order: BTreeMap<u64, Arc<str>>,
    clock: u64,
    capacity: usize,
}
impl Cache {
    fn tick(&mut self) -> u64 {
        if self.clock == u64::MAX {
            let keys = std::mem::take(&mut self.order);
            self.clock = 0;
            for sql in keys.into_values() {
                self.entries.get_mut(&sql).unwrap().0 = self.clock;
                self.order.insert(self.clock, sql);
                self.clock += 1;
            }
        }
        let age = self.clock;
        self.clock += 1;
        age
    }
    fn get(&mut self, sql: &str) -> Option<Arc<Statement>> {
        let age = self.tick();
        let (old, entry) = self.entries.get_mut(sql)?;
        self.order.remove(old);
        *old = age;
        self.order.insert(age, entry.sql.clone());
        Some(entry.clone())
    }
    fn insert(&mut self, entry: Arc<Statement>) {
        let age = self.tick();
        if let Some((old, _)) = self.entries.remove(&entry.sql) {
            self.order.remove(&old);
        } else if self.entries.len() == self.capacity {
            self.evict();
        }
        self.order.insert(age, entry.sql.clone());
        self.entries.insert(entry.sql.clone(), (age, entry));
    }
    fn evict(&mut self) {
        if let Some((_, key)) = self.order.pop_first() {
            self.entries.remove(&key);
        }
    }
}

pub(crate) struct Pool {
    pub(crate) ddl_ts_ready: AtomicBool,
    uri: String,
    slots: Arc<Semaphore>,
    idle: Mutex<Vec<Idle>>,
    cache: Mutex<Cache>,
    waits: AtomicU64,
    capacity: u64,
    settings: Mutex<Option<crate::sql_transport::Settings>>,
}
struct Idle {
    connection: MySqlConnection,
    held: Option<crate::sql_session::HeldRole>,
}
fn disconnected(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_)
    )
}
impl Idle {
    async fn clear_role(&mut self) -> sqlx::Result<()> {
        if let Some(held) = self.held.take() {
            held.release(&mut self.connection).await.map_err(|error| {
                let context = format!("SQL idle role cleanup: {error:#}");
                error
                    .downcast::<sqlx::Error>()
                    .unwrap_or_else(|_| sqlx::Error::Protocol(context))
            })?;
        }
        Ok(())
    }
}
/// A dropped lease closes its physical socket. Only explicit release returns a
/// drained connection. A retained role always travels with its physical socket.
pub(crate) struct Lease {
    connection: Option<MySqlConnection>,
    held: Option<crate::sql_session::HeldRole>,
    _permit: OwnedSemaphorePermit,
    pool: Arc<Pool>,
}
impl Deref for Lease {
    type Target = MySqlConnection;
    fn deref(&self) -> &Self::Target {
        self.connection.as_ref().unwrap()
    }
}
impl DerefMut for Lease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.connection.as_mut().unwrap()
    }
}
impl Lease {
    pub async fn close_hard(mut self) -> sqlx::Result<()> {
        self.connection.take().unwrap().close_hard().await
    }
    pub fn into_parts(self) -> (MySqlConnection, OwnedSemaphorePermit) {
        assert!(self.held.is_none(), "generic SQL lease retained a role");
        let (connection, permit, _) = self.into_role_parts();
        (connection, permit)
    }
    pub fn into_role_parts(
        self,
    ) -> (
        MySqlConnection,
        OwnedSemaphorePermit,
        Option<crate::sql_session::HeldRole>,
    ) {
        let Self {
            connection,
            held,
            _permit,
            pool: _,
        } = self;
        (connection.unwrap(), _permit, held)
    }
    pub async fn release(mut self) -> sqlx::Result<()> {
        self.flush_owned_statement_closes().await?;
        self.ping().await?;
        let entry = Idle {
            connection: self.connection.take().unwrap(),
            held: self.held.take(),
        };
        let retired = {
            let mut idle = self.pool.idle.lock().unwrap();
            if self.pool.slots.is_closed() {
                Some(entry)
            } else {
                idle.push(entry);
                None
            }
        };
        if let Some(mut entry) = retired {
            entry.clear_role().await?;
            entry.connection.close().await?;
        }
        Ok(())
    }
}
impl Pool {
    pub fn new(uri: &str, connections: u64, cache_capacity: usize) -> sqlx::Result<Arc<Self>> {
        let connections = usize::try_from(connections).map_err(|_| {
            sqlx::Error::Configuration("SQL pool capacity exceeds address space".into())
        })?;
        if connections == 0 || connections > Semaphore::MAX_PERMITS || cache_capacity == 0 {
            return Err(sqlx::Error::Configuration(
                "invalid SQL pool/cache capacity".into(),
            ));
        }
        Ok(Arc::new(Self {
            ddl_ts_ready: AtomicBool::new(false),
            uri: uri.into(),
            slots: Arc::new(Semaphore::new(connections)),
            idle: Mutex::default(),
            cache: Mutex::new(Cache {
                entries: BTreeMap::new(),
                order: BTreeMap::new(),
                clock: 0,
                capacity: cache_capacity,
            }),
            waits: AtomicU64::new(0),
            capacity: connections as u64,
            settings: Mutex::default(),
        }))
    }
    pub async fn open(uri: &str) -> anyhow::Result<Arc<Self>> {
        let mut connection = crate::sql_sink::connect(uri).await?;
        crate::configure_session(&mut connection).await?;
        let spec = crate::sql_transport::Spec::parse(uri)?;
        let connections = spec.connections(&mut connection).await;
        let pool = Self::new(uri, connections, 16 * 1024)?;
        let permit = pool.reserve().await?;
        pool.put(connection, permit).await?;
        Ok(pool)
    }
    pub fn capacity(&self) -> u64 {
        self.capacity
    }
    pub fn settings(&self) -> Option<crate::sql_transport::Settings> {
        *self.settings.lock().unwrap()
    }
    pub fn initialize_settings(
        &self,
        value: crate::sql_transport::Settings,
    ) -> crate::sql_transport::Settings {
        *self.settings.lock().unwrap().get_or_insert(value)
    }
    pub async fn put(
        self: &Arc<Self>,
        connection: MySqlConnection,
        permit: OwnedSemaphorePermit,
    ) -> sqlx::Result<()> {
        self.put_role(connection, permit, None).await
    }
    pub async fn put_role(
        self: &Arc<Self>,
        connection: MySqlConnection,
        permit: OwnedSemaphorePermit,
        held: Option<crate::sql_session::HeldRole>,
    ) -> sqlx::Result<()> {
        assert!(
            Arc::ptr_eq(permit.semaphore(), &self.slots),
            "SQL data slot belongs to another pool"
        );
        Lease {
            connection: Some(connection),
            held,
            _permit: permit,
            pool: self.clone(),
        }
        .release()
        .await
    }
    pub async fn reserve(&self) -> sqlx::Result<OwnedSemaphorePermit> {
        match self.slots.clone().try_acquire_owned() {
            Ok(permit) => Ok(permit),
            Err(TryAcquireError::Closed) => Err(sqlx::Error::PoolClosed),
            Err(TryAcquireError::NoPermits) => {
                self.waits.fetch_add(1, Ordering::Relaxed);
                self.slots
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| sqlx::Error::PoolClosed)
            }
        }
    }
    pub async fn take(self: &Arc<Self>) -> sqlx::Result<Lease> {
        self.take_role(None).await
    }
    pub async fn take_role(self: &Arc<Self>, role: Option<&str>) -> sqlx::Result<Lease> {
        let permit = self.reserve().await?;
        let entry = self.connection(role).await?;
        Ok(Lease {
            connection: Some(entry.connection),
            held: entry.held,
            _permit: permit,
            pool: self.clone(),
        })
    }
    /// The caller already owns the failed data connection's capacity slot.
    /// Generic replacements release an idle socket's previous role first.
    pub async fn replacement(&self) -> sqlx::Result<MySqlConnection> {
        Ok(self.connection(None).await?.connection)
    }
    async fn connection(&self, role: Option<&str>) -> sqlx::Result<Idle> {
        if self.slots.is_closed() {
            return Err(sqlx::Error::PoolClosed);
        }
        let idle = {
            let mut idle = self.idle.lock().unwrap();
            let matching = role.and_then(|key| {
                idle.iter()
                    .rposition(|entry| entry.held.as_ref().is_some_and(|held| held.key == key))
            });
            matching
                .map(|index| idle.swap_remove(index))
                .or_else(|| idle.pop())
        };
        let mut entry = match idle {
            Some(entry) => entry,
            None => return self.open_connection().await,
        };
        let check = if let Some(held) = &entry.held {
            if role == Some(held.key.as_str()) {
                // A DDL drain may kill an idle role socket. Probe the physical
                // transport before handing its hint to a new request. SQL
                // identity and authority are still checked by claim_retained.
                entry.connection.ping().await
            } else {
                entry.clear_role().await
            }
        } else {
            Ok(())
        };
        if let Err(error) = check {
            if !disconnected(&error) {
                return Err(error);
            }
            drop(entry);
            // The caller still owns exactly one capacity permit. A new socket
            // carries no role hint and must enter the full claim protocol.
            return self.open_connection().await;
        }
        Ok(entry)
    }
    async fn open_connection(&self) -> sqlx::Result<Idle> {
        let mut connection = crate::sql_sink::connect(&self.uri).await?;
        crate::configure_session(&mut connection)
            .await
            .map_err(|error| {
                sqlx::Error::Protocol(format!("SQL pool session configuration: {error:#}"))
            })?;
        Ok(Idle {
            connection,
            held: None,
        })
    }
    pub async fn statement(self: &Arc<Self>, sql: &str) -> sqlx::Result<Arc<Statement>> {
        if self.slots.is_closed() {
            return Err(sqlx::Error::PoolClosed);
        }
        if let Some(entry) = self.cache.lock().unwrap().get(sql) {
            return Ok(entry);
        }
        // Do not hold a cache lock while waiting for a pool connection or I/O:
        // another transaction must remain able to hit its cache and commit.
        let mut connection = self.take().await?;
        let binding = match connection.prepare_owned(sql).await {
            Ok(binding) => binding,
            Err(error) => {
                if error.as_database_error().is_some() {
                    let _ = connection.release().await;
                }
                return Err(error);
            }
        };
        let entry = Arc::new(Statement {
            sql: sql.into(),
            bindings: Mutex::new(vec![binding]),
        });
        let _ = connection.release().await;
        let mut cache = self.cache.lock().unwrap();
        if self.slots.is_closed() {
            return Err(sqlx::Error::PoolClosed);
        }
        cache.insert(entry.clone());
        Ok(entry)
    }
    pub fn evict_oldest(&self) {
        self.cache.lock().unwrap().evict();
    }
    pub async fn flush_idle(self: &Arc<Self>) -> sqlx::Result<()> {
        self.maintain_idle(false).await?;
        Ok(())
    }
    /// Routing recovery can release role locks from sockets already returned
    /// by their writers. A leased socket still needs the normal SQL drain.
    pub(crate) async fn release_idle_roles(self: &Arc<Self>) -> sqlx::Result<usize> {
        self.maintain_idle(true).await
    }
    async fn maintain_idle(self: &Arc<Self>, clear_roles: bool) -> sqlx::Result<usize> {
        let mut connections = Vec::new();
        {
            let mut idle = self.idle.lock().unwrap();
            for index in (0..idle.len()).rev() {
                if clear_roles && idle[index].held.is_none() {
                    continue;
                }
                let Ok(permit) = self.slots.clone().try_acquire_owned() else {
                    break;
                };
                connections.push((idle.swap_remove(index), permit));
            }
        }
        let mut result = Ok(0);
        for (mut connection, permit) in connections {
            let retained = connection.held.is_some();
            let release = async {
                if clear_roles {
                    connection.clear_role().await?;
                }
                self.put_role(connection.connection, permit, connection.held)
                    .await
            }
            .await;
            if let Err(error) = release {
                // This is an idle maintenance lease, never an active writer.
                // Failed release drops its socket and its capacity permit.
                if retained && disconnected(&error) {
                    continue;
                }
                if result.is_ok() {
                    result = Err(error);
                }
            } else if let Ok(count) = &mut result {
                *count += 1;
            }
        }
        result
    }
    pub async fn close(&self) -> sqlx::Result<()> {
        self.slots.close();
        {
            let mut cache = self.cache.lock().unwrap();
            cache.entries.clear();
            cache.order.clear();
        }
        let idle = std::mem::take(&mut *self.idle.lock().unwrap());
        let mut result = Ok(());
        for mut entry in idle {
            let close = async {
                entry.clear_role().await?;
                entry.connection.flush_owned_statement_closes().await?;
                entry.connection.close().await
            }
            .await;
            if let Err(error) = close {
                if !disconnected(&error) && result.is_ok() {
                    result = Err(error);
                }
            }
        }
        result
    }
}

#[cfg(test)]
#[path = "test.rs"]
mod tests;
