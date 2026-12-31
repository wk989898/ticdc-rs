//! The DML pool and global statement cache. Transaction references retain an
//! evicted statement and all its physical bindings until COMMIT/ROLLBACK drains.
use crate::compat::collections::BTreeMap;
use sqlx::{mysql::MySqlOwnedStatement, Connection, MySqlConnection};
use std::{
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
mod native_lane;
mod registry;
mod target;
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
    pub(crate) native_sql: AtomicBool,
    pub(crate) ddl_ts_ready: AtomicBool,
    uri: String,
    slots: Arc<Semaphore>,
    idle: Mutex<Vec<Idle>>,
    validated: Mutex<Option<target::Validated>>,
    native_lanes: Mutex<Vec<native_lane::Parked>>,
    cache: Mutex<Cache>,
    waits: AtomicU64,
    capacity: u64,
    settings: Mutex<Option<crate::sql_transport::Settings>>,
}
struct Idle {
    connection: MySqlConnection,
    since: std::time::Instant,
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
            since: std::time::Instant::now(),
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
            native_sql: AtomicBool::new(false),
            ddl_ts_ready: AtomicBool::new(false),
            uri: uri.into(),
            slots: Arc::new(Semaphore::new(connections)),
            idle: Mutex::default(),
            validated: Mutex::default(),
            native_lanes: Mutex::default(),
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
        } else if entry.since.elapsed() >= crate::catalog::native::LOCK_IDLE_LIMIT / 2 {
            // Native writers release the role before pooling their socket,
            // but the server still enforces its session idle timeout.
            entry.connection.ping().await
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
            since: std::time::Instant::now(),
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
        let parked = std::mem::take(&mut *self.native_lanes.lock().unwrap());
        let count = parked.len();
        for lane in parked {
            lane.release(self).await?;
        }
        Ok(count + self.maintain_idle(true).await?)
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
        // No generic lease may inherit a locked native socket.
        let parked = std::mem::take(&mut *self.native_lanes.lock().unwrap());
        let mut result = Ok(());
        for lane in parked {
            if let Err(error) = lane.close().await {
                if result.is_ok() {
                    result = Err(error);
                }
            }
        }
        {
            let mut cache = self.cache.lock().unwrap();
            cache.entries.clear();
            cache.order.clear();
        }
        let idle = std::mem::take(&mut *self.idle.lock().unwrap());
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
mod tests {
    use super::*;

    #[test]
    fn global_lru_retains_transaction_references_and_promotes_hits() {
        let mut cache = Cache {
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
            clock: 0,
            capacity: 2,
        };
        let entry = |sql: &str| {
            Arc::new(Statement {
                sql: sql.into(),
                bindings: Mutex::default(),
            })
        };
        let first = entry("first");
        let weak = Arc::downgrade(&first);
        cache.insert(first.clone());
        cache.insert(entry("second"));
        assert!(cache.get("first").is_some());
        cache.insert(entry("third"));
        assert!(cache.get("second").is_none());
        cache.evict();
        assert!(cache.get("first").is_none());
        assert!(
            weak.upgrade().is_some(),
            "transaction must retain an evicted entry"
        );
        drop(first);
        assert!(weak.upgrade().is_none());
        cache.clock = u64::MAX;
        cache.insert(entry("fourth"));
        assert!(cache.get("third").is_some());
        assert!(cache.get("fourth").is_some());
    }

    async fn execute(
        pool: &Arc<Pool>,
        down: &mut MySqlConnection,
        query: &str,
        id: i64,
        budget: std::time::Duration,
        cached: bool,
        refs: &mut Vec<Arc<Statement>>,
    ) -> anyhow::Result<u64> {
        crate::sql_transport::Command::pool_probe(query, id)
            .sequence(down, cached, budget, Some(pool), refs)
            .await
    }

    #[tokio::test]
    #[ignore = "requires owned real SQL target and pool observer via SQL_POOL_TARGET/CONTROL/PROOF"]
    async fn real_native_statement_lifetimes() {
        use sqlx::Executor;
        use std::{
            path::PathBuf,
            time::{Duration, Instant},
        };
        let base = std::env::var("SQL_POOL_TARGET").unwrap();
        let control = PathBuf::from(std::env::var("SQL_POOL_CONTROL").unwrap());
        let proof = PathBuf::from(std::env::var("SQL_POOL_PROOF").unwrap());
        let mut uri = reqwest::Url::parse(&base).unwrap();
        uri.query_pairs_mut()
            .append_pair("worker-count", "1")
            .append_pair("read-timeout", "3s")
            .append_pair("write-timeout", "3s");
        let uri = crate::sql_sink::connection_uri(uri.as_str()).unwrap();
        let mut admin = crate::sql_sink::connect(&uri).await.unwrap();
        for query in [
            "CREATE DATABASE ticdc_rs_pool_rust",
            "CREATE TABLE ticdc_rs_pool_rust.probe(id BIGINT PRIMARY KEY)",
        ] {
            (&mut admin).execute(query).await.unwrap();
        }
        let mut next_id = 1000;
        let mut proofs = Vec::new();
        for name in [
            "cached_reuse",
            "cache_disabled",
            "first_prepare_expired",
            "tx_prepare_expired",
            "saturated_prepare_expired",
            "lru_eviction",
            "independent_control_pool",
        ] {
            let pool = Pool::new(&uri, 2, if name == "lru_eviction" { 1 } else { 16384 }).unwrap();
            let delay = match name {
                "first_prepare_expired" => 1,
                "tx_prepare_expired" => 2,
                _ => 0,
            };
            std::fs::write(&control, serde_json::to_vec(&serde_json::json!({"phase":name,"match":format!("pool-{name}"),"delay_prepare_index":delay,"delay_ms":160})).unwrap()).unwrap();
            let mut blocker = if matches!(
                name,
                "saturated_prepare_expired" | "independent_control_pool"
            ) {
                Some(pool.take().await.unwrap())
            } else {
                None
            };
            let mut connection = pool.take().await.unwrap();
            let mut tx = connection.begin().await.unwrap();
            let tx_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            let before_waits = pool.waits.load(Ordering::Relaxed);
            let expired = matches!(
                name,
                "first_prepare_expired" | "tx_prepare_expired" | "saturated_prepare_expired"
            );
            let budget = Duration::from_millis(if expired { 40 } else { 2000 });
            let query = format!("INSERT /*pool-{name}*/ INTO ticdc_rs_pool_rust.probe VALUES (?)");
            let mut refs = Vec::new();
            let started = Instant::now();
            next_id += 1;
            let mut blocked = false;
            let result = if name == "saturated_prepare_expired" {
                let operation = execute(&pool, &mut tx, &query, next_id, budget, true, &mut refs);
                tokio::pin!(operation);
                tokio::select! {
                    value = &mut operation => panic!("Prepare finished while pool is saturated: {value:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(160)) => { blocked = true; }
                }
                blocker.take().unwrap().release().await.unwrap();
                operation.await
            } else if name == "independent_control_pool" {
                let control_pool = Pool::new(&uri, 4, 16384).unwrap();
                let mut control = control_pool.take().await.unwrap();
                let row = tokio::time::timeout(
                    Duration::from_secs(1),
                    (&mut *control).fetch_one("SELECT /*pool-independent_control_pool*/ 1"),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(sqlx::Row::get::<i64, _>(&row, 0), 1);
                control.release().await.unwrap();
                control_pool.close().await.unwrap();
                Ok(0)
            } else {
                let first = execute(
                    &pool,
                    &mut tx,
                    &query,
                    next_id,
                    budget,
                    name != "cache_disabled",
                    &mut refs,
                )
                .await;
                if first.is_ok() && matches!(name, "cached_reuse" | "lru_eviction") {
                    next_id += 1;
                    let second = if name == "lru_eviction" {
                        "INSERT /*pool-lru_eviction-second*/ INTO ticdc_rs_pool_rust.probe VALUES (?)"
                    } else {
                        &query
                    };
                    execute(&pool, &mut tx, second, next_id, budget, true, &mut refs).await
                } else {
                    first
                }
            };
            let elapsed = started.elapsed();
            assert_eq!(result.is_err(), expired, "{name}: {result:?}");
            if expired {
                assert!(
                    crate::sql_timeout::terminal(result.as_ref().unwrap_err()),
                    "{name}: {result:?}"
                );
                assert!(
                    elapsed >= Duration::from_millis(140) && elapsed < Duration::from_secs(2),
                    "{name}: {elapsed:?}"
                );
                tx.rollback().await.unwrap();
            } else {
                tx.commit().await.unwrap();
            }
            refs.clear();
            pool.flush_idle().await.unwrap();
            connection.release().await.unwrap();
            let mut second_tx_id = 0;
            if name == "cached_reuse" {
                blocker = Some(pool.take().await.unwrap());
                let held: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                    .fetch_one(&mut **blocker.as_mut().unwrap())
                    .await
                    .unwrap();
                assert_eq!(held, tx_id);
                let mut connection = pool.take().await.unwrap();
                let mut tx = connection.begin().await.unwrap();
                second_tx_id = sqlx::query_scalar("SELECT CONNECTION_ID()")
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
                assert_ne!(tx_id, second_tx_id);
                next_id += 1;
                execute(&pool, &mut tx, &query, next_id, budget, true, &mut refs)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
                refs.clear();
                pool.flush_idle().await.unwrap();
                connection.release().await.unwrap();
            }
            if let Some(connection) = blocker {
                connection.release().await.unwrap();
            }
            let after_waits = pool.waits.load(Ordering::Relaxed);
            if blocked {
                assert!(after_waits > before_waits);
            }
            let mut healthy = pool.take().await.unwrap();
            let value: i64 = sqlx::query_scalar("SELECT 1")
                .fetch_one(&mut *healthy)
                .await
                .unwrap();
            assert_eq!(value, 1);
            healthy.release().await.unwrap();
            let cache_size = pool.cache.lock().unwrap().entries.len();
            pool.close().await.unwrap();
            assert!(pool.cache.lock().unwrap().entries.is_empty());
            proofs.push(serde_json::json!({"name":name,"transaction_connection_id":tx_id,"second_transaction_connection_id":second_tx_id,"elapsed_ns":elapsed.as_nanos(),"expired":expired,"saturation_blocked":blocked,"before":{"WaitCount":before_waits},"after":{"WaitCount":after_waits},"cached_templates_before_close":cache_size,"cache_empty_after_close":true,"pool_healthy_after_expiry":true}));
            println!("PASS: Rust native pool lifecycle {name}");
        }
        // Physical identity, clone lifetime and cancellation use actual connections.
        let guards = Pool::new(&uri, 2, 16384).unwrap();
        let mut first = guards.take().await.unwrap();
        let mut other = guards.take().await.unwrap();
        let waits = guards.waits.load(Ordering::Relaxed);
        assert!(
            tokio::time::timeout(Duration::from_millis(40), guards.take())
                .await
                .is_err()
        );
        assert_eq!(guards.slots.available_permits(), 0);
        assert!(guards.waits.load(Ordering::Relaxed) > waits);
        let mut transport = crate::sql_transport::State::default();
        transport.configure(crate::sql_transport::Spec::parse(&uri).unwrap(), &uri);
        transport.initialize(&mut first).await.unwrap();
        let metadata: i64 = sqlx::query_scalar("SELECT /*pool-metadata_params*/ ?")
            .bind(7_i64)
            .fetch_one(&mut *first)
            .await
            .unwrap();
        assert_eq!(metadata, 7);
        transport.close(&mut first).await.unwrap();
        let binding = first
            .prepare_owned(
                "INSERT /*pool-binding_guards*/ INTO ticdc_rs_pool_rust.probe VALUES (?)",
            )
            .await
            .unwrap();
        let mut args = sqlx::mysql::MySqlArguments::default();
        sqlx::Arguments::add(&mut args, 9999_i64).unwrap();
        assert!(matches!(
            other.execute_owned(&binding, args.clone()).await,
            Err(sqlx::Error::Protocol(_))
        ));
        assert!(matches!(
            first.execute_owned(&binding, Default::default()).await,
            Err(sqlx::Error::Protocol(_))
        ));
        let retained = binding.clone();
        drop(binding);
        first.flush_owned_statement_closes().await.unwrap();
        assert_eq!(
            first
                .execute_owned(&retained, args.clone())
                .await
                .unwrap()
                .rows_affected(),
            1
        );
        drop(retained);
        first.flush_owned_statement_closes().await.unwrap();
        let aborted = first
            .prepare_owned("INSERT /*pool-binding_abort*/ INTO ticdc_rs_pool_rust.probe VALUES (?)")
            .await
            .unwrap();
        first.abort();
        assert!(!aborted.is_connected());
        assert!(matches!(
            first.execute_owned(&aborted, args.clone()).await,
            Err(sqlx::Error::Protocol(_))
        ));
        drop(first);
        let mut replacement = tokio::time::timeout(Duration::from_secs(1), guards.take())
            .await
            .unwrap()
            .unwrap();
        assert!(!aborted.is_for(&replacement));
        assert!(matches!(
            replacement.execute_owned(&aborted, args).await,
            Err(sqlx::Error::Protocol(_))
        ));
        replacement.release().await.unwrap();
        other.release().await.unwrap();
        guards.close().await.unwrap();
        let guard_rows: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ticdc_rs_pool_rust.probe WHERE id=9999")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(guard_rows, 1);
        let retries = Pool::new(&uri, 2, 16384).unwrap();
        let (mut original, slot) = retries.take().await.unwrap().into_parts();
        let query = "INSERT /*pool-replacement*/ INTO ticdc_rs_pool_rust.probe VALUES (?)";
        let mut refs = Vec::new();
        let mut tx = original.begin().await.unwrap();
        execute(
            &retries,
            &mut tx,
            query,
            9001,
            Duration::from_secs(2),
            true,
            &mut refs,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        refs.clear();
        retries.flush_idle().await.unwrap();
        original.abort();
        drop(original);
        let mut replacement = retries.replacement().await.unwrap();
        {
            let entry = retries.cache.lock().unwrap().get(query).unwrap();
            assert!(
                entry
                    .bindings
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|b| b.is_for(&replacement)),
                "reconnection must reuse the idle connection's existing binding"
            );
        }
        let mut tx = replacement.begin().await.unwrap();
        execute(
            &retries,
            &mut tx,
            query,
            9002,
            Duration::from_secs(2),
            true,
            &mut refs,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        refs.clear();
        retries.put(replacement, slot).await.unwrap();
        retries.close().await.unwrap();
        let replacement_rows: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM ticdc_rs_pool_rust.probe WHERE id IN(9001,9002)",
        )
        .fetch_one(&mut admin)
        .await
        .unwrap();
        assert_eq!(replacement_rows, 2);
        let rows: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM ticdc_rs_pool_rust.probe WHERE id<9000")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(rows, 6);
        admin.close().await.unwrap();
        std::fs::write(
        proof,
        serde_json::to_vec_pretty(
            &serde_json::json!({"completed":true,"proofs":proofs,"committed_rows":rows,"binding_guards":{"parameterized_metadata_uses_text_without_a_statement_binding":true,"wrong_connection_rejected":true,"wrong_argument_count_rejected":true,"retained_clone_executes_until_last_drop":true,"aborted_binding_rejected":true,"replacement_identity_rejected":true,"cancelled_pool_wait_does_not_leak_capacity":true,"reconnection_reuses_idle_prepared_binding":true,"committed_guard_rows":guard_rows}}),
        )
        .unwrap(),
    )
    .unwrap();
    }
}
