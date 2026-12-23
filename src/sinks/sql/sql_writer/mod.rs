//! SQL writer lifetime and whole-transaction retries. A retry never acknowledges
//! source rows, and an uncertain COMMIT is resolved from the SQL checkpoint.
use crate::{
    audit, cdcpb, codec::Table, configure_session, ddl, sql_batch, sql_transport,
    source::Pd,
    worker::{Control, Stopped},
};
use anyhow::{ensure, Context, Result};
use sqlx::{Connection, MySqlConnection};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const ERROR_SAFE_DURATION: Duration = Duration::from_secs(5);
const MAX_TRIES: usize = 8;
const MYSQL_RANDOM_ERROR: &str = "ticdc-rs/sql/MySQLSinkTxnRandomError";
const MYSQL_DUPLICATE_ERROR: &str =
    "ticdc-rs/sql/MySQLDuplicateEntryError";
mod receipts;
#[cfg(test)]
mod pinned_mysql_writer_live_tests;
#[cfg(test)]
mod pinned_go_writer_tests;

#[derive(Clone, Default)]
pub(crate) struct Windows(Arc<Mutex<BTreeMap<String, Instant>>>);
impl Windows {
    #[cfg(test)]
    fn active(&self, key: &str, now: Instant) -> bool {
        self.active_for(key, now, ERROR_SAFE_DURATION)
    }
    fn active_for(&self, key: &str, now: Instant, duration: Duration) -> bool {
        let mut windows = self.0.lock().unwrap();
        windows.retain(|_, at| now.saturating_duration_since(*at) <= duration);
        windows.contains_key(key)
    }
    #[cfg(test)]
    fn enter(&self, key: &str, now: Instant) {
        self.enter_for(key, now, ERROR_SAFE_DURATION);
    }
    fn enter_for(&self, key: &str, now: Instant, duration: Duration) {
        let mut windows = self.0.lock().unwrap();
        windows.retain(|_, at| now.saturating_duration_since(*at) <= duration);
        // Native does not extend an already active error window.
        windows.entry(key.to_owned()).or_insert(now);
    }
}
pub(crate) struct Writer {
    /// Attempts for one flush; native zero is normalized to one at entry.
    pub max_tries: usize,
    pub windows: Windows,
    pub scope: Option<String>,
    pub role: Option<String>,
    pub child: bool,
    pub(crate) ordered_schemas: Option<sql_batch::ordered_validation::Window>,
    error_safe: bool,
    error_safe_duration: Duration,
}
impl Default for Writer {
    fn default() -> Self {
        Self {
            max_tries: MAX_TRIES,
            windows: Windows::default(),
            scope: None,
            role: None,
            child: false,
            ordered_schemas: None,
            error_safe: false,
            error_safe_duration: ERROR_SAFE_DURATION,
        }
    }
}
impl Writer {
    fn key<'a>(&'a self, feed: &'a str) -> &'a str {
        self.scope.as_deref().unwrap_or(feed)
    }
    pub fn begin(&mut self, feed: &str) {
        self.error_safe = self.windows.active_for(
            self.key(feed), Instant::now(), self.error_safe_duration,
        );
    }
    pub fn duplicate(&mut self, feed: &str) {
        self.windows.enter_for(self.key(feed), Instant::now(), self.error_safe_duration);
        self.error_safe = true;
        log::info!("Meet Duplicate Entry Error, retry the dmls in safemode; feed={feed}");
    }
    pub fn observe_duplicate(&mut self, feed: &str, error: Option<&anyhow::Error>) -> bool {
        if !error.is_some_and(duplicate) {
            return false;
        }
        if !self.error_safe {
            self.duplicate(feed);
        }
        true
    }
    pub fn safe(&self, forced: bool, commit: u64, replicating: u64) -> bool {
        forced || self.error_safe || commit < replicating
    }
}

pub(crate) fn number(error: &anyhow::Error) -> Option<u16> {
    error
        .downcast_ref::<sqlx::Error>()?
        .as_database_error()?
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .map(|e| e.number())
}
pub(crate) fn duplicate(error: &anyhow::Error) -> bool {
    number(error) == Some(1062)
        || error.chain().any(|cause| cause.to_string().contains("Duplicate entry"))
}
fn retryable_number(number: u16, message: &str) -> bool {
    matches!(
        number,
        1213 | 8005 | 8022 | 8027 | 8028 | 8245 | 9001 | 9003 | 9004 | 9007
    ) || number == 1105
        && [
            "Information schema is out of date",
            "Information schema is changed",
        ]
        .iter()
        .any(|fragment| message.contains(*fragment))
}
fn retryable(error: &anyhow::Error) -> bool {
    if error.is::<crate::ddl::Fatal>() || error.is::<Stopped>() {
        return false;
    }
    if crate::sql_timeout::terminal(error) {
        return false;
    }
    match error.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::Database(database)) => database
            .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .is_some_and(|database| retryable_number(database.number(), database.message())),
        // Socket errors keep the existing reconnect/receipt reconciliation path.
        Some(_) => true,
        None => false,
    }
}
// The sink-local policy is broader than pkg/errors' public utility. Only
// actual driver errors use the MySQL rule; non-driver errors keep the strict
// utility classification, including terminal validation and cancellation.
fn sink_retryable(error: &anyhow::Error) -> bool {
    if error.is::<crate::ddl::Fatal>() || error.is::<Stopped>()
        || crate::sql_timeout::terminal(error)
    {
        return false;
    }
    match number(error) {
        Some(number) => !matches!(number, 1049 | 1062 | 1146),
        None => retryable(error),
    }
}
fn backoff(attempt: usize) -> Duration {
    // pkg/retry.getBackoffInMs, with the MySQL writer's 100ms / 5s bounds.
    let temp = (100u64 * (1u64 << attempt.min(16))).min(5000) / 2;
    let spread = (temp + rand::random_range(0..temp)) * 3;
    Duration::from_millis((100 + rand::random_range(0..spread)).min(5000))
}

#[async_trait::async_trait]
pub(crate) trait Batch: Send {
    /// Notify the owner after this flush has committed or reconciled an
    /// already committed range. Failed attempts never publish completion.
    fn post_flush(&mut self) {}

    async fn lock_root(
        &mut self,
        down: &mut MySqlConnection,
        session: &Session<'_>,
    ) -> Result<u64> {
        lock_checkpoint(down, session.feed).await
    }

    fn independent(&self) -> bool {
        false
    }
    fn children(&self) -> &[u64] {
        &[]
    }
    fn retain_children(&mut self, _pending: Vec<u64>) {}
    async fn prepare(&mut self, _down: &mut MySqlConnection, _control: &Control) -> Result<()> {
        Ok(())
    }
    async fn reconnected(&mut self, _down: &mut MySqlConnection, _control: &Control) -> Result<()> {
        Ok(())
    }
    async fn has_dml(
        &mut self,
        _down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<bool>;
    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<u64>;
}
pub(crate) struct Session<'a> {
    pub feed: &'a str,
    pub checkpoint: u64,
    /// None denotes a DDL intent, whose pending row supplies idempotency.
    pub end: Option<u64>,
    /// A source commit executed by a parallel writer. Its receipt commits
    /// with the data; only the coordinator may publish the root checkpoint.
    pub child_hash: Option<[u8; 32]>,
}

pub(crate) async fn pending_commits(
    down: &mut MySqlConnection,
    feed: &str,
    root: u64,
    hash: [u8; 32],
    commits: &[u64],
) -> Result<Vec<u64>> {
    receipts::pending(down, feed, root, hash, commits, false).await
}

async fn reconnect(
    down: &mut MySqlConnection,
    control: &mut Control,
    pd: &Pd,
    feed: &str,
) -> Result<()> {
    // The external data slot remains reserved across replacement. Drop its old
    // transport before opening another physical connection under that slot.
    down.abort();
    let next = match control.sql_transport.replacement().await? {
        Some(connection) => connection,
        None => crate::sql_sink::connect(&control.downstream).await?,
    };
    let old = std::mem::replace(down, next);
    let _ = tokio::time::timeout(Duration::from_secs(5), old.close()).await;
    crate::configure_session(down).await?;
    // A replacement may already hold bindings for the global statement cache.
    // The current batch's multi-statement fallback remains in force.
    control.sql_transport.reconnect();
    control.sql_transport.initialize(down).await?;
    crate::sql_session::claim(
        down,
        control.authority.as_ref(),
        control.sql_writer.role.as_deref().unwrap_or(feed),
        Some(pd.cluster_id),
    )
    .await
}

async fn lock_checkpoint(down: &mut MySqlConnection, feed: &str) -> Result<u64> {
    Ok(
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
            .bind(feed)
            .fetch_one(down)
            .await?,
    )
}

async fn attempt(
    down: &mut MySqlConnection,
    batch: &mut dyn Batch,
    session: &Session<'_>,
    control: &mut Control,
    pd: &mut Pd,
    reconnected: bool,
) -> Result<u64> {
    control.sql_transport.start_attempt();
    let independent = batch.independent();
    // TiDB can expose current DDL status with information_schema pinned to an
    // older transaction snapshot. Check accepted jobs before BEGIN and check
    // the durable checkpoint again while committing the actual batch.
    let prepare_root = session.child_hash.is_none() && (independent || session.end.is_some());
    if prepare_root {
        let actual: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(session.feed)
            .fetch_one(&mut *down)
            .await?;
        if session.end.is_some_and(|end| actual >= end) {
            return Ok(0);
        }
        if !independent {
            ensure!(
                actual == session.checkpoint,
                "SQL checkpoint changed while preparing batch"
            );
        }
        if reconnected {
            batch.reconnected(down, control).await?;
        }
        batch.prepare(down, control).await?;
    }
    if let Some(hash) = session.child_hash {
        let commits = batch.children().to_vec();
        ensure!(
            !commits.is_empty()
                && commits.windows(2).all(|w| w[0] < w[1])
                && commits.last() == session.end.as_ref(),
            "invalid parallel commit manifest"
        );
        let actual: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(session.feed)
            .fetch_one(&mut *down)
            .await?;
        let pending = receipts::pending(down, session.feed, actual, hash, &commits, false).await?;
        if pending.is_empty() {
            return Ok(0);
        }
        batch.retain_children(pending);
        // Validation can update accepted-DDL metadata. Finish it before user
        // row locks, so one blocked child cannot hold the root's metadata lock.
        if reconnected {
            batch.reconnected(down, control).await?;
        }
        batch.prepare(down, control).await?;
    }
    // Independent spans reload the shared catalog after locking their range.
    // TiDB optimistic transactions ignore READ COMMITTED and retain an older
    // snapshot. Ordinary serial/parallel DML keeps its configured mode.
    let mut tx = if independent {
        crate::sql_sink::begin_metadata(down).await?
    } else {
        down.begin().await?
    };
    let mut children = Vec::new();
    let result = async {
        let actual: u64 = if session.child_hash.is_some() || independent {
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(session.feed).fetch_one(&mut *tx).await?
        } else {
            batch.lock_root(&mut tx, session).await?
        };
        if session.end.is_some_and(|end| actual >= end) { return Ok(0); }
        if let Some(hash) = session.child_hash {
            ensure!(actual >= session.checkpoint, "parallel root checkpoint regressed");
            children = receipts::pending(&mut tx, session.feed, actual, hash, batch.children(), true).await?;
            if children.is_empty() { return Ok(0); }
            batch.retain_children(children.clone());
        } else if independent {
            ensure!(actual >= session.checkpoint, "span root checkpoint regressed");
        } else {
            ensure!(actual == session.checkpoint, "SQL checkpoint changed while retrying batch");
        }
        // An inner retry replaces the session without returning to the outer
        // worker's reopen path. Validate its complete target before any DML.
        // Reconciled, already committed ranges above need no replay validation.
        if reconnected && session.child_hash.is_none() && !prepare_root { batch.reconnected(&mut tx, control).await?; }
        // Native Flush skips DML instrumentation for an empty/filtered batch.
        // Metadata-only checkpoints and DDL intents must not consume the point.
        // Registration inspection does not consume counted/probability actions.
        // Keep this fresh per attempt, so runtime API changes affect retries.
        let instrument_dml = cfg!(feature = "failpoints")
            && (crate::failpoints::configured(MYSQL_RANDOM_ERROR).await
                || crate::failpoints::configured(MYSQL_DUPLICATE_ERROR).await);
        let pending = if instrument_dml && session.end.is_none() {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(session.feed).fetch_one(&mut *tx).await? != 0
        } else { false };
        let dml = instrument_dml && !pending && batch.has_dml(&mut tx, control, pd).await?;
        if dml && crate::failpoints::active(MYSQL_RANDOM_ERROR).await {
            log::warn!("inject MySQLSinkTxnRandomError");
            return Err(sqlx::Error::Io(std::io::Error::new(std::io::ErrorKind::ConnectionAborted, "injected MySQL bad connection")).into());
        }
        if dml && crate::failpoints::active(MYSQL_DUPLICATE_ERROR).await {
            // Use a real MySQL errno so the same classifier handles injection
            // and an actual conflicting target row.
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) SELECT feed,ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(session.feed).execute(&mut *tx).await?;
        }
        control.synced_ts = 0;
        let rows = batch.execute(&mut tx, control, pd).await?;
        crate::synced_status::record(&mut tx, session.feed, control.sql_writer.role.as_deref().unwrap_or("serial"), control.synced_ts).await?;
        if session.child_hash.is_some() {
            receipts::finish(&mut tx, session.feed, &children).await?;
        }
        if control.stopped() { return Err(Stopped.into()); }
        if let Some(authority) = &control.authority {
            crate::server::write_lease::wait(&mut control.stop_receiver()).await?;
            authority.check().await?;
        }
        Ok(rows)
    }.await;
    match result {
        Ok(rows) => {
            let committed = tx.commit().await;
            if let Err(error) = control.sql_transport.finish_attempt(down).await {
                down.abort();
                log::warn!("SQL statement cleanup after COMMIT failed: {error:#}");
            }
            committed?;
            control
                .stats
                .last_synced_ts
                .fetch_max(control.synced_ts, std::sync::atomic::Ordering::Relaxed);
            control
                .recovery
                .prune(session.end.unwrap_or(session.checkpoint));
            Ok(rows)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            if let Err(cleanup) = control.sql_transport.finish_attempt(down).await {
                down.abort();
                log::debug!("SQL statement cleanup after ROLLBACK failed: {cleanup:#}");
            }
            control.sql_transport.start_attempt();
            Err(error)
        }
    }
}

pub(crate) async fn transact(
    down: &mut MySqlConnection,
    batch: &mut dyn Batch,
    session: Session<'_>,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<u64> {
    if control.mq.is_none() {
        control.sql_transport.initialize(down).await?;
    }
    control.sql_transport.start_batch();
    control.sql_writer.child = session.child_hash.is_some() || batch.independent();
    control.sql_writer.begin(session.feed);
    let max_tries = control.sql_writer.max_tries.max(1);
    let result = async {
        let mut attempt_count = 0;
        let mut used_fallback = false;
        let mut needs_connection = false;
        loop {
            if control.stopped() { return Err(Stopped.into()); }
            control.maintain(pd, session.feed, session.checkpoint).await?;
            if let Some(authority) = &control.authority { authority.check().await?; }
            let started = Instant::now();
            control.sink_batch_bytes = 0;
            let result = if needs_connection {
                match reconnect(down, control, pd, session.feed).await {
                    Ok(()) => { needs_connection = false; attempt(down, batch, &session, control, pd, true).await }
                    Err(error) => Err(error),
                }
            } else {
                attempt(down, batch, &session, control, pd, false).await
            };
            if result.is_err() {
                // Reconnects, ambiguous commits and safe-mode retries all
                // require fresh target validation.
                control.sql_writer.ordered_schemas = None;
            }
            if !result.as_ref().is_err_and(|error| error.is::<Stopped>()) {
                crate::ticdc_metrics::sink::record_sql(control, session.feed, started.elapsed(), &result, session.end.is_some());
                control.stats.telemetry.record(
                    "sql_write", started.elapsed(), result.is_ok(), result.as_ref().copied().unwrap_or(0), 0,
                );
            }
            match result {
                Ok(rows) => {
                    batch.post_flush();
                    return Ok(rows);
                }
                Err(error) if !used_fallback && control.sql_writer.observe_duplicate(session.feed, Some(&error)) => {
                    used_fallback = true;
                    attempt_count = 0;
                }
                Err(error) => {
                    attempt_count += 1;
                    if !sink_retryable(&error) || attempt_count >= max_tries { return Err(error); }
                    log::warn!("execute DMLs with error, retry later; feed={} attempt={attempt_count} error={error:#}", session.feed);
                    let delay = backoff(attempt_count);
                    tokio::select! { _=control.cancelled()=>return Err(Stopped.into()), _=tokio::time::sleep(delay)=>{} }
                    // A deadlock rolled back the complete server transaction;
                    // a broken or ambiguous connection must also be replaced.
                    if number(&error).is_none() { needs_connection = true; }
                }
            }
        }
    }.await;
    result
}

pub(crate) enum CatalogCheck {
    Local,
    Full,
    // The digest belongs to this immutable request only. Every transaction
    // rechecks it while locking the same row as the durable checkpoint.
    Ordered {
        digest: Option<String>,
        keys: Vec<String>,
        cleanup: bool,
    },
}

pub(crate) struct Rows<'a> {
    pub feed: &'a str,
    pub checkpoint: u64,
    pub end: u64,
    pub tables: &'a [&'a crate::codec::Table],
    pub jobs: &'a crate::codec::Table,
    pub pipeline: &'a mut crate::pipeline::Pipeline,
    pub catalog: Option<&'a crate::catalog::Catalog>,
    pub snapshot: bool,
    pub catalog_check: CatalogCheck,
    pub children: Option<&'a [u64]>,
}
impl Rows<'_> {
    /// Share the connection and prepared statements, never a SQL transaction,
    /// across an ordered delivery window. A retry reconciles just its current
    /// commit. The source can recover a partial window from the root checkpoint.
    pub(crate) async fn transact_ordered(
        mut self,
        down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<()> {
        ensure!(
            self.children.is_none(),
            "ordered rows cannot be parallel children"
        );
        if matches!(self.catalog_check, CatalogCheck::Full) {
            let catalog = self.catalog.context("missing ordered dispatcher catalog")?;
            self.catalog_check = CatalogCheck::Ordered {
                digest: None,
                keys: crate::catalog::checkpoint_keys(self.feed, catalog),
                cleanup: true,
            };
        }
        let upper = self.end;
        let mut synced = 0;
        let mut window = None;
        let mut first = true;
        while self.checkpoint < upper {
            // An empty resolved interval still needs its durable checkpoint.
            self.end = self
                .pipeline
                .store
                .next_stamp(self.checkpoint, upper)
                .await?
                .unwrap_or(upper);
            let session = Session {
                feed: self.feed,
                checkpoint: self.checkpoint,
                end: Some(self.end),
                child_hash: None,
            };
            if first {
                first = false;
                if self.end < upper
                    && control.allow_missing_targets
                    && !control.checkpoint_override
                    && !control.bdr_mode
                    && down.server_version_text().starts_with("8.")
                    && !sql_batch::tidb(down, control).await
                {
                    window = Some(sql_batch::ordered_validation::Window::default());
                }
            }
            control.sql_writer.ordered_schemas = window.take();
            let result = transact(down, &mut self, session, control, pd).await;
            window = control.sql_writer.ordered_schemas.take();
            result?;
            synced = synced.max(control.synced_ts);
            self.checkpoint = self.end;
        }
        control.synced_ts = synced;
        Ok(())
    }

    pub(crate) fn confirm_catalog(&self, stored: &str) -> Result<()> {
        if !matches!(self.catalog_check, CatalogCheck::Local) {
            ensure!(
                serde_json::from_str::<serde_json::Value>(stored)?
                    == serde_json::to_value(self.catalog.unwrap())?,
                "dispatcher catalog changed"
            );
        }
        Ok(())
    }

    async fn validate_recovery(&self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        if control
            .recovery
            .positions
            .get(&0)
            .is_some_and(|p| p.ts <= self.end)
        {
            if let Some(catalog) = self.catalog {
                catalog
                    .validate_target(down, self.feed, control, self.snapshot, self.end)
                    .await?;
            }
        }
        for table in self.tables {
            if control
                .target_validation_table
                .is_some_and(|id| table.id != id)
            {
                continue;
            }
            if table
                .physical
                .iter()
                .any(|id| control.recovery.positions.contains_key(id))
                && !control.recovery.deferred(table, self.end)
                && !control.deferred_tables.contains(&table.qualified)
                && !control.event_filter.can_ignore_ddl(table)
            {
                crate::bdr::validate_target(down, self.feed, table, control).await?;
            }
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl Batch for Rows<'_> {
    async fn lock_root(
        &mut self,
        down: &mut MySqlConnection,
        session: &Session<'_>,
    ) -> Result<u64> {
        let CatalogCheck::Ordered {
            digest: previous, ..
        } = &self.catalog_check
        else {
            return lock_checkpoint(down, session.feed).await;
        };
        // Compare the database's own bytes, independent of JSON key ordering
        // or whitespace. On a miss, retain semantic JSON comparison under
        // the lock. A NULL SHA2 result always forces full validation.
        // An ordered dispatcher has no concurrent span writers. The maintainer
        // owns exact syncpoint boundaries. Probe for recovery state on every
        // commit so an existing receipt still retires with its checkpoint.
        let (actual, digest, pending): (u64, Option<String>, i64) = sqlx::query_as(
            "SELECT ts,SHA2(schema_json,256), \
             EXISTS(SELECT 1 FROM tidb_cdc.pending_syncpoints WHERE feed=?) OR \
             EXISTS(SELECT 1 FROM tidb_cdc.span_checkpoints WHERE feed=?) \
             FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE",
        )
        .bind(session.feed)
        .bind(session.feed)
        .bind(session.feed)
        .fetch_one(&mut *down)
        .await?;
        if actual != session.checkpoint {
            return Ok(actual);
        }
        if digest.is_none() || *previous != digest {
            let stored: String = sqlx::query_scalar(
                "SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE",
            )
            .bind(session.feed)
            .fetch_one(down)
            .await?;
            self.confirm_catalog(&stored)?;
        }
        if let CatalogCheck::Ordered {
            digest: saved,
            cleanup,
            ..
        } = &mut self.catalog_check
        {
            *saved = digest;
            *cleanup = pending != 0;
        }
        Ok(actual)
    }

    fn children(&self) -> &[u64] {
        self.children.unwrap_or(&[])
    }
    fn retain_children(&mut self, pending: Vec<u64>) {
        self.pipeline.store.select(pending);
    }
    async fn prepare(&mut self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        self.validate_recovery(down, control).await?;
        if control.mq.is_none() {
            crate::ddl_job::refresh(down, self.feed, u64::MAX, None, self.tables, control).await?;
        }
        Ok(())
    }
    async fn reconnected(&mut self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        if let Some(catalog) = self.catalog {
            catalog
                .validate_target(down, self.feed, control, self.snapshot, self.checkpoint)
                .await?;
        } else if !control.checkpoint_override {
            for table in self.tables {
                if control
                    .target_validation_table
                    .is_some_and(|id| table.id != id)
                {
                    continue;
                }
                if control.deferred_tables.contains(&table.qualified)
                    || control.event_filter.can_ignore_ddl(table)
                    || control.recovery.deferred(table, self.checkpoint)
                {
                    continue;
                }
                crate::bdr::validate_target(down, self.feed, table, control)
                    .await
                    .map_err(|e| crate::ddl::validation_error("worker target schema", e))?;
            }
        }
        Ok(())
    }
    async fn has_dml(
        &mut self,
        _down: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<bool> {
        has_rows(
            self.pipeline,
            self.tables,
            self.jobs,
            self.checkpoint,
            self.end,
            control,
            pd,
        )
        .await
    }
    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<u64> {
        if matches!(self.catalog_check, CatalogCheck::Full) {
            let schema: String =
                sqlx::query_scalar("SELECT schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(self.feed)
                    .fetch_one(&mut *tx)
                    .await?;
            self.confirm_catalog(&schema)?;
        }
        self.execute_data(tx, control, pd).await
    }
}

impl Rows<'_> {
    pub(crate) async fn execute_data(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<u64> {
        let count = crate::sql_compaction::stream(
            tx,
            self.tables,
            self.jobs,
            self.pipeline,
            self.checkpoint,
            self.end,
            control,
            pd,
        )
        .await?;
        control.sql_transport.flush(tx).await?;
        if self.children.is_some() {
            return Ok(count);
        }
        if let Some(catalog) = self.catalog {
            if let CatalogCheck::Ordered {
                keys,
                cleanup: false,
                ..
            } = &self.catalog_check
            {
                crate::catalog::update_checkpoints(tx, keys, self.end).await?;
            } else {
                crate::catalog::progress(tx, self.feed, catalog, self.end).await?;
            }
            if control.mq.is_none() {
                control
                    .syncpoint
                    .record_after_dml(tx, self.feed, self.end)
                    .await?;
            }
        } else {
            sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                .bind(self.end)
                .bind(self.feed)
                .execute(tx)
                .await?;
        }
        Ok(count)
    }
}

pub(crate) async fn has_rows(
    pipeline: &mut crate::pipeline::Pipeline,
    tables: &[&crate::codec::Table],
    jobs: &crate::codec::Table,
    start: u64,
    end: u64,
    control: &mut Control,
    pd: &mut Pd,
) -> Result<bool> {
    Ok(scan_rows(pipeline, tables, jobs, start, end, control, pd, true).await? != 0)
}

#[cfg(test)]
include!("inline_tests.rs");

pub(crate) fn raw_kv_size(row: &crate::cdcpb::event::Row) -> u64 {
    // Native RawKVEntry.GetSize: header, key, current value and preimage.
    40 + row.key.len() as u64 + row.value.len() as u64 + row.old_value.len() as u64
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn scan_rows(
    pipeline: &mut crate::pipeline::Pipeline,
    tables: &[&crate::codec::Table],
    jobs: &crate::codec::Table,
    start: u64,
    end: u64,
    control: &mut Control,
    pd: &mut Pd,
    first_only: bool,
) -> Result<u64> {
    #[cfg(test)]
    if !first_only {
        RANGE_SIZE_SCANS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    let mut size = 0u64;
    let mut cursor = start;
    let physical = Table::record_table_index(tables.iter().copied());
    while let Some(ts) = pipeline.store.next_stamp(cursor, end).await? {
        let mut after = Vec::new();
        loop {
            if control.stopped() {
                return Err(Stopped.into());
            }
            control
                .maintain(pd, &pipeline.feed, pipeline.checkpoint)
                .await?;
            let rows = pipeline.store.batch(ts, &after, None).await?;
            if rows.is_empty() {
                break;
            }
            after = rows.last().unwrap().key.clone();
            let routed = rows.iter().filter_map(|row| {
                if row.key.starts_with(&jobs.prefix) || !control.recovery.accepts(row) {
                    return None;
                }
                Some(
                    Table::record_table_id(&row.key)
                        .and_then(|id| physical.get(&id))
                        .map(|&index| (tables[index], row))
                        .context("row is outside subscribed table spans"),
                )
            });
            if first_only {
                for route in routed {
                    let (table, row) = route?;
                    let plan = control
                        .event_filter
                        .plan(
                            table,
                            row,
                            &mut pipeline.store,
                            &control.integrity,
                            &control.upstream,
                            control.output_raw_change_event,
                        )
                        .await?;
                    if !plan.is_empty() {
                        return Ok(raw_kv_size(row));
                    }
                }
                continue;
            }
            let routed = routed.collect::<Result<Vec<_>>>()?;
            let plans = control
                .event_filter
                .plan_page(
                    &routed,
                    &mut pipeline.store,
                    &control.integrity,
                    &control.upstream,
                    control.output_raw_change_event,
                )
                .await?;
            for ((_, row), plan) in routed.into_iter().zip(plans) {
                if !plan.is_empty() {
                    // Split parts charge one accepted source record.
                    size = size.saturating_add(raw_kv_size(row));
                }
            }
        }
        cursor = ts;
    }
    Ok(size)
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "failpoints"))]
mod injection_test;

#[cfg(test)]
#[path = "pinned_go_error_tests.rs"]
pub(crate) mod pinned_go_error_tests;

pub(crate) async fn apply_row(
    down: &mut MySqlConnection,
    table: &Table,
    row: &cdcpb::event::Row,
    delete: bool,
    old_keys: &mut Option<MySqlConnection>,
    control: &mut Control,
) -> Result<()> {
    let replicating = control
        .table_replicating_ts
        .get(&table.id)
        .copied()
        .unwrap_or(control.replicating_ts);
    let normal = !control
        .sql_writer
        .safe(control.safe_mode, row.commit_ts, replicating);
    if delete && normal && row.op_type != 2 {
        return Ok(());
    }
    if delete {
        if row.op_type == 2 {
            if table.needs_old_value() && row.old_value.is_empty() {
                return Ok(());
            }
        } else if row.old_value.is_empty() {
            return Ok(());
        }
        let keys = table.dml_key_values(&row.key, &row.old_value)?;
        let command = sql_transport::Command::single(
            table,
            &[],
            &keys,
            sql_batch::Kind::Delete,
            false,
            control.sql_transport.prepared(),
        )?;
        control.sql_transport.execute(down, command).await?;
    } else {
        if row.op_type == 2 {
            return Ok(());
        }
        ensure!(row.op_type == 1, "unknown row operation {}", row.op_type);
        let values = table.decode(&row.value, table.handle(&row.key)?)?;
        let expected = if table.audit.is_empty() {
            None
        } else {
            if old_keys.is_none() {
                let mut up = control
                    .connect_upstream()
                    .await
                    .context("connect source for CHAR expression verification")?;
                configure_session(&mut up).await?;
                *old_keys = Some(up);
            }
            audit::at_row(old_keys.as_mut().unwrap(), table, row).await?
        };
        let command = if normal && !row.old_value.is_empty() {
            let keys = table.dml_key_values(&row.key, &row.old_value)?;
            sql_transport::Command::single(
                table,
                &values,
                &keys,
                sql_batch::Kind::Update,
                false,
                control.sql_transport.prepared(),
            )?
        } else {
            sql_transport::Command::single(
                table,
                &values,
                &[],
                sql_batch::Kind::Insert,
                !normal,
                control.sql_transport.prepared(),
            )?
        };
        let check_virtual = table.virtual_key() && !table.integer && !table.common;
        let written = if check_virtual || !table.audit.is_empty() {
            control.sql_transport.execute(down, command).await?
        } else {
            control.sql_transport.enqueue(down, command).await?;
            0
        };
        if table.virtual_key()
            && !table.integer
            && !table.common
            && written != 1
            && !(normal && written == 0)
        {
            return Err(
                ddl::Fatal("computed virtual key collided with another target row".into()).into(),
            );
        }
        if !table.audit.is_empty() && (!normal || written != 0) {
            audit::verify(down, table, &values, expected.as_ref()).await?;
        }
    }
    Ok(())
}
