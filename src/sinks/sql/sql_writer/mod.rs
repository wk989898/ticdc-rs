//! SQL writer lifetime and whole-transaction retries. DML reports progress
//! after COMMIT. DDL and exact syncpoints use durable SQL barriers.
use crate::compat::collections::BTreeMap;
use crate::{
    audit, cdcpb,
    codec::Table,
    configure_session, ddl,
    source::Pd,
    sql_batch, sql_transport,
    worker::{Control, Stopped},
};
use anyhow::{ensure, Context, Result};
use sqlx::{Connection, MySqlConnection};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const ERROR_SAFE_DURATION: Duration = Duration::from_secs(5);
const MAX_TRIES: usize = 8;
const MYSQL_RANDOM_ERROR: &str = "ticdc-rs/sql/MySQLSinkTxnRandomError";
const MYSQL_DUPLICATE_ERROR: &str = "ticdc-rs/sql/MySQLDuplicateEntryError";
mod ordered_parallel;
mod receipts;
pub(crate) use ordered_parallel::Schedule;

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
    pub(crate) local_inserts: Option<crate::sql_compaction::PlannedRows>,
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
            local_inserts: None,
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
        self.error_safe =
            self.windows
                .active_for(self.key(feed), Instant::now(), self.error_safe_duration);
    }
    pub fn duplicate(&mut self, feed: &str) {
        self.windows
            .enter_for(self.key(feed), Instant::now(), self.error_safe_duration);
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
    /// Prepare a post-flush replay and report whether to discard the socket.
    fn prepare_commit_retry(&mut self, error: &anyhow::Error) -> bool {
        // Optimistic TiDB transactions can report a duplicate at COMMIT.
        // Leave the window transition to observe_duplicate, just as for INSERT.
        if duplicate(error) {
            return false;
        }
        self.error_safe = true;
        // A lost reply may hide a committed transaction. Discard the socket
        // only when the retry loop will reconnect before the next attempt.
        number(error).is_none()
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
        || error
            .chain()
            .any(|cause| cause.to_string().contains("Duplicate entry"))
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
        // An ambiguous COMMIT is replayed in safe mode after reconnect.
        Some(_) => true,
        None => false,
    }
}
// The sink-local policy is broader than pkg/errors' public utility. Only
// actual driver errors use the MySQL rule; non-driver errors keep the strict
// utility classification, including terminal validation and cancellation.
fn sink_retryable(error: &anyhow::Error) -> bool {
    if error.is::<crate::ddl::Fatal>()
        || error.is::<Stopped>()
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

    fn post_flush_progress(&self) -> bool {
        false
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
    /// Parallel commit manifest hash, used only to read pre-upgrade receipts.
    pub child_hash: Option<[u8; 32]>,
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
    let source = control.isolation.is_none().then_some(pd.cluster_id);
    if control.native_sql() {
        let owner = control
            .authority
            .as_ref()
            .context("missing SQL authority")?;
        if let Some(role) = control.sql_writer.role.as_deref() {
            crate::catalog::native::claim_lane(down, owner, feed, role, source).await?;
        } else {
            if let Some(source) = source {
                crate::resume::check_target(down, source).await?;
            }
            crate::catalog::native::lock(down, owner, feed).await?;
        }
        return Ok(());
    }
    crate::sql_session::claim(
        down,
        control.authority.as_ref(),
        control.sql_writer.role.as_deref().unwrap_or(feed),
        source,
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

async fn check_commit(control: &Control, dml: bool) -> Result<()> {
    if control.stopped() {
        return Err(Stopped.into());
    }
    if let Some(authority) = &control.authority {
        loop {
            crate::server::write_lease::wait(&mut control.stop_receiver()).await?;
            if dml {
                authority.check_dml().await?;
            } else {
                authority.check().await?;
            }
            // A slow readback must not outlive the capture grant.
            if crate::server::write_lease::is_writable() {
                break;
            }
        }
    }
    Ok(())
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
    let prepare_root = independent || session.end.is_some();
    if let Some(hash) = session.child_hash {
        let commits = batch.children().to_vec();
        ensure!(
            !commits.is_empty()
                && commits.windows(2).all(|w| w[0] < w[1])
                && commits.last() <= session.end.as_ref(),
            "invalid parallel commit manifest"
        );
        if control.recovery.legacy_commits {
            let pending =
                receipts::pending(down, session.feed, session.checkpoint, hash, &commits).await?;
            if pending.is_empty() {
                control.synced_ts = 0;
                return Ok(0);
            }
            batch.retain_children(pending);
        }
    }
    let post_flush = batch.post_flush_progress();
    if prepare_root {
        if !post_flush {
            let actual: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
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
        }
        if reconnected {
            batch.reconnected(down, control).await?;
        }
        batch.prepare(down, control).await?;
    }
    let mut tx = if independent {
        crate::sql_sink::begin_metadata(down).await?
    } else {
        down.begin().await?
    };
    let result = async {
        let actual = if post_flush {
            session.checkpoint
        } else if independent {
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(session.feed)
                .fetch_one(&mut *tx)
                .await?
        } else {
            lock_checkpoint(&mut tx, session.feed).await?
        };
        if session.end.is_some_and(|end| actual >= end) { return Ok(0); }
        if independent {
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
        let pending = if instrument_dml && !control.native_sql() && session.end.is_none() {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(session.feed).fetch_one(&mut *tx).await? != 0
        } else { false };
        let dml = instrument_dml && !pending && batch.has_dml(&mut tx, control, pd).await?;
        if dml && crate::failpoints::active(MYSQL_RANDOM_ERROR).await {
            log::warn!("inject MySQLSinkTxnRandomError");
            return Err(sqlx::Error::Io(std::io::Error::new(std::io::ErrorKind::ConnectionAborted, "injected MySQL bad connection")).into());
        }
        if dml && crate::failpoints::active(MYSQL_DUPLICATE_ERROR).await {
            // Exercise the duplicate-message fallback without a private SQL table.
            if control.native_sql() {
                anyhow::bail!("Duplicate entry injected by MySQLDuplicateEntryError");
            }
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) SELECT feed,ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(session.feed).execute(&mut *tx).await?;
        }
        control.synced_ts = 0;
        let rows = batch.execute(&mut tx, control, pd).await?;
        if !post_flush {
            crate::synced_status::record(&mut tx, session.feed, control.sql_writer.role.as_deref().unwrap_or("serial"), control.synced_ts).await?;
        }
        check_commit(control, post_flush).await?;
        Ok(rows)
    }.await;
    match result {
        Ok(rows) => {
            let committing = Instant::now();
            let committed = tx.commit().await;
            log::debug!(
                "SQL COMMIT timing feed={} end={} rows={rows} elapsed_us={} success={}",
                session.feed,
                session.end.unwrap_or_default(),
                committing.elapsed().as_micros(),
                committed.is_ok()
            );
            if let Err(error) = control.sql_transport.finish_attempt(down).await {
                down.abort();
                log::warn!("SQL statement cleanup after COMMIT failed: {error:#}");
            }
            if let Err(error) = committed {
                let error = anyhow::Error::new(error);
                if post_flush && control.sql_writer.prepare_commit_retry(&error) {
                    down.abort();
                }
                return Err(error);
            }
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
    control.sql_writer.child = session.child_hash.is_some()
        || batch.independent()
        || (batch.post_flush_progress() && control.sql_writer.role.is_some());
    control.sql_writer.begin(session.feed);
    let max_tries = control.sql_writer.max_tries.max(1);
    let result = async {
        let mut attempt_count = 0;
        let mut used_fallback = false;
        let mut needs_connection = false;
        loop {
            if control.stopped() { return Err(Stopped.into()); }
            control.maintain(pd, session.feed, session.checkpoint).await?;
            if let Some(authority) = &control.authority {
                if batch.post_flush_progress() {
                    authority.check_dml().await?;
                } else {
                    authority.check().await?;
                }
            }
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
                    if (control.standalone.is_some() && number(&error).is_none()) || !sink_retryable(&error) || attempt_count >= max_tries { return Err(error); }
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
    Syncpoint,
    /// The maintainer acknowledges the contiguous prefix to the Coordinator.
    PostFlush {
        check_catalog: bool,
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
    /// across an ordered delivery window. Unacknowledged windows can replay.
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
        let upper = self.end;
        let syncpoint = matches!(self.catalog_check, CatalogCheck::Syncpoint);
        let mut synced = 0;
        let mut window = None;
        let mut first = true;
        while self.checkpoint < upper {
            self.end = match self
                .pipeline
                .store
                .next_stamp(self.checkpoint, upper)
                .await?
            {
                Some(ts) => ts,
                None if !syncpoint => break,
                None => upper,
            };
            // A window ending at a syncpoint can contain earlier DML.
            // Only the last transaction needs the exact SQL predecessor.
            if syncpoint {
                self.catalog_check = if self.end == upper {
                    crate::catalog::align_barrier(
                        down,
                        self.feed,
                        self.catalog.context("missing syncpoint catalog")?,
                        self.checkpoint,
                        control.authority.as_ref(),
                    )
                    .await?;
                    CatalogCheck::Syncpoint
                } else {
                    CatalogCheck::PostFlush {
                        check_catalog: false,
                    }
                };
            }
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
                    let mut cache = sql_batch::ordered_validation::Window::default();
                    // The maintainer cannot send DDL until this window returns.
                    // Keep pinning target definitions in every transaction.
                    if self.post_flush_progress()
                        && control.recovery.positions.is_empty()
                        && (control.native_sql()
                            || !crate::ddl_job::has_pending(down, self.feed).await?)
                    {
                        cache.ddl_checked = true;
                    }
                    window = Some(cache);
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
        if !matches!(self.catalog_check, CatalogCheck::Syncpoint) {
            ensure!(
                serde_json::from_str::<serde_json::Value>(stored)?
                    == serde_json::to_value(self.catalog.unwrap())?,
                "dispatcher catalog changed"
            );
        }
        Ok(())
    }

    async fn check_dispatch_catalog(&self, down: &mut MySqlConnection) -> Result<()> {
        let (floor, schema): (u64, String) =
            sqlx::query_as("SELECT ts,schema_json FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(self.feed)
                .fetch_one(down)
                .await?;
        ensure!(
            floor <= self.checkpoint,
            "dispatcher is behind a SQL barrier"
        );
        self.confirm_catalog(&schema)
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
            if needs_recovery_check(table, self.end, control) {
                crate::bdr::validate_target(down, self.feed, table, control).await?;
            }
        }
        Ok(())
    }
}

fn needs_recovery_check(table: &Table, end: u64, control: &Control) -> bool {
    table
        .physical
        .iter()
        .any(|id| control.recovery.positions.contains_key(id))
        && !control.recovery.deferred(table, end)
        && !control.deferred_tables.contains(&table.qualified)
        && !control.event_filter.can_ignore_ddl(table)
}

// A native span carries a physical recovery position. For a single target
// one in-transaction check covers both recovery and DML. Keep catalog-wide
// and DDL recovery before BEGIN, where TiDB exposes the latest job status.
fn validate_span_in_transaction(tables: &[&Table], end: u64, control: &Control) -> bool {
    let [table] = tables else { return false };
    control.native_sql()
        && (control.allow_missing_targets || control.checkpoint_override)
        && !control.bdr_mode
        && control.target_validation_table == Some(table.id)
        && !control.recovery.positions.contains_key(&0)
        && needs_recovery_check(table, end, control)
}

#[async_trait::async_trait]
impl Batch for Rows<'_> {
    fn post_flush_progress(&self) -> bool {
        matches!(self.catalog_check, CatalogCheck::PostFlush { .. })
    }

    fn children(&self) -> &[u64] {
        self.children.unwrap_or(&[])
    }
    fn retain_children(&mut self, pending: Vec<u64>) {
        self.pipeline.store.select(pending);
    }
    async fn prepare(&mut self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        if matches!(
            self.catalog_check,
            CatalogCheck::PostFlush {
                check_catalog: true
            }
        ) {
            if control.native_sql() {
                control
                    .authority
                    .as_ref()
                    .context("missing SQL authority")?
                    .check_dml()
                    .await?;
            } else {
                self.check_dispatch_catalog(down).await?;
            }
            self.catalog_check = CatalogCheck::PostFlush {
                check_catalog: false,
            };
        }
        if !validate_span_in_transaction(self.tables, self.end, control) {
            self.validate_recovery(down, control).await?;
        }
        if control.mq.is_none()
            && !control.native_sql()
            && !control
                .sql_writer
                .ordered_schemas
                .as_ref()
                .is_some_and(|cache| cache.ddl_checked)
        {
            crate::ddl_job::refresh(down, self.feed, u64::MAX, None, self.tables, control).await?;
        }
        Ok(())
    }
    async fn reconnected(&mut self, down: &mut MySqlConnection, control: &Control) -> Result<()> {
        if self.post_flush_progress() && self.catalog.is_some() {
            self.catalog_check = CatalogCheck::PostFlush {
                check_catalog: true,
            };
        }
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
        let count = self.execute_dml(tx, control, pd).await?;
        if !control.native_sql() && self.children.is_none() && control.syncpoint.due(self.end) {
            let catalog = self.catalog.context("missing syncpoint catalog")?;
            crate::catalog::progress(tx, self.feed, catalog, self.end).await?;
            control
                .syncpoint
                .record_after_dml(tx, self.feed, self.end)
                .await?;
        }
        Ok(count)
    }
}

impl Rows<'_> {
    async fn execute_dml(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut Control,
        pd: &mut Pd,
    ) -> Result<u64> {
        let started = Instant::now();
        let validate_span = validate_span_in_transaction(self.tables, self.end, control);
        if validate_span {
            // Even fully filtered batches must satisfy recovery. Recheck on
            // every retry and never carry validation across a commit.
            if let Some(pool) = control.sql_transport.pool() {
                pool.validate_span(tx, self.tables[0]).await?;
            } else {
                self.validate_recovery(tx, control).await?;
            }
        }
        let validated = started.elapsed();
        let count = crate::sql_compaction::stream_range(
            tx,
            self.tables,
            self.jobs,
            self.pipeline,
            self.checkpoint,
            self.end,
            control,
            pd,
            validate_span.then(|| self.tables[0].id),
        )
        .await?;
        let streamed = started.elapsed();
        control.sql_transport.flush(tx).await?;
        log::debug!(
            "SQL DML timing feed={} end={} rows={count} validate_us={} stream_us={} flush_us={}",
            self.feed,
            self.end,
            validated.as_micros(),
            (streamed - validated).as_micros(),
            (started.elapsed() - streamed).as_micros()
        );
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
pub(crate) static RANGE_SIZE_SCANS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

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

#[cfg(test)]
mod pinned_mysql_writer_live_tests {
    //! Native decoded chunk inputs through the real transaction and row executor.
    //! This is a controlled Batch adapter, not a TiKV subscription or KV fixture.
    use super::*;
    use crate::{
        codec::Table,
        sql_batch::{Kind, Row},
        sql_compaction::{self, Change, Event},
    };
    use serde_json::{json, Value};
    use sqlx::{Executor, Row as _};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn raw_bytes(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        (0..text.len())
            .step_by(2)
            .map(|offset| u8::from_str_radix(&text[offset..offset + 2], 16).unwrap())
            .collect()
    }

    fn events(input: &Value, table: &Table) -> Vec<Event> {
        input["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|input| {
                let value = &input["value"];
                assert_eq!(value["physical_chunk_rows_are_source_input_not_KV"], true);
                let types = value["row_types"]["items"].as_array().unwrap();
                let rows = value["physical_chunk_rows"].as_array().unwrap();
                assert_eq!(rows.len(), types.len());
                let info = &value["table_info"];
                let columns = info["table_info"]["cols"].as_array().unwrap();
                let metadata = Table::from_value(
                    &info["table_info"],
                    info["schema"].as_str().unwrap(),
                    info["table"].as_str().unwrap(),
                )
                .unwrap();
                assert_eq!(table.fingerprint, metadata.fingerprint);
                Event {
                    commit: value["event"]["commit_ts"].as_u64().unwrap(),
                    replicating: value["event"]["replicating_ts"].as_u64().unwrap(),
                    rows: rows
                        .iter()
                        .zip(types)
                        .map(|(row, kind)| {
                            assert_eq!(kind["value"], 1, "native generateBatchSQL input kind");
                            let row = row.as_array().unwrap();
                            let values = table
                                .columns
                                .iter()
                                .map(|column| {
                                    let position = columns
                                        .iter()
                                        .position(|raw| raw["id"] == column.id)
                                        .unwrap();
                                    let raw = &row[position];
                                    assert_eq!(raw["column_index"], position);
                                    if raw["is_null"] == true {
                                        return "NULL".to_owned();
                                    }
                                    let bytes = raw_bytes(raw["raw_hex"].as_str().unwrap());
                                    match column.tp {
                                        3 | 8 => i64::from_le_bytes(bytes.try_into().unwrap())
                                            .to_string(),
                                        15 | 253 | 254 => crate::codec::hex_literal(&bytes),
                                        other => panic!("unexpected native chunk type {other}"),
                                    }
                                })
                                .collect::<Vec<_>>();
                            Change {
                                kind: Kind::Insert,
                                before: Vec::new(),
                                after: table
                                    .compaction_key(&table.key_literals(&values).unwrap())
                                    .unwrap(),
                                row: Row {
                                    keys: Vec::new(),
                                    values,
                                    audit: None,
                                },
                            }
                        })
                        .collect(),
                }
            })
            .collect()
    }

    struct NativeBatch {
        input: Value,
        feed: String,
        end: u64,
        attempts: usize,
    }
    #[async_trait::async_trait]
    impl Batch for NativeBatch {
        async fn has_dml(
            &mut self,
            _: &mut MySqlConnection,
            _: &mut Control,
            _: &mut Pd,
        ) -> Result<bool> {
            Ok(self.input["items"]
                .as_array()
                .is_some_and(|events| !events.is_empty()))
        }
        async fn execute(
            &mut self,
            down: &mut MySqlConnection,
            control: &mut Control,
            _: &mut Pd,
        ) -> Result<u64> {
            self.attempts += 1;
            let input = self.input["items"].as_array().cloned().unwrap_or_default();
            let mut count = 0;
            if let Some(first) = input.first() {
                let info = &first["value"]["table_info"];
                let table = Table::from_value(
                    &info["table_info"],
                    info["schema"].as_str().unwrap(),
                    info["table"].as_str().unwrap(),
                )?;
                let decoded = events(&self.input, &table);
                count = decoded.iter().map(|event| event.rows.len() as u64).sum();
                control.synced_ts = decoded.iter().map(|event| event.commit).max().unwrap_or(0);
                let size = input
                    .iter()
                    .map(|event| {
                        event["value"]["event"]["approximate_size"]
                            .as_u64()
                            .unwrap()
                    })
                    .sum();
                control
                    .sql_transport
                    .begin_range(size, control.sorter.memory_quota_bytes);
                let spec = control.sql_batch.clone();
                let prepared = sql_compaction::prepare(
                    decoded,
                    &table,
                    &spec,
                    control.safe_mode,
                    control.sql_writer.safe(false, 0, 0),
                    None,
                )?;
                for batch in prepared {
                    sql_compaction::execute_prepared(
                        down,
                        &table,
                        batch,
                        &spec,
                        control.sql_tidb.unwrap(),
                        control,
                    )
                    .await?;
                }
                control.sql_transport.flush(down).await?;
            }
            // The Rust owner publishes its progress atomically with user rows.
            // This bookkeeping has no counterpart in the upstream Flush input API.
            sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=? WHERE feed=?")
                .bind(self.end)
                .bind(&self.feed)
                .execute(down)
                .await?;
            Ok(count)
        }
    }
    fn projected_argument(arg: &Value) -> Value {
        json!({"go_type":arg["go_type"],"value":arg["value"]})
    }
    fn native_commands(native: &Value, call: &Value) -> Vec<Value> {
        native["records"].as_array().unwrap().iter().filter(|record|record["test"]==call["test"] && record["kind"]=="sqlmock_driver_begin"
        && record["sequence"].as_u64().unwrap()<call["sequence"].as_u64().unwrap() && record["data"]["operation"]=="ExecContext")
        .filter_map(|record| {
            let args=&record["data"]["arguments"]["items"];
            let query=args[1]["value"].as_str().unwrap();
            let sql=query.strip_prefix("BEGIN;")?.strip_suffix(";COMMIT;")?;
            Some(json!({"sql":sql,"arguments":args[2]["items"].as_array().unwrap().iter().map(|arg|projected_argument(&arg["value"]["value"])).collect::<Vec<_>>()}))
        }).collect()
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_DML_TARGET, ADMIN, PD, CONTROL and WIRE"]
    async fn original_flush_dml_native_chunks_use_real_transactions_and_duplicate_retry(
    ) -> Result<()> {
        let target = std::env::var("MYSQL_WRITER_DML_TARGET")?;
        let admin_uri = std::env::var("MYSQL_WRITER_DML_ADMIN")?;
        let arm = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DML_CONTROL")?);
        let mut pd = Pd::connect(&std::env::var("MYSQL_WRITER_DML_PD")?).await?;
        let mut admin = crate::sql_sink::connect(&admin_uri).await?;
        crate::worker::metadata(&mut admin).await?;
        crate::sql_transport::native_writer_observer::initialize();
        let native = fixture();
        let mut observations = Vec::new();
        for call in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_Writer.Flush")
        {
            let before = &call["data"]["arguments"]["items"][0]["value"];
            let cfg = &before["config"]["exported"];
            let input = &call["data"]["arguments"]["items"][1];
            let raw_events = input["items"].as_array().cloned().unwrap_or_default();
            let mut expected_rows = Vec::new();
            if let Some(first) = raw_events.first() {
                let info = &first["value"]["table_info"];
                let table = Table::from_value(
                    &info["table_info"],
                    info["schema"].as_str().unwrap(),
                    info["table"].as_str().unwrap(),
                )?;
                admin
                    .execute(
                        format!(
                            "CREATE DATABASE IF NOT EXISTS {}",
                            crate::codec::quote(&table.db)
                        )
                        .as_str(),
                    )
                    .await?;
                admin
                    .execute(format!("DROP TABLE IF EXISTS {}", table.qualified).as_str())
                    .await?;
                admin.execute(table.create_sql(0)?.as_str()).await?;
                for event in &raw_events {
                    for row in event["value"]["physical_chunk_rows"].as_array().unwrap() {
                        let row = row.as_array().unwrap();
                        let id = i64::from_le_bytes(
                            raw_bytes(row[0]["raw_hex"].as_str().unwrap())
                                .try_into()
                                .unwrap(),
                        );
                        let value =
                            String::from_utf8(raw_bytes(row[1]["raw_hex"].as_str().unwrap()))?;
                        expected_rows.push((id, value));
                    }
                }
            }
            let mut uri = reqwest::Url::parse(&target)?;
            for (key, field) in [
                ("cache-prep-stmts", "CachePrepStmts"),
                ("multi-stmt-enable", "MultiStmtEnable"),
            ] {
                uri.query_pairs_mut()
                    .append_pair(key, if cfg[field] == true { "true" } else { "false" });
            }
            uri.query_pairs_mut().append_pair(
                "worker-count",
                &cfg["WorkerCount"].as_u64().unwrap().to_string(),
            );
            let mut down = crate::sql_sink::connect(uri.as_str()).await?;
            let feed = format!("native-writer-{}", uuid::Uuid::new_v4().simple());
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
                .bind(&feed)
                .execute(&mut down)
                .await?;
            let end = raw_events
                .iter()
                .map(|event| event["value"]["event"]["commit_ts"].as_u64().unwrap())
                .max()
                .unwrap_or(1);
            let (_stop, mut control) = Control::new(String::new());
            control.downstream = uri.to_string();
            control.safe_mode = cfg["SafeMode"].as_bool().unwrap();
            control.sql_tidb = Some(cfg["IsTiDB"].as_bool().unwrap());
            control.sql_batch = crate::sql_batch::Spec {
                enabled: cfg["BatchDMLEnable"].as_bool().unwrap(),
                max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
                ..Default::default()
            };
            control.sql_transport.configure(
                crate::sql_transport::Spec::parse(uri.as_str())?,
                uri.as_str(),
            );
            let expected = native_commands(&native, call);
            let duplicate = call["root"] == "TestMysqlWriter_FlushDML_DuplicateEntryRetry";
            if duplicate {
                let failure = native["records"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|row| {
                        row["test"] == call["test"]
                            && row["kind"] == "sqlmock_driver_end"
                            && row["data"]["operation"] == "ExecContext"
                            && row["data"]["returns"]["items"][1]["go_type"] != "<nil>"
                    })
                    .unwrap();
                let message = failure["data"]["returns"]["items"][1]["value"]
                    .as_str()
                    .unwrap();
                // The upstream fixture raises a plain formatted error, not a typed
                // MySQLError. Use a non-1062 wire number and preserve that text.
                std::fs::write(&arm,json!({"mode":"ddl_ts_errors","errors":[{"match":"INSERT INTO `test`.`t`","code":9997,"message":message}]}).to_string())?;
            }
            let mut batch = NativeBatch {
                input: input.clone(),
                feed: feed.clone(),
                end,
                attempts: 0,
            };
            crate::sql_transport::native_writer_observer::begin();
            let result = transact(
                &mut down,
                &mut batch,
                Session {
                    feed: &feed,
                    checkpoint: 0,
                    end: Some(end),
                    child_hash: None,
                },
                &mut control,
                &mut pd,
            )
            .await;
            let actual = crate::sql_transport::native_writer_observer::finish();
            assert!(result.is_ok(), "{}: {result:?}", call["root"]);
            assert_eq!(actual.len(), expected.len(), "{}", call["root"]);
            for (actual, expected) in actual.iter().zip(&expected) {
                assert_eq!(actual["sql"], expected["sql"]);
                assert_eq!(actual["arguments"], expected["arguments"]);
            }
            assert_eq!(
                control.sql_writer.error_safe,
                call["data"]["after"]["value"]["error_caused_safe_mode"]
                    .as_bool()
                    .unwrap()
            );
            assert_eq!(batch.attempts, if duplicate { 2 } else { 1 });
            if duplicate {
                let remaining: Value = serde_json::from_slice(&std::fs::read(&arm)?)?;
                assert_eq!(remaining["errors"], json!([]));
                std::fs::remove_file(&arm)?;
            }
            expected_rows.sort();
            let mut rows = Vec::new();
            if !raw_events.is_empty() {
                for row in sqlx::query("SELECT id,name FROM test.t ORDER BY id")
                    .fetch_all(&mut admin)
                    .await?
                {
                    rows.push((
                        row.try_get::<i64, _>(0)?,
                        String::from_utf8(row.try_get::<Vec<u8>, _>(1)?)?,
                    ));
                }
                assert_eq!(rows, expected_rows);
            }
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut down)
                    .await?;
            assert_eq!(checkpoint, end);
            observations.push(json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],"actual_commands":actual,"expected_commands":expected,"rows":rows,"attempts":batch.attempts,"safe":control.sql_writer.error_safe,"owner_checkpoint":checkpoint,"decoded_chunk_input_not_KV":true}));
            control.sql_transport.close(&mut down).await?;
            down.close().await?;
        }
        assert_eq!(observations.len(), 5);
        admin.close().await?;
        println!("MYSQL_WRITER_NATIVE_FLUSH {}", json!(observations));
        Ok(())
    }

    mod async_ddl_tests {
        //! Original sink inputs through owned async execution on real TiDB/TiKV.
        //! Prepared downstream rows keep the real backfill observable; source inputs
        //! and decoded chunk bytes remain unchanged and are not claimed as TiKV input.
        use super::*;
        use crate::ddl::Ddl;
        use std::{path::Path, time::Duration};

        fn trace(path: &Path) -> Result<Vec<Value>> {
            std::fs::read(path)?
                .split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| Ok(serde_json::from_slice(line)?))
                .collect()
        }
        fn body(call: &Value) -> &Value {
            &call["data"]["arguments"]["items"][1]["value"]
        }
        fn blocked(call: &Value) -> Vec<(String, String)> {
            body(call)["event"]["blocked_table_names"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|name| {
                    (
                        name["SchemaName"].as_str().unwrap().into(),
                        name["TableName"].as_str().unwrap().into(),
                    )
                })
                .collect()
        }
        fn inject_cancelled_probe(path: &Path, message: &str) -> Result<()> {
            std::fs::write(path, json!({"mode":"ddl_ts_errors","errors":[{"match":"JOB_TYPE LIKE 'add index%'","code":1317,"message":message}]}).to_string())?;
            Ok(())
        }
        fn cancelled_probe_consumed(path: &Path) -> Result<()> {
            let state: Value = serde_json::from_slice(&std::fs::read(path)?)?;
            assert_eq!(state["errors"], json!([]));
            std::fs::remove_file(path)?;
            Ok(())
        }
        async fn native_state(down: &mut MySqlConnection, id: u64) -> Result<String> {
            Ok(sqlx::query_scalar(
                "SELECT CAST(STATE AS CHAR) FROM information_schema.ddl_jobs WHERE JOB_ID=?",
            )
            .bind(id)
            .fetch_one(down)
            .await?)
        }
        async fn mark_pre(
            control: &mut Control,
            feed: &str,
            call: &Value,
        ) -> Result<Option<crate::ddl_ts::Pending>> {
            crate::ddl_ts::pre_original_mysql_writer_event(control, feed, call).await
        }
        async fn mark_post(
            control: &mut Control,
            feed: &str,
            call: &Value,
            pending: Option<crate::ddl_ts::Pending>,
        ) -> Result<()> {
            crate::ddl_ts::post(
                control,
                feed,
                body(call)["event"]["finished_ts"].as_u64().unwrap(),
                pending,
            )
            .await
        }
        async fn raw_ddl(
            down: &mut MySqlConnection,
            control: &mut Control,
            feed: &str,
            call: &Value,
        ) -> Result<()> {
            control.authority.as_ref().unwrap().check().await?;
            let pending = mark_pre(control, feed, call).await?;
            crate::redo::execute_mysql_writer_native_event(
                down,
                body(call),
                &uuid::Uuid::new_v4().to_string(),
            )
            .await?;
            mark_post(control, feed, call, pending).await
        }

        #[tokio::test]
        #[ignore = "requires owned real TiDB/TiKV MYSQL_WRITER_ASYNC_TARGET, ADMIN, PD, CONTROL and WIRE"]
        async fn original_async_ddl_accepts_real_running_index_and_keeps_native_event_order(
        ) -> Result<()> {
            let target = std::env::var("MYSQL_WRITER_ASYNC_TARGET")?;
            let admin_uri = std::env::var("MYSQL_WRITER_ASYNC_ADMIN")?;
            let pd_uri = std::env::var("MYSQL_WRITER_ASYNC_PD")?;
            let arm = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_ASYNC_CONTROL")?);
            let wire = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_ASYNC_WIRE")?);
            let native = fixture();
            let records = native["records"].as_array().unwrap();
            let root_name = "TestMysqlWriter_AsyncDDL";
            let calls = records
                .iter()
                .filter(|row| {
                    row["root"] == root_name
                        && (row["kind"] == "operation_Writer.FlushDDLEvent"
                            || row["kind"] == "operation_Writer.Flush")
                })
                .collect::<Vec<_>>();
            assert_eq!(calls.len(), 5);
            assert_eq!(
                calls
                    .iter()
                    .map(|call| call["sequence"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                vec![69, 125, 131, 180, 229]
            );
            let dml_input = &calls[2]["data"]["arguments"]["items"][1];
            let info = &dml_input["items"][0]["value"]["table_info"];
            let context = Table::from_value(
                &info["table_info"],
                info["schema"].as_str().unwrap(),
                info["table"].as_str().unwrap(),
            )?;
            let mut job = json!({"type":body(calls[1])["event"]["type"],"query":body(calls[1])["event"]["query"],"schema_name":body(calls[1])["event"]["schema_name"],"table_name":body(calls[1])["event"]["table_name"],"sql_mode":0,"binlog":{"TableInfo":info["table_info"]}});
            let index = Ddl {
                ts: body(calls[1])["event"]["finished_ts"].as_u64().unwrap(),
                job: job.take(),
                target_job: None,
                table: context.clone(),
                query: body(calls[1])["event"]["query"].as_str().unwrap().into(),
                sql_mode: 0,
                renamed_from: None,
            };
            assert!(calls
                .iter()
                .filter(|call| call["kind"] == "operation_Writer.FlushDDLEvent")
                .all(|call| body(call)["table_info"].is_null()));
            let cancelled_queries = records
                .iter()
                .filter(|row| {
                    row["root"] == root_name
                        && row["kind"] == "sqlmock_driver_end"
                        && row["data"]["operation"] == "QueryContext"
                        && row["data"]["returns"]["items"][1]["value"]
                            == "canceling query due to user request"
                })
                .collect::<Vec<_>>();
            assert_eq!(cancelled_queries.len(), 2);
            let cancelled_message = cancelled_queries[0]["data"]["returns"]["items"][1]["value"]
                .as_str()
                .unwrap();
            let original_error = records
                .iter()
                .find(|row| {
                    row["root"] == root_name
                        && row["kind"] == "sqlmock_driver_end"
                        && row["data"]["operation"] == "ExecContext"
                        && row["data"]["returns"]["items"][1]["value"] == "invalid connection"
                })
                .unwrap();
            let mut admin = crate::sql_sink::connect(&admin_uri).await?;
            crate::worker::metadata(&mut admin).await?;
            let previous_speed: u64 = sqlx::query_scalar(
                "SELECT CAST(@@global.tidb_ddl_reorg_max_write_speed AS UNSIGNED)",
            )
            .fetch_one(&mut admin)
            .await?;
            admin
                .execute("SET GLOBAL tidb_ddl_reorg_max_write_speed=4096")
                .await?;
            let (failed, _) = tokio::sync::watch::channel(false);
            let mut presence =
                crate::presence::Presence::register(&pd_uri, "default", "127.0.0.1:1", failed)
                    .await?;
            assert!(presence.try_lead().await?);
            let authority = presence.authority()?;
            crate::sql_transport::native_writer_observer::initialize();
            let token = &uuid::Uuid::new_v4().simple().to_string()[..12];
            let mut cases = Vec::new();
            let selected_case = std::env::var("MYSQL_WRITER_ASYNC_CASE").ok();
            for (case_index, disconnect) in [false, true].into_iter().enumerate() {
                let case_name = if disconnect {
                    "submission_disconnected"
                } else {
                    "observed_running"
                };
                if selected_case
                    .as_ref()
                    .is_some_and(|selected| selected != case_name)
                {
                    continue;
                }
                let mut pd = Pd::connect(&pd_uri).await?;
                let feed = format!("{}:managed:{token}:async{case_index}", pd.cluster_id);
                let parent = authority
                    .assign(
                        &feed,
                        b"native-async-writer".to_vec(),
                        &authority.capture_id,
                    )
                    .await?;
                admin.execute("CREATE DATABASE IF NOT EXISTS test").await?;
                admin.execute("DROP TABLE IF EXISTS test.t").await?;
                admin.execute("DROP TABLE IF EXISTS test.t1").await?;
                admin
                    .execute("DROP TABLE IF EXISTS tidb_cdc.ddl_ts_v1")
                    .await?;
                let cfg = &calls[2]["data"]["arguments"]["items"][0]["value"]["config"]["exported"];
                let mut uri = reqwest::Url::parse(&target)?;
                uri.query_pairs_mut()
                    .append_pair(
                        "worker-count",
                        &cfg["WorkerCount"].as_u64().unwrap().to_string(),
                    )
                    .append_pair(
                        "cache-prep-stmts",
                        if cfg["CachePrepStmts"] == true {
                            "true"
                        } else {
                            "false"
                        },
                    )
                    .append_pair(
                        "multi-stmt-enable",
                        if cfg["MultiStmtEnable"] == true {
                            "true"
                        } else {
                            "false"
                        },
                    );
                let mut down = crate::sql_sink::connect(uri.as_str()).await?;
                sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,0,'{}')")
                    .bind(&feed)
                    .execute(&mut down)
                    .await?;
                // This is a sink-input fixture; it does not pretend the target PD is a
                // distinct source cluster or bypass an end-to-end source admission.
                crate::sql_session::claim(&mut down, Some(&parent), &feed, None).await?;
                let (_stop, mut control) = Control::new(String::new());
                control.authority = Some(parent.clone());
                control.downstream = uri.to_string();
                control.sql_tidb = Some(true);
                control.safe_mode = cfg["SafeMode"].as_bool().unwrap();
                control.sql_batch = crate::sql_batch::Spec {
                    enabled: cfg["BatchDMLEnable"].as_bool().unwrap(),
                    max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
                    ..Default::default()
                };
                control.sql_transport.configure(
                    crate::sql_transport::Spec::parse(uri.as_str())?,
                    uri.as_str(),
                );
                let first_trace = trace(&wire)?.len();
                let mut observations = Vec::new();
                raw_ddl(&mut down, &mut control, &feed, calls[0]).await?;
                observations.push(json!({"sequence":calls[0]["sequence"],"kind":calls[0]["kind"],"query":body(calls[0])["event"]["query"],"returned_error":false}));
                // Disjoint target-only preparation keeps a real native backfill live.
                for batch in 0..4 {
                    let values = (0..250)
                        .map(|row| format!("({},REPEAT('x',32))", 10000 + batch * 250 + row))
                        .collect::<Vec<_>>()
                        .join(",");
                    admin
                        .execute(format!("INSERT INTO test.t(id,name) VALUES {values}").as_str())
                        .await?;
                }
                inject_cancelled_probe(&arm, cancelled_message)?;
                crate::ddl_job::refresh(
                    &mut down,
                    &feed,
                    index.ts,
                    Some(&blocked(calls[1])),
                    &[&context],
                    &control,
                )
                .await?;
                cancelled_probe_consumed(&arm)?;
                let pending = mark_pre(&mut control, &feed, calls[1]).await?;
                let started = std::time::Instant::now();
                let mut disconnect_proof = Value::Null;
                if disconnect {
                    let (entered, resume) = crate::ddl_job::replay_tests::pause_missing(&feed);
                    std::fs::write(&arm,json!({"mode":"gated_disconnect_after_forward","match":index.query,"commands":[3],"once":true,"release":false}).to_string())?;
                    let trigger = async {
                        tokio::time::timeout(Duration::from_secs(10), entered).await??;
                        let mut configured: Value = serde_json::from_slice(&std::fs::read(&arm)?)?;
                        configured["release"] = true.into();
                        std::fs::write(&arm, configured.to_string())?;
                        for _ in 0..500 {
                            if trace(&wire)?
                                .iter()
                                .skip(first_trace)
                                .any(|row| row["kind"] == "submission_client_disconnected")
                            {
                                let resumed = resume.send(()).is_ok();
                                return Ok::<Value, anyhow::Error>(
                                    json!({"real_running_job_observed_before_disconnect":true,"proxy_disconnect_completed":true,"observer_resume_receiver_present":resumed}),
                                );
                            }
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        anyhow::bail!("submission disconnect was not observed")
                    };
                    let (result, proof) = tokio::join!(
                        index.execute_controlled(&mut down, &feed, false, &mut control, &mut pd),
                        trigger
                    );
                    assert!(result?);
                    disconnect_proof = proof?;
                    assert!(!arm.exists());
                } else {
                    assert!(
                        index
                            .execute_controlled(&mut down, &feed, false, &mut control, &mut pd)
                            .await?
                    );
                }
                let accepted_ms = started.elapsed().as_millis();
                let (job_id, done, floor, session_id): (u64, bool, u64, u64) = sqlx::query_as(
            "SELECT job_id,done,job_floor,session_id FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?",
        )
        .bind(&feed)
        .bind(index.ts)
        .fetch_one(&mut admin)
        .await?;
                assert!(job_id > floor && !done);
                let state = native_state(&mut admin, job_id).await?;
                assert_eq!(state, "running");
                crate::ddl_job::validate(&mut down, &feed, &context).await?;
                mark_post(&mut control, &feed, calls[1], pending).await?;
                observations.push(json!({"sequence":calls[1]["sequence"],"kind":calls[1]["kind"],"query":index.query,"returned_error":false,"job_id":job_id,"job_floor":floor,"native_state":"running","done":done,"accepted_ms":accepted_ms,"submission_session_id":session_id,"disconnect_proof":disconnect_proof}));
                crate::ddl_job::refresh(&mut down, &feed, u64::MAX, None, &[&context], &control)
                    .await?;
                let mut batch = NativeBatch {
                    input: dml_input.clone(),
                    feed: feed.clone(),
                    end: 3,
                    attempts: 0,
                };
                crate::sql_transport::native_writer_observer::begin();
                let result = transact(
                    &mut down,
                    &mut batch,
                    Session {
                        feed: &feed,
                        checkpoint: 0,
                        end: Some(3),
                        child_hash: None,
                    },
                    &mut control,
                    &mut pd,
                )
                .await;
                let actual = crate::sql_transport::native_writer_observer::finish();
                assert_eq!(result?, 1);
                let expected = native_commands(&native, calls[2]);
                assert_eq!(actual.len(), expected.len());
                for (actual, expected) in actual.iter().zip(&expected) {
                    assert_eq!(actual["sql"], expected["sql"]);
                    assert_eq!(actual["arguments"], expected["arguments"]);
                }
                let state = native_state(&mut admin, job_id).await?;
                assert_eq!(state, "running");
                let row: (i64, Vec<u8>) = sqlx::query_as("SELECT id,name FROM test.t WHERE id=3")
                    .fetch_one(&mut admin)
                    .await?;
                assert_eq!(row, (3, b"test3".to_vec()));
                observations.push(json!({"sequence":calls[2]["sequence"],"kind":calls[2]["kind"],"returned_error":false,"actual_commands":actual,"native_state":"running","attempts":batch.attempts,"rows":1,"decoded_chunk_input_not_KV":true}));
                crate::ddl_job::refresh(
                    &mut down,
                    &feed,
                    2,
                    Some(&blocked(calls[3])),
                    &[&context],
                    &control,
                )
                .await?;
                raw_ddl(&mut down, &mut control, &feed, calls[3]).await?;
                let state = native_state(&mut admin, job_id).await?;
                assert_eq!(state, "running");
                observations.push(json!({"sequence":calls[3]["sequence"],"kind":calls[3]["kind"],"query":body(calls[3])["event"]["query"],"returned_error":false,"native_state":"running"}));
                inject_cancelled_probe(&arm, cancelled_message)?;
                let dependency = blocked(calls[4]);
                let dependency_tables = [&context];
                let mut waiting = Box::pin(crate::ddl_job::refresh(
                    &mut down,
                    &feed,
                    3,
                    Some(&dependency),
                    &dependency_tables,
                    &control,
                ));
                assert!(
                    tokio::time::timeout(Duration::from_millis(200), &mut waiting)
                        .await
                        .is_err()
                );
                let blocked_state = native_state(&mut admin, job_id).await?;
                assert_eq!(blocked_state, "running");
                tokio::time::timeout(Duration::from_secs(60), waiting).await??;
                cancelled_probe_consumed(&arm)?;
                let done: bool =
                    sqlx::query_scalar("SELECT done FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                        .bind(&feed)
                        .bind(index.ts)
                        .fetch_one(&mut admin)
                        .await?;
                assert!(done);
                raw_ddl(&mut down, &mut control, &feed, calls[4]).await?;
                let columns = sqlx::query("SHOW COLUMNS FROM test.t")
                    .fetch_all(&mut admin)
                    .await?
                    .iter()
                    .map(|row| Ok(String::from_utf8(row.try_get::<Vec<u8>, _>("Field")?)?))
                    .collect::<Result<Vec<String>>>()?;
                assert_eq!(columns, vec!["id", "name", "age"]);
                observations.push(json!({"sequence":calls[4]["sequence"],"kind":calls[4]["kind"],"query":body(calls[4])["event"]["query"],"returned_error":false,"wait_observed":true,"state_while_blocked":blocked_state,"job_done_before_DDL":true,"columns":columns}));
                let row_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM test.t")
                    .fetch_one(&mut admin)
                    .await?;
                assert_eq!(row_count, 1001);
                let jobs:i64=sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.ddl_jobs WHERE JOB_ID>? AND DB_NAME='test' AND TABLE_NAME='t' AND JOB_TYPE LIKE 'add index%'").bind(floor).fetch_one(&mut admin).await?;
                assert_eq!(jobs, 1);
                let checkpoint: u64 =
                    sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                        .bind(&feed)
                        .fetch_one(&mut admin)
                        .await?;
                assert_eq!(checkpoint, 3);
                let commands = trace(&wire)?
                    .into_iter()
                    .skip(first_trace)
                    .filter(|row| row["kind"] == "request" && row["command"] == 3)
                    .map(|row| row["sql"].clone())
                    .collect::<Vec<_>>();
                let submitted = commands
                    .iter()
                    .filter(|sql| {
                        sql.as_str()
                            .unwrap()
                            .split_once("*/")
                            .map_or(sql.as_str().unwrap(), |(_, body)| body.trim_start())
                            == index.query
                    })
                    .count();
                assert_eq!(submitted, 1);
                crate::sql_session::release(&mut down, &feed).await?;
                control.sql_control.take().unwrap().close().await?;
                let proof = json!({"case":case_name,"observations":observations,"cancelled_preprobes_retried":2,"prepared_downstream_rows":1000,"prepared_rows_are_not_source_events":true,"total_rows":row_count,"native_index_jobs":jobs,"index_submissions":submitted,"checkpoint":checkpoint,"commands":commands,"source_metadata_context_sequence":calls[2]["sequence"],"source_metadata_context_table_id":context.id,"missing_DDL_metadata_not_replaced":true});
                println!("MYSQL_WRITER_NATIVE_ASYNC_CASE {proof}");
                cases.push(proof);
            }
            assert!(!cases.is_empty());
            admin
                .execute(
                    format!("SET GLOBAL tidb_ddl_reorg_max_write_speed={previous_speed}").as_str(),
                )
                .await?;
            presence.close().await;
            println!(
                "MYSQL_WRITER_NATIVE_ASYNC_DDL {}",
                json!({"completed":true,"root":root_name,"cases":cases,"original_connection_error":original_error["data"]["returns"]["items"][1],"original_cancelled_preprobes":cancelled_queries.iter().map(|row|row["data"]["returns"]["items"][1].clone()).collect::<Vec<_>>(),"real_running_jobs_not_timer_acceptance":true,"source_inputs_are_decoded_events_not_KV":true})
            );
            Ok(())
        }
    }
}

#[cfg(test)]
mod writer_tests {
    use super::*;
    use serde_json::Value;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn state(row: &Value) -> &Value {
        &row["data"]["arguments"]["items"][0]["value"]
    }
    fn duration(state: &Value) -> Duration {
        Duration::from_nanos(
            state["error_caused_safe_mode_duration_ns"]
                .as_u64()
                .unwrap(),
        )
    }

    #[test]
    fn original_duplicate_entry_errors_enter_safe_mode_without_extending_an_active_window() {
        let native = fixture();
        let rows: Vec<_> = native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "operation_Writer.checkIsDuplicateEntryError")
            .collect();
        assert_eq!(rows.len(), 4);
        let feed = "native-writer";
        let mut writer = Writer::default();
        assert_eq!(writer.error_safe_duration, Duration::from_secs(5));
        let mut accepted = 0;
        for row in rows {
            let before = state(row);
            assert!(!before["error_caused_safe_mode"].as_bool().unwrap());
            // The upstream root directly clears its mode flag between inputs. An inactive
            // Rust window has no timestamp entry; an old inactive timestamp has
            // no effect on the next transition.
            writer.error_safe = false;
            writer.windows.0.lock().unwrap().remove(feed);
            writer.error_safe_duration = duration(before);
            let input = &row["data"]["arguments"]["items"][1];
            let error = if input["go_type"] == "<nil>" {
                None
            } else {
                let error = anyhow::anyhow!(input["value"].as_str().unwrap().to_owned());
                Some(
                    if input["go_type"].as_str().unwrap().contains("withStack") {
                        error.context("writer DML transaction")
                    } else {
                        error
                    },
                )
            };
            let started = Instant::now();
            let actual = writer.observe_duplicate(feed, error.as_ref());
            let finished = Instant::now();
            assert_eq!(
                actual,
                row["data"]["returns"]["items"][0]["value"]
                    .as_bool()
                    .unwrap()
            );
            assert_eq!(
                writer.error_safe,
                row["data"]["after"]["value"]["error_caused_safe_mode"]
                    .as_bool()
                    .unwrap()
            );
            assert_eq!(writer.safe(false, 9, 9), writer.error_safe);
            if actual {
                accepted += 1;
                let stamp = writer.windows.0.lock().unwrap()[feed];
                // TiCDC compares LastErrorTime with the time immediately before the
                // operation. Compare each runtime's own clock, not absolute dates.
                assert!(stamp >= started && stamp <= finished);
                assert!(writer.observe_duplicate(feed, error.as_ref()));
                assert_eq!(writer.windows.0.lock().unwrap()[feed], stamp);
            } else {
                assert!(!writer.windows.0.lock().unwrap().contains_key(feed));
            }
        }
        assert_eq!(accepted, 2);
    }

    #[test]
    fn original_safe_mode_expiry_preserves_the_configured_duration_and_strict_boundary() {
        let native = fixture();
        let rows: Vec<_> = native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "operation_Writer.updateIsInErrorCausedSafeMode")
            .collect();
        assert_eq!(rows.len(), 4);
        let feed = "native-writer";
        let mut writer = Writer::default();
        let mut outcomes = Vec::new();
        for row in rows {
            let before = state(row);
            writer.error_safe = before["error_caused_safe_mode"].as_bool().unwrap();
            writer.error_safe_duration = duration(before);
            let now = Instant::now();
            let mut windows = writer.windows.0.lock().unwrap();
            windows.remove(feed);
            if writer.error_safe {
                let call_ns: i128 = row["data"]["started_at"]["unix_nano"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                let last_ns: i128 = before["last_error_caused_safe_mode_time"]["unix_nano"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                let elapsed =
                    Duration::from_nanos(u64::try_from((call_ns - last_ns).max(0)).unwrap());
                windows.insert(feed.into(), now.checked_sub(elapsed).unwrap());
            }
            drop(windows);
            writer.begin(feed);
            let expected = row["data"]["after"]["value"]["error_caused_safe_mode"]
                .as_bool()
                .unwrap();
            assert_eq!(writer.error_safe, expected);
            assert_eq!(writer.safe(false, 10, 10), expected);
            outcomes.push(expected);
        }
        assert_eq!(outcomes, [false, true, false, false]);
        // Supplemental exact boundary for the same > comparison in the native
        // source; this does not create another original root.
        let windows = Windows::default();
        let base = Instant::now();
        let duration = Duration::from_secs(10);
        windows.enter_for(feed, base, duration);
        windows.enter_for(feed, base + Duration::from_secs(4), duration);
        assert!(windows.active_for(feed, base + duration, duration));
        assert!(!windows.active_for(feed, base + duration + Duration::from_nanos(1), duration));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_single_native_recovery_target_can_share_the_dml_check() {
        let (_stop, mut control) = Control::new(String::new());
        let mut table = Table::absent("test", "t");
        table.id = 8;
        table.physical = vec![9, 10];
        let eligible = |control: &Control| validate_span_in_transaction(&[&table], 42, control);
        control.allow_missing_targets = true;
        control.target_validation_table = Some(table.id);
        control.recovery.positions.insert(9, Default::default());
        assert!(!eligible(&control));
        control.sql_progress = Some(
            serde_json::from_value(serde_json::json!({
                "identity":"test", "name":"native"
            }))
            .unwrap(),
        );
        assert!(eligible(&control));
        assert!(!validate_span_in_transaction(
            &[&table, &table],
            42,
            &control
        ));
        control.recovery.positions.insert(0, Default::default());
        assert!(!eligible(&control));
        control.recovery.positions.remove(&0);
        control.recovery.positions.entry(10).or_default().ts = 43;
        assert!(!eligible(&control));
        control.recovery.positions.remove(&10);
        control.deferred_tables.insert(table.qualified.clone());
        assert!(!eligible(&control));
        control.deferred_tables.clear();
        // Native handoff retains the override until the checkpoint advances.
        control.checkpoint_override = true;
        assert!(eligible(&control));
        control.allow_missing_targets = false;
        assert!(eligible(&control));
        control.checkpoint_override = false;
        assert!(!eligible(&control));
        control.allow_missing_targets = true;
        control.target_validation_table = Some(9);
        assert!(!eligible(&control));
        control.target_validation_table = Some(table.id);
        control.recovery.positions.clear();
        assert!(!eligible(&control));
    }

    #[test]
    fn expired_child_context_is_terminal_but_socket_timeout_retries() {
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            sqlx::mysql::ExecutionTimeout,
        ));
        let error = anyhow::Error::from(error).context("source transaction");
        assert!(crate::sql_timeout::terminal(&error));
        assert!(!retryable(&error));
        let error = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "socket read deadline",
        ));
        assert!(retryable(&error.into()));
    }
    #[test]
    fn native_error_window_is_five_seconds_and_repeated_duplicates_do_not_extend_it() {
        let windows = Windows::default();
        let base = Instant::now();
        windows.enter("a", base);
        windows.enter("a", base + Duration::from_secs(4));
        assert!(windows.active("a", base + Duration::from_secs(5)));
        assert!(!windows.active("a", base + Duration::from_secs(5) + Duration::from_nanos(1)));
        assert!(!windows.active("b", base + Duration::from_secs(5)));
        windows.enter("a", base + Duration::from_secs(6));
        assert!(windows.active("a", base + Duration::from_secs(6)));
    }
    #[test]
    fn native_safe_mode_is_strictly_before_dispatcher_creation() {
        let writer = Writer::default();
        assert!(writer.safe(false, 9, 10));
        assert!(!writer.safe(false, 10, 10));
        assert!(writer.safe(true, 11, 10));
    }

    #[tokio::test]
    #[ignore = "requires a disposable SQL target via HISTORY_TEST_DOWNSTREAM"]
    async fn post_flush_validates_catalog_without_advancing_the_sql_barrier() -> Result<()> {
        let mut down = MySqlConnection::connect(&std::env::var("HISTORY_TEST_DOWNSTREAM")?).await?;
        crate::worker::metadata(&mut down).await?;
        let feed = format!("ordered-lock-{}", uuid::Uuid::new_v4().simple());
        let catalog = crate::catalog::Catalog {
            catalog_version: 1,
            filter: crate::filter::Spec {
                rules: vec!["test.*".into()],
                case_sensitive: true,
            },
            table_route: Default::default(),
            force_replicate: false,
            next_key: 1,
            tables: vec![],
            views: vec![],
        };
        let mut tx = down.begin().await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,10,?)")
            .bind(&feed)
            .bind(serde_json::to_string(&catalog)?)
            .execute(&mut *tx)
            .await?;
        let root = std::env::temp_dir().join(&feed);
        let mut pipeline = crate::pipeline::Pipeline::new(
            [],
            10,
            &feed,
            &root,
            Default::default(),
            Default::default(),
        )
        .await?;
        let rows = Rows {
            feed: &feed,
            checkpoint: 10,
            end: 20,
            tables: &[],
            jobs: &Table::absent("mysql", "tidb_ddl_job"),
            pipeline: &mut pipeline,
            catalog: Some(&catalog),
            snapshot: false,
            children: None,
            catalog_check: CatalogCheck::PostFlush {
                check_catalog: true,
            },
        };
        assert!(rows.post_flush_progress());
        rows.check_dispatch_catalog(&mut tx).await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=11 WHERE feed=?")
            .bind(&feed)
            .execute(&mut *tx)
            .await?;
        assert!(rows.check_dispatch_catalog(&mut tx).await.is_err());
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=9 WHERE feed=?")
            .bind(&feed)
            .execute(&mut *tx)
            .await?;
        for (json, valid) in [
            (serde_json::to_string_pretty(&catalog)?, true),
            ("{}".to_owned(), false),
        ] {
            sqlx::query("UPDATE tidb_cdc.checkpoints SET schema_json=? WHERE feed=?")
                .bind(json)
                .bind(&feed)
                .execute(&mut *tx)
                .await?;
            let result = rows.check_dispatch_catalog(&mut tx).await;
            if valid {
                result?;
            } else {
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("dispatcher catalog changed"));
            }
        }
        tx.rollback().await?;
        drop(pipeline);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod injection_test {
    use super::*;
    use sqlx::Executor;

    const RANDOM: &str = "ticdc-rs/sql/MySQLSinkTxnRandomError";
    const DUPLICATE: &str = "ticdc-rs/sql/MySQLDuplicateEntryError";

    struct Probe<'a> {
        feed: &'a str,
        end: u64,
        rows: bool,
        inspected: usize,
    }

    #[async_trait::async_trait]
    impl Batch for Probe<'_> {
        fn independent(&self) -> bool {
            true
        }
        async fn has_dml(
            &mut self,
            _: &mut MySqlConnection,
            _: &mut Control,
            _: &mut Pd,
        ) -> Result<bool> {
            self.inspected += 1;
            Ok(self.rows)
        }
        async fn execute(
            &mut self,
            tx: &mut MySqlConnection,
            _: &mut Control,
            _: &mut Pd,
        ) -> Result<u64> {
            if self.rows {
                sqlx::query("INSERT INTO tidb_cdc.injection_probe VALUES(?,?)")
                    .bind(self.feed)
                    .bind(self.end)
                    .execute(tx)
                    .await?;
            }
            Ok(u64::from(self.rows))
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_DML_PROBE_TEST_TARGET and SQL_DML_PROBE_TEST_PD"]
    async fn real_dml_probe_is_lazy_and_preserves_counted_injections() -> Result<()> {
        let uri = std::env::var("SQL_DML_PROBE_TEST_TARGET")?;
        let mut pd = Pd::connect(&std::env::var("SQL_DML_PROBE_TEST_PD")?).await?;
        let mut down = crate::sql_sink::connect(&uri).await?;
        crate::worker::metadata(&mut down).await?;
        down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.injection_probe(feed VARBINARY(512),ts BIGINT UNSIGNED,PRIMARY KEY(feed,ts)) ENGINE=InnoDB").await?;
        let feed = format!("injection-probe-{}", uuid::Uuid::new_v4().simple());
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,100,'{}')")
            .bind(&feed)
            .execute(&mut down)
            .await?;
        let (_stop, mut control) = Control::new(String::new());
        control.downstream = uri;
        let _ = crate::failpoints::disable(RANDOM).await;
        let _ = crate::failpoints::disable(DUPLICATE).await;
        let result = async {
        let session = Session { feed: &feed, checkpoint: 100, end: Some(101), child_hash: None };
        let mut batch = Probe { feed: &feed, end: 101, rows: true, inspected: 0 };
        assert_eq!(attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await?, 1);
        ensure!(batch.inspected == 0, "unconfigured DML injection scanned batch: {}", batch.inspected);

        crate::failpoints::enable(DUPLICATE, "1*return(true)").await?;
        batch.rows = false;
        batch.inspected = 0;
        assert_eq!(attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await?, 0);
        assert_eq!(batch.inspected, 1);
        batch.rows = true;
        let error = attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await.unwrap_err();
        assert_eq!(number(&error), Some(1062));
        assert!(!crate::failpoints::active(DUPLICATE).await);
        crate::failpoints::disable(DUPLICATE).await?;

        crate::failpoints::enable(RANDOM, "1*return(true)").await?;
        batch.end = 102;
        let error = attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await.unwrap_err();
        ensure!(format!("{error:#}").contains("injected MySQL bad connection"));
        assert_eq!(attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await?, 1);
        crate::failpoints::disable(RANDOM).await?;

        crate::failpoints::enable(DUPLICATE, "1*return(true)").await?;
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,103,'{}')")
            .bind(&feed).execute(&mut down).await?;
        batch.end = 103;
        batch.inspected = 0;
        let intent = Session { feed: &feed, checkpoint: 100, end: None, child_hash: None };
        assert_eq!(attempt(&mut down, &mut batch, &intent, &mut control, &mut pd, false).await?, 1);
        assert_eq!(batch.inspected, 0);
        sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&feed).execute(&mut down).await?;
        let error = attempt(&mut down, &mut batch, &session, &mut control, &mut pd, false).await.unwrap_err();
        assert_eq!(number(&error), Some(1062));
        crate::failpoints::disable(DUPLICATE).await?;

        let rows: Vec<u64> = sqlx::query_scalar("SELECT ts FROM tidb_cdc.injection_probe WHERE feed=? ORDER BY ts")
            .bind(&feed).fetch_all(&mut down).await?;
        assert_eq!(rows, [101, 102, 103]);
        let root: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed).fetch_one(&mut down).await?;
        assert_eq!(root, 100);
        println!("DML_PROBE_RESULT {}", serde_json::json!({"completed":true,"unconfigured_probe_calls":0,
            "counted_duplicate_preserved_after_empty":true,"counted_duplicate_preserved_after_pending_ddl":true,
            "counted_random_error_preserved":true,"runtime_enable_observed":true,"committed_rows":rows,
            "root_unchanged":true,"scope":"Real SQL writer attempt and transactions; controlled Batch probe, not a TiKV producer"}));
        Ok::<_, anyhow::Error>(())
    }.await;
        let _ = crate::failpoints::disable(RANDOM).await;
        let _ = crate::failpoints::disable(DUPLICATE).await;
        for table in ["injection_probe", "pending_ddl", "checkpoints"] {
            sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE feed=?"))
                .bind(&feed)
                .execute(&mut down)
                .await?;
        }
        down.close().await?;
        result
    }
}

#[cfg(test)]
pub(crate) mod error_tests {
    use super::*;
    use serde_json::Value;
    use tokio::io::AsyncWriteExt;

    pub(crate) fn fixture() -> Value {
        serde_json::from_str(r#"{"ignorable_ddl_numbers":[1007,1008,1050,1051,1054,1060,1061,1068,1091,1176,1507,1517,1831],"nonretryable_ddl_numbers":[1044,1045,1046,1049,1064,1066,1072,1082,1146,1149,1166,1505,3750],"numeric_inputs_checked":65536,"original_roots":{"TestIgnoreMysqlDDLError":[{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1061},{"actual":true,"expected":true,"expression":"newMysqlErr(uint16(infoschema.ErrDatabaseExists.Code()), \"Can't create database\")","kind":"mysql","message":"Error 1007: Can't create database","mysql_message":"Can't create database","mysql_number":1007},{"actual":false,"expected":false,"expression":"newMysqlErr(uint16(infoschema.ErrAccessDenied.Code()), \"Access denied for user\")","kind":"mysql","message":"Error 1045: Access denied for user","mysql_message":"Access denied for user","mysql_number":1045}],"TestIsRetryableDDLError":[{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoDB, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1046: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1046},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrParse, \"Can't create database\")","kind":"mysql","message":"Error 1064: Can't create database","mysql_message":"Can't create database","mysql_number":1064},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrAccessDenied, \"Access denied for user\")","kind":"mysql","message":"Error 1045: Access denied for user","mysql_message":"Access denied for user","mysql_number":1045},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrDBaccessDenied, \"Access denied for db\")","kind":"mysql","message":"Error 1044: Access denied for db","mysql_message":"Access denied for db","mysql_number":1044},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoSuchTable, \"table not exist\")","kind":"mysql","message":"Error 1146: table not exist","mysql_message":"table not exist","mysql_number":1146},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoSuchIndex, \"index not exist\")","kind":"mysql","message":"Error 1082: index not exist","mysql_message":"index not exist","mysql_number":1082},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrWrongColumnName, \"wrong column name'\")","kind":"mysql","message":"Error 1166: wrong column name'","mysql_message":"wrong column name'","mysql_number":1166},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Duplicate key name 'some_key'","mysql_message":"Duplicate key name 'some_key'","mysql_number":1061},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrPartitionMgmtOnNonpartitioned, \"xx\")","kind":"mysql","message":"Error 1505: xx","mysql_message":"xx","mysql_number":1505},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNonuniqTable, \"xx\")","kind":"mysql","message":"Error 1066: xx","mysql_message":"xx","mysql_number":1066},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrBadDB, \"xx\")","kind":"mysql","message":"Error 1049: xx","mysql_message":"xx","mysql_number":1049},{"actual":false,"expected":false,"expression":"newMysqlErr(errno.ErrTableWithoutPrimaryKey, \"Unable to create or change a table without a primary key\")","kind":"mysql","message":"Error 3750: Unable to create or change a table without a primary key","mysql_message":"Unable to create or change a table without a primary key","mysql_number":3750},{"actual":true,"expected":true,"expression":"mysql.ErrInvalidConn","kind":"invalid_connection","message":"invalid connection","mysql_message":"","mysql_number":null},{"actual":true,"expected":true,"expression":"ErrDDLStateNotFound.GenWithStackByArgs(\"none\")","kind":"ddl_state_not_found","message":"[CDC:ErrDDLStateNotFound]DDL state not found none","mysql_message":"","mysql_number":null}],"TestIsRetryableDMLError":[{"actual":false,"expected":false,"expression":"nil","kind":"nil","message":"","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1061},{"actual":true,"expected":true,"expression":"tmysql.ErrBadConn","kind":"bad_connection","message":"connection was bad","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrLockWaitTimeout, \"Lock wait timeout exceeded\")","kind":"mysql","message":"Error 1205: Lock wait timeout exceeded","mysql_message":"Lock wait timeout exceeded","mysql_number":1205},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrLockDeadlock, \"Deadlock found when trying to get lock\")","kind":"mysql","message":"Error 1213: Deadlock found when trying to get lock","mysql_message":"Deadlock found when trying to get lock","mysql_number":1213}],"TestIsSyncPointIgnoreError":[{"actual":false,"expected":false,"expression":"errors.New(\"raw error\")","kind":"plain","message":"raw error","mysql_message":"","mysql_number":null},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrDupKeyName, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1061: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1061},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrNoDB, \"Error: Duplicate key name 'some_key'\")","kind":"mysql","message":"Error 1046: Error: Duplicate key name 'some_key'","mysql_message":"Error: Duplicate key name 'some_key'","mysql_number":1046},{"actual":false,"expected":false,"expression":"newMysqlErr(tmysql.ErrParse, \"Can't create database\")","kind":"mysql","message":"Error 1064: Can't create database","mysql_message":"Can't create database","mysql_number":1064},{"actual":true,"expected":true,"expression":"newMysqlErr(tmysql.ErrUnknownSystemVariable, \"Unknown system variable\")","kind":"mysql","message":"Error 1193: Unknown system variable","mysql_message":"Unknown system variable","mysql_number":1193}]},"retryable_1105_fragments":["Information schema is out of date","Information schema is changed"],"retryable_dml_numbers":[1213,8005,8022,8027,8028,8245,9001,9003,9004,9007],"supplemental_message_cases":[{"ddl":true,"dml":true,"message":"Information schema is out of date","number":1105},{"ddl":true,"dml":true,"message":"prefix: Information schema is out of date suffix","number":1105},{"ddl":true,"dml":false,"message":"information schema is changed","number":1105},{"ddl":true,"dml":false,"message":"unrelated error","number":1105},{"ddl":true,"dml":true,"message":"Information schema is changed","number":1105},{"ddl":true,"dml":true,"message":"prefix: Information schema is changed suffix","number":1105},{"ddl":true,"dml":false,"message":"information schema is changed","number":1105},{"ddl":true,"dml":false,"message":"unrelated error","number":1105}],"syncpoint_ignore_numbers":[1193]}"#).unwrap()
    }

    pub(crate) async fn error(row: &Value) -> Option<anyhow::Error> {
        let message = row["message"].as_str().unwrap().to_owned();
        Some(match row["kind"].as_str().unwrap() {
            "nil" => return None,
            "plain" => anyhow::anyhow!(message),
            "bad_connection" | "invalid_connection" => sqlx::Error::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                message,
            ))
            .into(),
            "ddl_state_not_found" => crate::ddl_job::Pending(message).into(),
            "mysql" => {
                let number = u16::try_from(row["mysql_number"].as_u64().unwrap()).unwrap();
                let message = row["mysql_message"].as_str().unwrap().to_owned();
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let address = listener.local_addr().unwrap();
                let sent = message.clone();
                let server = tokio::spawn(async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut packet = vec![0xff];
                    packet.extend_from_slice(&number.to_le_bytes());
                    packet.extend_from_slice(b"#HY000");
                    packet.extend_from_slice(sent.as_bytes());
                    let length = packet.len();
                    let mut frame =
                        vec![length as u8, (length >> 8) as u8, (length >> 16) as u8, 0];
                    frame.extend_from_slice(&packet);
                    socket.write_all(&frame).await.unwrap();
                    socket.shutdown().await.unwrap();
                });
                let options = sqlx::mysql::MySqlConnectOptions::new()
                    .host("127.0.0.1")
                    .port(address.port())
                    .username("policy-test")
                    .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
                let result = tokio::time::timeout(
                    Duration::from_secs(3),
                    MySqlConnection::connect_with(&options),
                )
                .await
                .unwrap();
                let error = result.expect_err("ERR packet must reject the connection");
                tokio::time::timeout(Duration::from_secs(3), server)
                    .await
                    .unwrap()
                    .unwrap();
                let database = error
                    .as_database_error()
                    .unwrap()
                    .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                    .unwrap();
                assert_eq!(database.number(), number);
                assert_eq!(database.message(), message);
                assert_eq!(database.code(), Some("HY000"));
                error.into()
            }
            other => panic!("unhandled reference error kind: {other}"),
        })
    }

    #[tokio::test]
    async fn duplicate_at_commit_opens_the_same_safe_mode_window_as_insert() {
        // The driver error number alone must suffice, even without English text.
        let rejected = error(&serde_json::json!({
            "kind": "mysql", "message": "", "mysql_number": 1062, "mysql_message": "conflict"
        }))
        .await
        .unwrap();
        let mut writer = Writer::default();
        writer.begin("feed");
        assert!(!writer.prepare_commit_retry(&rejected));
        assert!(writer.observe_duplicate("feed", Some(&rejected)));
        assert!(writer.safe(false, 10, 10));
        writer.begin("feed");
        assert!(writer.safe(false, 11, 10));
        writer.begin("other");
        assert!(!writer.safe(false, 11, 10));
    }

    #[test]
    fn lost_commit_reply_requires_a_fresh_connection_and_safe_replay_only_for_this_batch() {
        let lost = sqlx::Error::Io(std::io::ErrorKind::UnexpectedEof.into()).into();
        let mut writer = Writer::default();
        writer.begin("feed");
        assert!(writer.prepare_commit_retry(&lost));
        assert!(!writer.observe_duplicate("feed", Some(&lost)));
        assert!(sink_retryable(&lost));
        assert!(writer.safe(false, 10, 10));
        writer.begin("feed");
        assert!(!writer.safe(false, 11, 10));
    }

    #[tokio::test]
    async fn retryable_dml() {
        let data = fixture();
        for row in data["original_roots"]["TestIsRetryableDMLError"]
            .as_array()
            .unwrap()
        {
            let expected = row["expected"].as_bool().unwrap();
            let error = error(row).await;
            assert_eq!(error.as_ref().is_some_and(retryable), expected, "{row}");
            if let Some(error) = error {
                assert_eq!(
                    retryable(&error.context("DML transaction")),
                    expected,
                    "{row}"
                );
            }
        }
    }

    #[test]
    fn retryable_dml_numeric_and_message_witnesses() {
        let data = fixture();
        let actual: Vec<u16> = (0..=u16::MAX)
            .filter(|n| retryable_number(*n, ""))
            .collect();
        assert_eq!(
            serde_json::to_value(actual).unwrap(),
            data["retryable_dml_numbers"]
        );
        for row in data["supplemental_message_cases"].as_array().unwrap() {
            assert_eq!(
                retryable_number(1105, row["message"].as_str().unwrap()),
                row["dml"].as_bool().unwrap(),
                "{row}"
            );
        }
    }
}
