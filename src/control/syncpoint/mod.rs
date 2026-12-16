//! Native initial alignment, recurring source barriers and TiDB snapshot mappings.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Executor, MySqlConnection};
use std::time::{Duration, Instant};
mod admission;
#[cfg(test)]
mod pinned_mysql_writer_tests;
mod pending;
pub(crate) use pending::{load as pending, retire as retire_pending, Pending};

fn ignorable(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .is_some_and(|e| e.number() == 1193)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Spec {
    pub interval_ns: u64,
    pub retention_ns: u64,
}
impl Spec {
    pub fn from_replica(replica: &serde_json::Value) -> Result<Option<Self>> {
        if !replica["enable_sync_point"].as_bool().unwrap_or(false) {
            return Ok(None);
        }
        let value = Self {
            interval_ns: replica["sync_point_interval"]
                .as_u64()
                .context("invalid syncpoint interval")?,
            retention_ns: replica["sync_point_retention"]
                .as_u64()
                .context("invalid syncpoint retention")?,
        };
        ensure!(
            value.interval_ns >= 30_000_000_000 && value.retention_ns >= 3_600_000_000_000,
            "invalid SyncPoint configuration"
        );
        Ok(Some(value))
    }
}
pub(crate) fn boundary(start: u64, interval_ns: u64, skip: bool) -> u64 {
    if interval_ns == 0 {
        return 0;
    }
    let physical_ns = u128::from(start >> 18) * 1_000_000;
    let interval = u128::from(interval_ns);
    let mut k = physical_ns / interval;
    if physical_ns % interval != 0 || start & ((1 << 18) - 1) != 0 || skip {
        k += 1;
    }
    ((k * interval / 1_000_000) as u64) << 18
}
pub(crate) fn following(ts: u64, interval_ns: u64) -> u64 {
    // DispatcherRequest transports uint64(time.Duration.Seconds()). Match its
    // floating-point conversion, including rounding near a whole second for
    // large durations. The broker then adds that interval to the last point.
    let seconds = (interval_ns / 1_000_000_000) as f64
        + (interval_ns % 1_000_000_000) as f64 / 1_000_000_000.0;
    ((ts >> 18) + seconds as u64 * 1000) << 18
}
#[derive(Default)]
pub(crate) struct State {
    spec: Option<Spec>,
    next: Option<u64>,
    ready: bool,
    last_clean: Option<Instant>,
    pub routing_revision: u64,
}
impl State {
    pub fn configure(&mut self, spec: Option<Spec>) {
        if self.spec != spec {
            *self = Self {
                spec,
                last_clean: spec.map(|_| Instant::now()),
                ..Self::default()
            };
        }
    }
    pub fn begin(&mut self, checkpoint: u64, skip: bool) {
        // Rebuilding catalog spans after DDL does not reset the table-trigger
        // clock. A new worker starts with no clock and uses the native request
        // boundary; its collector discards a sub-millisecond rounding result
        // older than the starting checkpoint.
        if self
            .next
            .is_some_and(|next| next > checkpoint || next == checkpoint && !skip)
        {
            return;
        }
        self.next = self.spec.map(|s| {
            let ts = boundary(checkpoint, s.interval_ns, skip);
            if ts < checkpoint {
                following(ts, s.interval_ns)
            } else {
                ts
            }
        });
    }
    fn clean_due(&self, spec: Spec) -> bool {
        self.last_clean.is_none_or(|at| at.elapsed() >= Duration::from_nanos(spec.retention_ns))
    }
    fn written(&mut self, ts: u64, cleaned: bool, spec: Spec) {
        self.ready = true;
        if cleaned {
            self.last_clean = Some(Instant::now());
        }
        self.next = Some(following(ts, spec.interval_ns));
    }
    pub fn frontier(&self, resolved: u64) -> u64 {
        self.next.map_or(resolved, |ts| ts.min(resolved))
    }
    pub(crate) fn due(&self, ts: u64) -> bool {
        self.next == Some(ts)
    }

    pub(crate) async fn record_after_dml(
        &self,
        tx: &mut MySqlConnection,
        feed: &str,
        end: u64,
    ) -> Result<()> {
        if self.due(end) {
            // The ordered writer commits DML and its root checkpoint together.
            // Save the pending mapping in that same transaction for recovery.
            sqlx::query("INSERT INTO tidb_cdc.pending_syncpoints(feed,ts,finished,sink_started) VALUES(?,?,0,0)")
                .bind(feed).bind(end).execute(tx).await?;
        }
        Ok(())
    }
    pub fn resume_pending(&mut self, ts: u64) {
        if self.spec.is_some() {
            self.next = Some(ts);
        }
    }
}
const CREATE: &str = "CREATE TABLE IF NOT EXISTS syncpoint_v1 (
 ticdc_cluster_id varchar(255), changefeed varchar(255), primary_ts varchar(18), secondary_ts varchar(18),
 created_at timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, INDEX(created_at), PRIMARY KEY(changefeed,primary_ts))";
async fn marker(
    down: &mut MySqlConnection,
    identity: &crate::ddl_ts::Identity,
    ts: u64,
    done: bool,
    authority: Option<&crate::presence::Authority>,
    pending_feed: Option<&str>,
) -> Result<()> {
    let mut tx = down.begin().await?;
    sqlx::query("INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id,changefeed,ddl_ts,table_id,finished,is_syncpoint) VALUES (?,?,?,-1,?,1) ON DUPLICATE KEY UPDATE ddl_ts=VALUES(ddl_ts),finished=VALUES(finished),is_syncpoint=VALUES(is_syncpoint)")
        .bind(&identity.cluster).bind(&identity.changefeed).bind(ts.to_string()).bind(done).execute(&mut *tx).await?;
    if !done {
        if let Some(feed) = pending_feed {
            sqlx::query(
                "UPDATE tidb_cdc.pending_syncpoints SET sink_started=1 WHERE feed=? AND ts=?",
            )
            .bind(feed)
            .bind(ts)
            .execute(&mut *tx)
            .await?;
        }
    }
    if let Some(authority) = authority {
        authority.check().await?;
    }
    tx.commit().await?;
    Ok(())
}
#[derive(Clone)]
struct Delivery {
    pool: std::sync::Arc<crate::sql_pool::Pool>,
    authority: Option<crate::presence::Authority>,
    identity: crate::ddl_ts::Identity,
    feed: String,
    ts: u64,
    spec: Spec,
    ready: bool,
    clean: bool,
    publish_marker: bool,
    pending: bool,
    event_feed: Option<String>,
}
impl Delivery {
    async fn run(self) -> Result<bool> {
        let mut session = crate::sql_control::Session::open(
            self.pool.clone(),
            self.authority.as_ref(),
            &self.feed,
            format!("{}/syncpoint/{}", self.feed, self.ts),
        )
        .await?;
        if !self.ready {
            let mut tx = session.begin().await?;
            tx.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc").await?;
            tx.execute("USE tidb_cdc").await?;
            tx.execute(CREATE).await?;
            tx.commit().await?;
        }
        if self.publish_marker {
            if !self
                .pool
                .ddl_ts_ready
                .load(std::sync::atomic::Ordering::Acquire)
            {
                crate::ddl_ts::create(&mut session).await?;
                self.pool
                    .ddl_ts_ready
                    .store(true, std::sync::atomic::Ordering::Release);
            }
            // A pre-marker is published only after the whole source prefix has
            // committed. Its native recovery boundary can therefore skip DML.
            marker(
                &mut session,
                &self.identity,
                self.ts,
                false,
                self.authority.as_ref(),
                self.pending.then_some(self.feed.as_str()),
            )
            .await?;
        }
        let mut tx = session.begin().await?;
        let existing: Option<(String, String)> = sqlx::query_as(
            "SELECT ticdc_cluster_id,secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed=? AND primary_ts=?",
        )
        .bind(&self.identity.changefeed)
        .bind(self.ts.to_string())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((cluster, secondary)) = &existing {
            ensure!(
                cluster == &self.identity.cluster,
                "syncpoint mapping belongs to another CDC cluster"
            );
            secondary
                .parse::<u64>()
                .context("invalid existing secondary TSO")?;
        }
        if existing.is_none() {
            let secondary: String = sqlx::query_scalar("select @@tidb_current_ts")
                .fetch_one(&mut *tx)
                .await?;
            let secondary: u64 = secondary.parse()?;
            sqlx::query("insert ignore into tidb_cdc.syncpoint_v1 (ticdc_cluster_id,changefeed,primary_ts,secondary_ts) VALUES (?,?,?,?)")
                .bind(&self.identity.cluster).bind(&self.identity.changefeed).bind(self.ts.to_string()).bind(secondary.to_string()).execute(&mut *tx).await?;
            let result = tx
                .execute(format!("set global tidb_external_ts = {secondary}").as_str())
                .await;
            if let Err(error) = result {
                if !ignorable(&error) {
                    return Err(error.into());
                }
            }
            log::info!(
                "exec syncpoint ts query primary_ts={} secondary_ts={secondary}",
                self.ts
            );
        }
        let mut cleaned = false;
        if self.clean {
            let seconds = self.spec.retention_ns as f64 / 1_000_000_000.0;
            match sqlx::query(&format!("DELETE IGNORE FROM tidb_cdc.syncpoint_v1 WHERE ticdc_cluster_id=? AND changefeed=? AND created_at < (NOW() - INTERVAL {seconds:.2} SECOND)"))
                .bind(&self.identity.cluster).bind(&self.identity.changefeed).execute(&mut *tx).await {
                Ok(_) => cleaned=true,
                Err(error) => log::warn!("failed to clean syncpoint table: {error}"),
            }
        }
        if let Some(authority) = &self.authority {
            authority.check().await?;
        }
        tx.commit().await?;
        if self.publish_marker {
            marker(
                &mut session,
                &self.identity,
                self.ts,
                true,
                self.authority.as_ref(),
                self.pending.then_some(self.feed.as_str()),
            )
            .await?;
        }
        session.finish().await?;
        Ok(cleaned)
    }
}
/// This runs after child DML/DDL commit and before publishing its root frontier.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn redo_mapping(
    pool: std::sync::Arc<crate::sql_pool::Pool>,
    authority: &crate::presence::Authority,
    identity: crate::ddl_ts::Identity,
    feed: &str,
    ts: u64,
    checkpoint: u64,
    spec: Spec,
    publish_marker: bool,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<Option<u64>> {
    let delivery = Delivery {
        pool,
        authority: Some(authority.clone()),
        identity,
        feed: feed.to_owned(),
        ts,
        spec,
        ready: false,
        clean: true,
        publish_marker,
        pending: true,
        event_feed: None,
    };
    let mut session = crate::sql_control::Session::open(
        delivery.pool.clone(),
        Some(authority),
        feed,
        format!("{feed}/syncpoint-recovery"),
    )
    .await?;
    let saved = pending(&mut session, feed).await?;
    session.finish().await?;
    if saved.is_some_and(|p| p.ts == ts && p.finished) {
        return Ok(None);
    }
    let write = async {
        if let admission::Admission::Reset(next) = delivery.receive(checkpoint).await? {
            return Ok(Some(next));
        }
        log::info!("dispatcher receive sync point event commitTs={ts}");
        pending::save(&delivery, checkpoint, false).await?;
        log::info!("pending event get the action innerAction=0 pendingEventCommitTs={ts}");
        crate::failpoints::value(
            "ticdc-rs/dispatcher/BlockOrWaitBeforeWrite",
        )
        .await;
        delivery.clone().run().await?;
        pending::save(&delivery, checkpoint, true).await?;
        crate::failpoints::value(
            "ticdc-rs/dispatcher/BlockOrWaitReportAfterWrite",
        )
        .await;
        Ok::<_, anyhow::Error>(None)
    };
    tokio::pin!(write);
    let mut timer = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! {biased;
            _=crate::presence::fenced(&mut stop)=>return Err(crate::worker::Stopped.into()),
            result=&mut write=>return result,
            _=timer.tick()=>authority.check().await?,
        }
    }
}

pub(crate) async fn before_checkpoint(
    control: &mut crate::worker::Control,
    pd: &mut crate::source::Pd,
    feed: &str,
    checkpoint: u64,
    end: u64,
) -> Result<()> {
    let Some(ts) = control.syncpoint.next.filter(|ts| *ts <= end) else {
        return Ok(());
    };
    ensure!(ts == end, "source delivery crossed a syncpoint barrier");
    let spec = control.syncpoint.spec.unwrap();
    let identity = crate::ddl_ts::Identity::managed_scoped(
        control.authority.as_ref(),
        feed,
        &control.downstream,
        control.source_binding.scope.as_ref(),
    )?
    .context("syncpoint requires a managed SQL identity")?;
    let delivery = Delivery {
        pool: control.control_pool().await?,
        authority: control.authority.clone(),
        identity,
        feed: feed.to_owned(),
        ts,
        spec,
        ready: control.syncpoint.ready,
        clean: control.syncpoint.clean_due(spec),
        publish_marker: crate::ddl_ts::enabled(&control.downstream)?,
        pending: true,
        event_feed: Some(feed.to_owned()),
    };
    let completed = delivery.clone();
    let stats = control.stats.clone();
    enum Written {
        Point(bool),
        Reset(u64),
    }
    let write = async {
        if let admission::Admission::Reset(next) = delivery.receive(checkpoint).await? {
            return Ok(Written::Reset(next));
        }
        log::info!("dispatcher receive sync point event commitTs={ts}");
        pending::save(&delivery, checkpoint, false).await?;
        log::info!("pending event get the action innerAction=0 pendingEventCommitTs={ts}");
        crate::failpoints::value(
            "ticdc-rs/dispatcher/BlockOrWaitBeforeWrite",
        )
        .await;
        let cleaned = delivery.run().await?;
        pending::save(&completed, checkpoint, true).await?;
        stats
            .last_synced_ts
            .fetch_max(ts, std::sync::atomic::Ordering::Relaxed);
        crate::failpoints::value(
            "ticdc-rs/dispatcher/BlockOrWaitReportAfterWrite",
        )
        .await;
        Ok::<_, anyhow::Error>(Written::Point(cleaned))
    };
    tokio::pin!(write);
    let mut timer = tokio::time::interval(Duration::from_millis(250));
    let written = loop {
        tokio::select! {
            _=control.cancelled()=>return Err(crate::worker::Stopped.into()),
            result=&mut write=>break result?,
            _=timer.tick()=>{
                if let Some(authority) = &control.authority {
                    authority.check().await?;
                    ensure!(authority.assignment(&crate::dispatcher::barrier(feed)).await?
                        .map_or(0, |(_, revision)| revision) == control.syncpoint.routing_revision,
                        "pending syncpoint routing changed; rebuild from the acknowledged prefix");
                }
                control.maintain(pd,feed,checkpoint).await?;
            },
        }
    };
    let cleaned = match written {
        Written::Point(cleaned) => cleaned,
        Written::Reset(next) => {
            control.syncpoint.next = Some(next);
            return Ok(());
        }
    };
    control.syncpoint.written(ts, cleaned, spec);
    Ok(())
}
#[cfg(test)]
mod tests;

#[cfg(test)]
mod pinned_go_error_tests;
