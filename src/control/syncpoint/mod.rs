//! Native initial alignment, recurring source barriers and TiDB snapshot mappings.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Executor, MySqlConnection};
use std::time::{Duration, Instant};
mod admission;
mod pending;
pub(crate) use pending::{
    clear_native, load as pending, native_pending, retire as retire_pending, Pending,
};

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
    pending: pending::Store,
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
                self.pending.sql_feed(&self.feed),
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
                self.pending.sql_feed(&self.feed),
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
        pending: pending::Store::Sql,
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
        pending: if control.native_sql() {
            pending::Store::Native(Box::new(pending::native_store(
                control.sql_progress.as_ref(),
                control.authority.as_ref(),
                feed,
            )?))
        } else {
            pending::Store::Sql
        },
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
mod pinned_mysql_writer_tests {
    //! Original three-point writer sequence through production syncpoint delivery.
    use super::*;
    use serde_json::{json, Value};
    use sqlx::Row as _;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn current_ts_reply(native: &Value, call: &Value, after: u64) -> Value {
        let records = native["records"].as_array().unwrap();
        let begin = records
            .iter()
            .find(|row| {
                row["kind"] == "sqlmock_driver_begin"
                    && row["test"] == call["test"]
                    && row["sequence"].as_u64().unwrap() > after
                    && row["sequence"].as_u64().unwrap() < call["sequence"].as_u64().unwrap()
                    && row["data"]["operation"] == "QueryContext"
                    && row["data"]["arguments"]["items"][1]["value"] == "select @@tidb_current_ts"
            })
            .unwrap();
        let end = records
            .iter()
            .find(|row| {
                row["kind"] == "sqlmock_driver_end"
                    && row["data"]["id"] == begin["data"]["id"]
                    && row["data"]["dsn"] == begin["data"]["dsn"]
                    && row["data"]["operation"] == "QueryContext"
            })
            .unwrap();
        let result = &end["data"]["returns"]["items"];
        assert_eq!(result[1]["go_type"], "<nil>");
        let sets = result[0]["value"]["sets"].as_array().unwrap();
        assert_eq!(sets.len(), 1);
        json!({"match":"select @@tidb_current_ts","columns":sets[0]["columns"],
        "rows":sets[0]["rows"].as_array().unwrap().iter().map(|row|row["items"].as_array().unwrap().iter().map(|cell|cell["value"].clone()).collect::<Vec<_>>()).collect::<Vec<_>>()})
    }
    #[test]
    fn original_syncpoint_event_sequence_preserves_native_receiver_state_and_tso_inputs() {
        let native = fixture();
        let mut previous = 0;
        let mut points = Vec::new();
        for call in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_Writer.FlushSyncPointEvent")
        {
            let before = &call["data"]["arguments"]["items"][0]["value"];
            let ts = call["data"]["arguments"]["items"][1]["value"]["commit_ts"]
                .as_u64()
                .unwrap();
            let reply = current_ts_reply(&native, call, previous);
            previous = call["sequence"].as_u64().unwrap();
            assert_eq!(before["syncpoint_table_init"], !points.is_empty());
            assert_eq!(before["ddl_ts_table_init"], !points.is_empty());
            assert_eq!(call["data"]["after"]["value"]["syncpoint_table_init"], true);
            assert_eq!(call["data"]["after"]["value"]["ddl_ts_table_init"], true);
            points.push((ts, reply["rows"][0][0].as_u64().unwrap()));
        }
        assert_eq!(points, [(1, 0), (2, 2), (3, 3)]);
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_SYNC_TARGET, ADMIN, CONTROL and WIRE relay"]
    async fn original_three_syncpoint_events_publish_real_mappings_and_completion_markers(
    ) -> Result<()> {
        let target = std::env::var("MYSQL_WRITER_SYNC_TARGET")?;
        let admin_uri = std::env::var("MYSQL_WRITER_SYNC_ADMIN")?;
        let arm = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_SYNC_CONTROL")?);
        let wire = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_SYNC_WIRE")?);
        let mut admin = crate::sql_sink::connect(&admin_uri).await?;
        admin.execute("DROP DATABASE IF EXISTS tidb_cdc").await?;
        let pool = crate::sql_control::open(&target).await?;
        let native = fixture();
        let mut state = State::default();
        let mut previous = 0;
        let mut observations = Vec::new();
        for call in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_Writer.FlushSyncPointEvent")
        {
            let args = &call["data"]["arguments"]["items"];
            let before = &args[0]["value"];
            let cfg = &before["config"]["exported"];
            let spec = Spec {
                interval_ns: 30_000_000_000,
                retention_ns: cfg["SyncPointRetention"].as_u64().unwrap(),
            };
            if observations.is_empty() {
                state.configure(Some(spec));
                let started = call["data"]["started_at"]["unix_nano"]
                    .as_str()
                    .unwrap()
                    .parse::<i128>()?;
                let last = before["last_clean_syncpoint_time"]["unix_nano"]
                    .as_str()
                    .unwrap()
                    .parse::<i128>()?;
                state.last_clean =
                    Some(Instant::now() - Duration::from_nanos(u64::try_from(started - last)?));
            }
            assert_eq!(
                state.ready,
                before["syncpoint_table_init"].as_bool().unwrap()
            );
            assert_eq!(
                pool.ddl_ts_ready.load(std::sync::atomic::Ordering::Acquire),
                before["ddl_ts_table_init"].as_bool().unwrap()
            );
            let ts = args[1]["value"]["commit_ts"].as_u64().unwrap();
            let reply = current_ts_reply(&native, call, previous);
            previous = call["sequence"].as_u64().unwrap();
            let start = std::fs::read(&wire)?
                .split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
                .count();
            std::fs::write(
                &arm,
                json!({"mode":"mysql_writer_reference","responses":[reply.clone()]}).to_string(),
            )?;
            let clean = state.clean_due(spec);
            let old_clean = state.last_clean;
            let cleaned = Delivery {
                pool: pool.clone(),
                authority: None,
                identity: crate::ddl_ts::Identity {
                    cluster: "default".into(),
                    changefeed: before["changefeed"].as_str().unwrap().into(),
                },
                feed: "native-mysql-writer-syncpoint".into(),
                ts,
                spec,
                ready: state.ready,
                clean,
                publish_marker: cfg["EnableDDLTs"].as_bool().unwrap(),
                pending: pending::Store::Disabled,
                event_feed: None,
            }
            .run()
            .await?;
            state.written(ts, cleaned, spec);
            assert!(!cleaned);
            assert_eq!(state.last_clean, old_clean);
            assert_eq!(
                state.ready,
                call["data"]["after"]["value"]["syncpoint_table_init"]
                    .as_bool()
                    .unwrap()
            );
            assert_eq!(
                pool.ddl_ts_ready.load(std::sync::atomic::Ordering::Acquire),
                call["data"]["after"]["value"]["ddl_ts_table_init"]
                    .as_bool()
                    .unwrap()
            );
            let remaining: Value = serde_json::from_slice(&std::fs::read(&arm)?)?;
            assert_eq!(remaining["responses"], json!([]));
            std::fs::remove_file(&arm)?;
            let marker:(String,bool,bool)=sqlx::query_as("SELECT ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' AND table_id=-1").fetch_one(&mut admin).await?;
            assert_eq!(marker, (ts.to_string(), true, true));
            let external: String =
                sqlx::query_scalar("SELECT CAST(@@GLOBAL.tidb_external_ts AS CHAR)")
                    .fetch_one(&mut admin)
                    .await?;
            assert_eq!(external, reply["rows"][0][0].as_u64().unwrap().to_string());
            let commands = std::fs::read(&wire)?
                .split(|b| *b == b'\n')
                .filter(|line| !line.is_empty())
                .skip(start)
                .map(|line| serde_json::from_slice::<Value>(line).unwrap())
                .filter(|row| row["kind"] == "request" && row["command"] == 3)
                .map(|row| row["sql"].clone())
                .collect::<Vec<_>>();
            observations.push(json!({"sequence":call["sequence"],"commit_ts":ts,"secondary_ts":reply["rows"][0][0],"commands":commands,"marker":marker,"external_ts":external,"initialized":state.ready,"ddl_ts_ready":true,"last_clean_unchanged":true}));
        }
        let mut mappings = Vec::new();
        for row in sqlx::query("SELECT primary_ts,secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' ORDER BY CAST(primary_ts AS UNSIGNED)").fetch_all(&mut admin).await? {mappings.push((row.try_get::<String,_>(0)?,row.try_get::<String,_>(1)?));}
        assert_eq!(
            mappings,
            [
                ("1".into(), "0".into()),
                ("2".into(), "2".into()),
                ("3".into(), "3".into())
            ]
        );
        assert_eq!(observations.len(), 3);
        pool.close().await?;
        admin.close().await?;
        println!(
            "MYSQL_WRITER_NATIVE_SYNC {}",
            json!({"observations":observations,"mappings":mappings,"scope":"production syncpoint delivery and completion;native mocked TSO replies;real marker and global variable effects"})
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_keeps_an_unfinished_point_while_a_cold_worker_uses_native_alignment() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-sequence-native.json"
        ))
        .unwrap();
        let interval = 30_500_000_000;
        let point = cases
            .iter()
            .find(|s| {
                s["interval_ns"] == interval
                    && s["start"] == 0
                    && s["operation"] == "register"
                    && s["skip"] == false
            })
            .unwrap()["emitted"][1]
            .as_u64()
            .unwrap();
        let native = cases
            .iter()
            .find(|s| {
                s["interval_ns"] == interval
                    && s["start"] == point
                    && s["operation"] == "register"
                    && s["skip"] == false
            })
            .unwrap()["accepted"][0]
            .as_u64()
            .unwrap();
        assert!(native > point);
        let spec = Some(Spec {
            interval_ns: interval,
            retention_ns: 3_600_000_000_000,
        });
        let mut running = State {
            spec,
            next: Some(point),
            ..State::default()
        };
        running.begin(point, false);
        assert_eq!(running.frontier(u64::MAX), point);
        let mut cold = State {
            spec,
            ..State::default()
        };
        cold.begin(point, false);
        assert_eq!(cold.frontier(u64::MAX), native);
        running.begin(point, true);
        assert_eq!(running.frontier(u64::MAX), native);
    }

    #[test]
    fn boundaries_match_native_oracle() {
        let samples: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-boundary-native.json"
        ))
        .unwrap();
        for s in samples {
            assert_eq!(
                super::boundary(
                    s["start"].as_u64().unwrap(),
                    s["interval_ns"].as_u64().unwrap(),
                    s["skip"].as_bool().unwrap()
                ),
                s["next"].as_u64().unwrap(),
                "{s}"
            );
        }
    }

    #[test]
    fn sequences_match_native_requests_broker_and_collector() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-sequence-native.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 388);
        for case in cases {
            let cursor = case["cursor"].as_u64().unwrap();
            let interval = case["interval_ns"].as_u64().unwrap();
            let skip = case["skip"].as_bool().unwrap()
                && (case["operation"] == "register" || case["start"] == case["cursor"]);
            assert_eq!(
                boundary(cursor, interval, skip),
                case["first"].as_u64().unwrap(),
                "{case}"
            );
            let mut state = State::default();
            state.configure(Some(Spec {
                interval_ns: interval,
                retention_ns: 3_600_000_000_000,
            }));
            state.begin(cursor, skip);
            let accepted = case["accepted"].as_array().unwrap();
            for (index, point) in accepted.iter().enumerate() {
                let point = point.as_u64().unwrap();
                assert_eq!(state.frontier(u64::MAX), point, "{case}");
                state.next = Some(following(point, interval));
                // Healthy catalog/span rebuilding keeps the running broker's
                // phase. Fresh register/reset cases above use a fresh State.
                state.begin(point + (1000 << 18), false);
                let next = accepted.get(index + 1).unwrap_or(&case["next"]);
                assert_eq!(state.next, next.as_u64(), "{case}");
            }
            assert_eq!(state.next, case["next"].as_u64(), "{case}");
        }
    }

    #[tokio::test]
    #[ignore = "requires disposable TiDB and the owned relay via SYNCPOINT_TEST_TARGET"]
    async fn real_native_retention_errors_and_mapping_reuse() {
        let target = std::env::var("SYNCPOINT_TEST_TARGET").unwrap();
        let admin_uri = std::env::var("SYNCPOINT_TEST_ADMIN").unwrap();
        let arm = std::path::PathBuf::from(std::env::var("SYNCPOINT_CONTROL").unwrap());
        let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
        admin
            .execute("SET GLOBAL tidb_enable_external_ts_read=ON")
            .await
            .unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 1, 1).unwrap();
        let spec = Spec {
            interval_ns: 30_000_000_000,
            retention_ns: 3_600_000_000_000,
        };
        let identity = crate::ddl_ts::Identity {
            cluster: "syncpoint-test".into(),
            changefeed: "default/protocol".into(),
        };
        let delivery = |ts, clean| Delivery {
            pool: pool.clone(),
            authority: None,
            identity: identity.clone(),
            feed: "protocol".into(),
            ts,
            spec,
            ready: false,
            clean,
            publish_marker: true,
            pending: pending::Store::Disabled,
            event_feed: None,
        };
        let fault = |query: &str, code: u16| {
            std::fs::write(
                &arm,
                serde_json::json!({"mode":"ddl_ts_errors","errors":[{"match":query,"code":code}]})
                    .to_string(),
            )
            .unwrap();
        };
        let mut findings = Vec::new();
        assert!(!delivery(100, false).run().await.unwrap());
        let original: String = sqlx::query_scalar("SELECT secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/protocol' AND primary_ts='100'").fetch_one(&mut admin).await.unwrap();
        let marker: (String, bool, bool) = sqlx::query_as("SELECT ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='syncpoint-test' AND changefeed='default/protocol' AND table_id=-1").fetch_one(&mut admin).await.unwrap();
        assert_eq!(marker, ("100".into(), true, true));
        findings.push("a single control connection writes the native completed marker while global external reads are enabled");

        fault("set global tidb_external_ts", 9999);
        assert!(!delivery(100, false).run().await.unwrap());
        let same: String = sqlx::query_scalar("SELECT secondary_ts FROM tidb_cdc.syncpoint_v1 WHERE changefeed='default/protocol' AND primary_ts='100'").fetch_one(&mut admin).await.unwrap();
        assert_eq!(same, original);
        let pending: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert_eq!(pending["errors"].as_array().unwrap().len(), 1);
        std::fs::write(&arm, "{}").unwrap();
        findings.push("an existing durable mapping preserves its snapshot TSO without issuing a new external timestamp update");

        admin.execute("INSERT INTO tidb_cdc.syncpoint_v1(ticdc_cluster_id,changefeed,primary_ts,secondary_ts,created_at) VALUES ('syncpoint-test','default/protocol','1','1',NOW()-INTERVAL 2 HOUR),('other-cluster','default/protocol','2','2',NOW()-INTERVAL 2 HOUR),('syncpoint-test','default/other','3','3',NOW()-INTERVAL 2 HOUR)").await.unwrap();
        assert!(delivery(101, true).run().await.unwrap());
        let rows: Vec<String> = sqlx::query_scalar(
            "SELECT primary_ts FROM tidb_cdc.syncpoint_v1 ORDER BY CAST(primary_ts AS UNSIGNED)",
        )
        .fetch_all(&mut admin)
        .await
        .unwrap();
        assert_eq!(rows, ["2", "3", "100", "101"]);
        findings.push("retention removes only old rows of the exact cluster and changefeed, preserving other scopes and fresh mappings");

        fault("set global tidb_external_ts", 1193);
        assert!(!delivery(102, false).run().await.unwrap());
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE primary_ts='102'")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(count, 1);
        findings
            .push("unknown external timestamp variable 1193 is ignored and the mapping commits");

        fault("set global tidb_external_ts", 1231);
        let error = delivery(103, false).run().await.unwrap_err();
        assert!(error.to_string().contains("1231"), "{error:#}");
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE primary_ts='103'")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(count, 0);
        let marker: (String, bool, bool) = sqlx::query_as("SELECT ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='syncpoint-test' AND changefeed='default/protocol' AND table_id=-1").fetch_one(&mut admin).await.unwrap();
        assert_eq!(marker, ("103".into(), false, true));
        findings.push("other external timestamp errors roll back the mapping and leave only the unfinished native pre-marker");

        fault("DELETE IGNORE FROM tidb_cdc.syncpoint_v1", 9997);
        assert!(!delivery(104, true).run().await.unwrap());
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.syncpoint_v1 WHERE primary_ts='104'")
                .fetch_one(&mut admin)
                .await
                .unwrap();
        assert_eq!(count, 1);
        let pending: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
        assert!(pending["errors"].as_array().unwrap().is_empty());
        findings.push(
            "a retention SQL error does not discard a valid mapping or report successful cleanup",
        );
        std::fs::write(&arm, "{}").unwrap();
        admin
            .execute("SET GLOBAL tidb_enable_external_ts_read=OFF")
            .await
            .unwrap();
        pool.close().await.unwrap();
        for finding in &findings {
            println!("PASS: syncpoint protocol {finding}");
        }
        std::fs::write(
            std::env::var("SYNCPOINT_PROOF").unwrap(),
            serde_json::json!({"completed":true,"findings":findings}).to_string(),
        )
        .unwrap();
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;
    use crate::sql_writer::error_tests::{error, fixture};

    #[tokio::test]
    async fn syncpoint_ignore() {
        let data = fixture();
        for row in data["original_roots"]["TestIsSyncPointIgnoreError"]
            .as_array()
            .unwrap()
        {
            let error = error(row).await.unwrap().context("syncpoint execution");
            let actual = error.downcast_ref::<sqlx::Error>().is_some_and(ignorable);
            assert_eq!(actual, row["expected"].as_bool().unwrap(), "{row}");
        }
    }
}
