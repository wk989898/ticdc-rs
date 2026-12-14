//! Durable evidence of completed user events. Idle checkpoints are separate:
//! they must never make the last delivered event look newer than it is.
use anyhow::{Context, Result};
use serde_json::{json, Value};
use sqlx::MySqlConnection;

pub(crate) const DDL: &str = "CREATE TABLE IF NOT EXISTS tidb_cdc.synced_status (feed VARBINARY(512) NOT NULL,writer VARBINARY(512) NOT NULL,ts BIGINT UNSIGNED NOT NULL,PRIMARY KEY(feed,writer)) ENGINE=InnoDB";

/// The caller owns the data/completion transaction. Independent writers keep
/// independent rows, so recording activity introduces no shared feed row lock.
pub(crate) async fn record(
    down: &mut MySqlConnection,
    feed: &str,
    writer: &str,
    ts: u64,
) -> Result<()> {
    if ts != 0 {
        sqlx::query("INSERT INTO tidb_cdc.synced_status VALUES(?,?,?) ON DUPLICATE KEY UPDATE ts=GREATEST(ts,VALUES(ts))")
            .bind(feed).bind(writer).bind(ts).execute(down).await?;
    }
    Ok(())
}

/// Native PostFlush acknowledges an accepted DDL event, including TiDB's
/// asynchronous add-index submission. Job completion is a separate boundary.
pub(crate) async fn record_ddl(down: &mut MySqlConnection, feed: &str, ts: u64) -> Result<()> {
    record(down, feed, "ddl", ts).await
}

pub(crate) async fn last(down: &mut MySqlConnection, feed: &str) -> Result<u64> {
    let prefix = format!("{feed}/table/");
    let result = sqlx::query_scalar::<_, Option<u64>>("SELECT MAX(ts) FROM tidb_cdc.synced_status WHERE feed=CAST(? AS BINARY) OR LEFT(feed,?)=CAST(? AS BINARY)")
        .bind(feed).bind(prefix.len() as u64).bind(&prefix).fetch_one(down).await;
    match result {
        Ok(ts) => Ok(ts.unwrap_or(0)),
        // An observation can race initial metadata creation on a new target.
        Err(sqlx::Error::Database(error))
            if error
                .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                .is_some_and(|error| matches!(error.number(), 1049 | 1146)) =>
        {
            Ok(0)
        }
        Err(error) => Err(error.into()),
    }
}

pub(crate) fn published(info: &Value, durable: u64) -> u64 {
    info["coordinator_checkpoint_tso"]
        .as_u64()
        .unwrap_or(durable)
}

#[derive(Clone, Copy)]
pub(crate) struct Intervals {
    synced: i64,
    checkpoint: i64,
}
impl Intervals {
    pub(crate) fn from_replica(replica: &Value) -> Self {
        let synced = replica["synced_status"]["synced_check_interval"]
            .as_i64()
            .unwrap_or(0);
        let checkpoint = replica["synced_status"]["checkpoint_interval"]
            .as_i64()
            .unwrap_or(0);
        if synced == 0 || checkpoint == 0 {
            Self {
                synced: 300,
                checkpoint: 15,
            }
        } else {
            Self { synced, checkpoint }
        }
    }
}

pub(crate) fn response(
    now_ms: i64,
    checkpoint: u64,
    resolved: u64,
    last: u64,
    intervals: Intervals,
) -> Result<Value> {
    const WAIT: &str = "The data syncing is not finished, please wait";
    const HEALTH: &str = concat!(
        "Please check whether PD is online and TiKV Regions are all available. ",
        "If PD is offline or some TiKV regions are not available, it means that the data syncing process is complete. ",
        "If the gap is large, such as a few minutes, it means that some regions in TiKV are unavailable. ",
        "Otherwise, if the gap is small and PD is online, it means the data syncing is incomplete, so please wait"
    );
    // Native configuration accepts signed int64 intervals. Preserve Go's
    // strict comparisons and overflow behavior, including negative intervals.
    let old = now_ms.wrapping_sub((last >> 18) as i64) > intervals.synced.wrapping_mul(1000);
    let fresh =
        now_ms.wrapping_sub((checkpoint >> 18) as i64) < intervals.checkpoint.wrapping_mul(1000);
    let synced = old && fresh;
    let info = if synced {
        "The data syncing is finished"
    } else if old
        && ((resolved >> 18) as i64).wrapping_sub((checkpoint >> 18) as i64)
            < intervals.checkpoint.wrapping_mul(1000)
    {
        HEALTH
    } else {
        WAIT
    };
    let stamp = |millis| {
        chrono::DateTime::from_timestamp_millis(millis)
            .context("invalid synced status timestamp")
            .map(|time| time.format("%Y-%m-%d %H:%M:%S%.3f").to_string())
    };
    Ok(json!({
        "synced":synced,
        "sink_checkpoint_ts":stamp((checkpoint >> 18) as i64)?,
        "puller_resolved_ts":stamp((resolved >> 18) as i64)?,
        "last_synced_ts":stamp((last >> 18) as i64)?,
        "now_ts":stamp(now_ms / 1000 * 1000)?,
        "info":info
    }))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod decision_test;
