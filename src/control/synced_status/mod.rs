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

/// A checkpoint override resets decoding progress, but leaves the durable
/// delivery frontier of each writer intact.
pub(crate) async fn delivered_ddl(down: &mut MySqlConnection, feed: &str, ts: u64) -> Result<bool> {
    let last: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.synced_status WHERE feed=? AND writer='ddl'")
            .bind(feed)
            .fetch_optional(down)
            .await?;
    Ok(last.is_some_and(|last| last >= ts))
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
    // Native configuration accepts signed int64 intervals. Preserve TiCDC's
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
mod tests {
    use super::*;
    use sqlx::{Connection, Executor};
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires a disposable SQL target through SYNCED_WITNESS_TEST_TARGET"]
    async fn real_activity_witness_is_atomic_monotonic_and_does_not_serialize_writers() {
        let uri = std::env::var("SYNCED_WITNESS_TEST_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let feed = format!("synced-witness-{}", uuid::Uuid::new_v4());
        let table = format!("tidb_cdc.synced_probe_{}", uuid::Uuid::new_v4().simple());
        down.execute(format!("CREATE TABLE {table}(id INT PRIMARY KEY)").as_str())
            .await
            .unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 0);
        record(&mut down, &feed, "idle", 0).await.unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.synced_status WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(count, 0, "idle progress must not invent a delivered event");

        let mut tx = down.begin().await.unwrap();
        tx.execute(format!("INSERT INTO {table} VALUES(1)").as_str())
            .await
            .unwrap();
        record(&mut tx, &feed, "writer-1", 20).await.unwrap();
        tx.rollback().await.unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 0);
        let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(&mut down)
            .await
            .unwrap();
        assert_eq!(count, 0, "data and activity must roll back together");

        let mut tx = down.begin().await.unwrap();
        tx.execute(format!("INSERT INTO {table} VALUES(1)").as_str())
            .await
            .unwrap();
        record(&mut tx, &feed, "writer-1", 20).await.unwrap();
        tx.commit().await.unwrap();
        down.close().await.unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        assert_eq!(
            last(&mut down, &feed).await.unwrap(),
            20,
            "fresh connections recover committed activity"
        );
        record(&mut down, &feed, "writer-1", 10).await.unwrap();
        record(&mut down, &feed, "writer-2", 15).await.unwrap();
        record(&mut down, &format!("{feed}x"), "writer-3", 1000)
            .await
            .unwrap();
        assert_eq!(
            last(&mut down, &feed).await.unwrap(),
            20,
            "late ACKs and feed-name prefixes cannot move activity"
        );
        let child = format!("{feed}/table/37");
        record(&mut down, &child, "span/a", 30).await.unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 30);

        let mut peer = crate::sql_sink::connect(&uri).await.unwrap();
        let new_feed = format!("{feed}-first-inserts");
        let mut first = down.begin().await.unwrap();
        record(&mut first, &new_feed, "first-a", 100).await.unwrap();
        let mut next = peer.begin().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            record(&mut next, &new_feed, "first-b", 200).await.unwrap();
            next.commit().await.unwrap();
        })
        .await
        .expect("first inserts for independent writers must not share a lock");
        first.rollback().await.unwrap();
        assert_eq!(last(&mut down, &new_feed).await.unwrap(), 200);

        let mut held = down.begin().await.unwrap();
        record(&mut held, &feed, "writer-1", 40).await.unwrap();
        let mut other = peer.begin().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            record(&mut other, &feed, "writer-2", 50).await.unwrap();
            other.commit().await.unwrap();
        })
        .await
        .expect("an unrelated writer must commit while writer-1's witness is locked");
        held.rollback().await.unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 50);

        // Native WriteBlockEvent calls PostFlush after an asynchronous index is
        // accepted. Building that index later is not a second sink event.
        sqlx::query("INSERT INTO tidb_cdc.ddl_jobs(feed,ts,query_hash,query_text,db_name,table_name,job_floor,session_id,index_names,submitted,done) VALUES(?,70,REPEAT('a',32),'ALTER TABLE t ADD INDEX i(id)','test','t',0,0,'[]',TRUE,FALSE)")
        .bind(&feed).execute(&mut down).await.unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 50);
        record_ddl(&mut down, &feed, 70).await.unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 70);
        sqlx::query("UPDATE tidb_cdc.ddl_jobs SET done=TRUE WHERE feed=? AND ts=70")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 70);
        record_ddl(&mut down, &feed, 80).await.unwrap();
        assert_eq!(last(&mut down, &feed).await.unwrap(), 80);

        // Keep the fixture's durable rows until its target is archived by the
        // driver; they are evidence for both commit and rollback observations.
        println!(
            "SYNCED_WITNESS_RECEIPT {}",
            serde_json::json!({
                "feed":feed,"table":table,"last_synced_tso":80,
                "checks":["idle-zero","rollback-data-and-witness","commit-and-reconnect","monotonic-late-ack","exact-feed-prefix","child-aggregation","independent-writer-locks","independent-first-inserts","async-ddl-accepted-postflush","async-job-completion-is-not-another-event","synchronous-ddl-completion"]
            })
        );
    }
}

#[cfg(test)]
mod decision_test {
    use super::*;

    #[test]
    fn native_synced_decision_matches_exact_thresholds_and_time_format() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/synced-status-native.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 498);
        for case in cases {
            let input = &case["input"];
            let intervals = Intervals::from_replica(&json!({"synced_status":{
                "synced_check_interval":input["synced_interval"],
                "checkpoint_interval":input["checkpoint_interval"]
            }}));
            let actual = response(
                input["now_ms"].as_i64().unwrap(),
                input["checkpoint_tso"].as_u64().unwrap(),
                input["source_resolved_tso"].as_u64().unwrap(),
                input["last_synced_tso"].as_u64().unwrap(),
                intervals,
            )
            .unwrap();
            assert_eq!(actual, case["expected"], "{}", input["name"]);
        }
    }
}
