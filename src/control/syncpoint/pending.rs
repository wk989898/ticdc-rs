//! A prefix acknowledged before block writing survives routing or owner loss.
use super::*;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct Pending {
    pub ts: u64,
    pub finished: bool,
    #[serde(default)]
    pub sink_started: bool,
}
impl Pending {
    pub fn merge(self, entry: crate::ddl_ts::Recovery) -> crate::ddl_ts::Recovery {
        if self.ts > entry.ts as u64 || self.ts == entry.ts as u64 && self.finished {
            crate::ddl_ts::Recovery {
                ts: self.ts as i64,
                skip_syncpoint: self.finished,
                skip_dml: false,
            }
        } else {
            entry
        }
    }
}

pub(crate) async fn load(down: &mut MySqlConnection, feed: &str) -> Result<Option<Pending>> {
    let row: std::result::Result<Option<(u64, bool, bool)>, _> = sqlx::query_as(
        "SELECT ts,finished,sink_started FROM tidb_cdc.pending_syncpoints WHERE feed=?",
    )
    .bind(feed)
    .fetch_optional(down)
    .await;
    match row {
        Ok(row) => row
            .map(|(ts, finished, sink_started)| {
                ensure!(ts <= i64::MAX as u64, "invalid pending syncpoint timestamp");
                Ok(Pending {
                    ts,
                    finished,
                    sink_started,
                })
            })
            .transpose(),
        Err(error)
            if error
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .is_some_and(|e| matches!(e.number(), 1049 | 1146)) =>
        {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn save(delivery: &Delivery, checkpoint: u64, finished: bool) -> Result<()> {
    if !delivery.pending {
        return Ok(());
    }
    let mut session = crate::sql_control::Session::open(
        delivery.pool.clone(),
        delivery.authority.as_ref(),
        &delivery.feed,
        format!("{}/syncpoint-pending", delivery.feed),
    )
    .await?;
    let mut tx = session.begin().await?;
    let existing: Option<(u64, bool, bool)> = sqlx::query_as(
        "SELECT ts,finished,sink_started FROM tidb_cdc.pending_syncpoints WHERE feed=? FOR UPDATE",
    )
    .bind(&delivery.feed)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((ts, done, started)) = existing {
        ensure!(
            ts == delivery.ts || ts <= checkpoint || ts < delivery.ts && (done || started),
            "another syncpoint is still pending"
        );
    }
    let finished = finished || existing.is_some_and(|(ts, done, _)| ts == delivery.ts && done);
    let sink_started =
        finished || existing.is_some_and(|(ts, _, started)| ts == delivery.ts && started);
    sqlx::query("INSERT INTO tidb_cdc.pending_syncpoints(feed,ts,finished,sink_started) VALUES(?,?,?,?) ON DUPLICATE KEY UPDATE ts=VALUES(ts),finished=VALUES(finished),sink_started=VALUES(sink_started)")
        .bind(&delivery.feed).bind(delivery.ts).bind(finished).bind(sink_started).execute(&mut *tx).await?;
    if finished {
        if let Some(feed) = &delivery.event_feed {
            crate::synced_status::record(&mut tx, feed, "syncpoint", delivery.ts).await?;
        }
    }
    if let Some(authority) = &delivery.authority {
        authority.check().await?;
    }
    tx.commit().await?;
    session.finish().await?;
    Ok(())
}

pub(crate) async fn retire(down: &mut MySqlConnection, feed: &str, through: u64) -> Result<()> {
    // This shares the root checkpoint transaction. Disabling syncpoint may
    // retire an unwritten mapping, but still retains its acknowledged DML prefix.
    sqlx::query("DELETE FROM tidb_cdc.pending_syncpoints WHERE feed=? AND ts<=?")
        .bind(feed)
        .bind(through)
        .execute(down)
        .await?;
    Ok(())
}
