//! A prefix acknowledged before block writing survives routing or owner loss.
use super::*;
use crate::presence::{Authority, ManifestStore};

#[derive(Clone)]
pub(super) enum Store {
    Sql,
    Native(Box<ManifestStore>),
    #[cfg(test)]
    Disabled,
}

impl Store {
    pub(super) fn sql_feed<'a>(&self, feed: &'a str) -> Option<&'a str> {
        matches!(self, Self::Sql).then_some(feed)
    }
}

// Keep frequent syncpoint updates independent from the compressed catalog.
// The catalog key includes the changefeed generation. Both stores fence
// writes with the maintainer assignment and their last observed revision.
pub(super) fn native_store(
    progress: Option<&crate::server::SqlProgress>,
    authority: Option<&Authority>,
    feed: &str,
) -> Result<ManifestStore> {
    let key = progress.context("missing SQL progress")?.catalog_key(feed);
    Ok(authority
        .context("missing SQL owner")?
        .checkpoint_store(&format!("{key}/syncpoint")))
}

pub(super) async fn read_native(store: &mut ManifestStore) -> Result<Option<Pending>> {
    let Some(bytes) = store.load().await? else {
        return Ok(None);
    };
    let pending: Pending = serde_json::from_slice(&bytes)?;
    ensure!(
        (1..=i64::MAX as u64).contains(&pending.ts),
        "invalid pending syncpoint timestamp"
    );
    Ok(Some(pending))
}

pub(crate) async fn native_pending(
    config: &crate::worker::Config,
    feed: &str,
) -> Result<Option<Pending>> {
    let mut store = native_store(
        config.sql_progress.as_ref(),
        config.authority.as_ref(),
        feed,
    )?;
    read_native(&mut store).await
}

pub(crate) async fn clear_native(config: &crate::worker::Config, feed: &str) -> Result<()> {
    let mut store = native_store(
        config.sql_progress.as_ref(),
        config.authority.as_ref(),
        feed,
    )?;
    if store.load().await?.is_some() {
        store.clear().await?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct Pending {
    pub ts: u64,
    pub finished: bool,
    #[serde(default)]
    pub sink_started: bool,
}
impl Pending {
    fn next(previous: Option<Self>, checkpoint: u64, ts: u64, finished: bool) -> Result<Self> {
        ensure!(
            (1..=i64::MAX as u64).contains(&ts),
            "invalid pending syncpoint timestamp"
        );
        if let Some(old) = previous {
            ensure!(
                old.ts == ts
                    || old.ts <= checkpoint
                    || old.ts < ts && (old.finished || old.sink_started),
                "another syncpoint is still pending"
            );
        }
        let same = previous.filter(|old| old.ts == ts);
        let finished = finished || same.is_some_and(|old| old.finished);
        Ok(Self {
            ts,
            finished,
            sink_started: finished || same.is_some_and(|old| old.sink_started),
        })
    }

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
    match &delivery.pending {
        Store::Native(store) => {
            let mut store = store.as_ref().clone();
            let previous = read_native(&mut store).await?;
            let pending = Pending::next(previous, checkpoint, delivery.ts, finished)?;
            return store.commit(serde_json::to_vec(&pending)?).await;
        }
        Store::Sql => {}
        #[cfg(test)]
        Store::Disabled => return Ok(()),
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
    let previous = existing.map(|(ts, finished, sink_started)| Pending {
        ts,
        finished,
        sink_started,
    });
    let Pending {
        finished,
        sink_started,
        ..
    } = Pending::next(previous, checkpoint, delivery.ts, finished)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_prefix_survives_retry_until_finished_or_checkpointed() {
        let point = Pending::next(None, 40, 50, false).unwrap();
        let encoded = serde_json::to_vec(&point).unwrap();
        let restored = Some(serde_json::from_slice(&encoded).unwrap());
        assert!(Pending::next(restored, 40, 60, false).is_err());
        assert!(Pending::next(restored, 40, 45, false).is_err());
        assert!(Pending::next(restored, 50, 60, false).is_ok());
        let done = Pending::next(restored, 40, 50, true).unwrap();
        let replay = Pending::next(Some(done), 40, 50, false).unwrap();
        assert!(replay.finished && replay.sink_started);
        assert!(replay.merge(Default::default()).skip_syncpoint);
        let next = Pending::next(Some(replay), 40, 60, false).unwrap();
        assert!(!next.finished && !next.sink_started);
        assert!(Pending::next(Some(next), 40, u64::MAX, true).is_err());
    }
}
