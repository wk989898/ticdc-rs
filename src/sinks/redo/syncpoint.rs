//! Syncpoint barriers in online redo delivery; capture remains independent.
use super::{apply, archive::Meta};
use anyhow::{ensure, Context, Result};
use sqlx::{Connection, MySqlConnection};

fn initial(base: u64, spec: crate::syncpoint::Spec) -> u64 {
    let mut clock = crate::syncpoint::State::default();
    clock.configure(Some(spec));
    clock.begin(base, false);
    clock.frontier(u64::MAX)
}

fn resumed(
    base: u64,
    checkpoint: u64,
    spec: crate::syncpoint::Spec,
    last: Option<u64>,
    reset: Option<(u64, u64)>,
) -> Result<u64> {
    if let Some((through, next)) = reset {
        ensure!(
            through >= base
                && through <= checkpoint
                && next > through
                && next >= checkpoint
                && last.is_none_or(|p| p < next),
            "redo syncpoint reset is outside the delivered prefix"
        );
        return Ok(next);
    }
    Ok(last.map_or_else(
        || initial(base, spec),
        |p| crate::syncpoint::following(p, spec.interval_ns),
    ))
}

async fn save_reset(
    down: &mut MySqlConnection,
    id: &str,
    checkpoint: u64,
    next: u64,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    ensure!(
        next > checkpoint,
        "redo reset did not advance the producer clock"
    );
    let mut tx = down.begin().await?;
    let actual: u64 =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=? FOR UPDATE")
            .bind(id)
            .fetch_one(&mut *tx)
            .await?;
    ensure!(
        actual == checkpoint,
        "redo checkpoint changed during syncpoint reset"
    );
    sqlx::query("INSERT INTO tidb_cdc.redo_syncpoint_resets(id,through_ts,next_ts) VALUES(?,?,?) ON DUPLICATE KEY UPDATE through_ts=VALUES(through_ts),next_ts=VALUES(next_ts)")
        .bind(id).bind(checkpoint).bind(next).execute(&mut *tx).await?;
    if let Some(authority) = authority {
        authority.check().await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(super) struct Replay {
    spec: crate::syncpoint::Spec,
    pub next: u64,
    feed: String,
    identity: crate::ddl_ts::Identity,
    pool: std::sync::Arc<crate::sql_pool::Pool>,
    authority: crate::presence::Authority,
    marker: bool,
}
impl Replay {
    pub async fn open(
        meta: &Meta,
        down: &mut MySqlConnection,
        uri: &str,
        authority: Option<&crate::presence::Authority>,
        checkpoint: u64,
    ) -> Result<Option<Self>> {
        let Some(authority) = authority else {
            return Ok(None);
        };
        let spec: Option<crate::syncpoint::Spec> =
            serde_json::from_value(meta.capture["syncpoint"].clone())?;
        let Some(spec) = spec else {
            return Ok(None);
        };
        ensure!(
            spec.interval_ns >= 30_000_000_000 && spec.retention_ns >= 3_600_000_000_000,
            "invalid archived syncpoint configuration"
        );
        let feed = apply::session_feed(meta)?.to_owned();
        let parent = feed
            .rsplit_once("/redo/")
            .context("redo syncpoint owner has no managed parent")?
            .0;
        let identity = crate::ddl_ts::Identity::managed(Some(authority), parent, uri)?
            .context("redo syncpoint identity absent")?;
        sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_syncpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").execute(&mut *down).await?;
        sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_syncpoint_resets(id VARBINARY(128) PRIMARY KEY,through_ts BIGINT UNSIGNED NOT NULL,next_ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").execute(&mut *down).await?;
        let last: Option<u64> =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_syncpoints WHERE id=?")
                .bind(&meta.id)
                .fetch_optional(&mut *down)
                .await?;
        ensure!(
            last.is_none_or(|p| p >= meta.base && p <= checkpoint),
            "redo syncpoint cursor is outside the delivered prefix"
        );
        let reset = sqlx::query_as(
            "SELECT through_ts,next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?",
        )
        .bind(&meta.id)
        .fetch_optional(&mut *down)
        .await?;
        let next = resumed(meta.base, checkpoint, spec, last, reset)?;
        Ok(Some(Self {
            spec,
            next,
            feed,
            identity,
            pool: crate::sql_control::open(uri).await?,
            authority: authority.clone(),
            marker: crate::ddl_ts::enabled(uri)?,
        }))
    }

    pub async fn write(
        &mut self,
        down: &mut MySqlConnection,
        id: &str,
        checkpoint: u64,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        ensure!(
            checkpoint == self.next,
            "redo delivery skipped an unfinished syncpoint"
        );
        let reset = crate::syncpoint::redo_mapping(
            self.pool.clone(),
            &self.authority,
            self.identity.clone(),
            &self.feed,
            self.next,
            checkpoint,
            self.spec,
            self.marker,
            stop,
        )
        .await?;
        if let Some(next) = reset {
            save_reset(down, id, checkpoint, next, Some(&self.authority)).await?;
            self.next = next;
            return Ok(());
        }
        let mut tx = down.begin().await?;
        let actual: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.redo_checkpoints WHERE id=? FOR UPDATE")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            actual == checkpoint,
            "redo checkpoint changed during syncpoint writing"
        );
        sqlx::query("INSERT INTO tidb_cdc.redo_syncpoints VALUES(?,?) ON DUPLICATE KEY UPDATE ts=VALUES(ts)")
            .bind(id).bind(self.next).execute(&mut *tx).await?;
        sqlx::query("DELETE FROM tidb_cdc.redo_syncpoint_resets WHERE id=? AND next_ts<=?")
            .bind(id)
            .bind(self.next)
            .execute(&mut *tx)
            .await?;
        crate::syncpoint::retire_pending(&mut tx, &self.feed, self.next).await?;
        crate::synced_status::record(&mut tx, &super::apply::feed(id), "syncpoint", self.next)
            .await?;
        self.authority.check().await?;
        tx.commit().await?;
        self.next = crate::syncpoint::following(self.next, self.spec.interval_ns);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_persisted_reset_keeps_its_new_phase_across_a_cold_replay() {
        let spec = crate::syncpoint::Spec {
            interval_ns: 30_500_000_000,
            retention_ns: 3_600_000_000_000,
        };
        let base = 17_001 << 18;
        let first = 30_500 << 18;
        let dropped = 60_500 << 18;
        let next = 61_000 << 18;
        assert_eq!(
            super::resumed(base, dropped, spec, Some(first), None).unwrap(),
            dropped
        );
        for checkpoint in [dropped, dropped + 1, next] {
            assert_eq!(
                super::resumed(base, checkpoint, spec, Some(first), Some((dropped, next))).unwrap(),
                next
            );
        }
        for reset in [
            (base - 1, next),
            (next + 1, next),
            (dropped, dropped),
            (dropped, next - 1),
        ] {
            assert!(super::resumed(base, next, spec, Some(first), Some(reset)).is_err());
        }
        assert!(super::resumed(base, dropped, spec, Some(next), Some((dropped, next))).is_err());
    }

    #[tokio::test]
    #[ignore = "requires disposable REDO_SYNCPOINT_TEST_TARGET with TiDB or MySQL"]
    async fn real_reset_cursor_survives_reconnect_and_rejects_a_stale_checkpoint(
    ) -> anyhow::Result<()> {
        use sqlx::{Connection, Executor};
        let uri = std::env::var("REDO_SYNCPOINT_TEST_TARGET")?;
        let mut down = sqlx::MySqlConnection::connect(&uri).await?;
        down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .await?;
        down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").await?;
        down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_syncpoint_resets(id VARBINARY(128) PRIMARY KEY,through_ts BIGINT UNSIGNED NOT NULL,next_ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").await?;
        let id = format!("reset-test-{}", std::process::id());
        let point = 470_274_555_248_640_000u64;
        let next = point + (1000 << 18);
        sqlx::query("INSERT INTO tidb_cdc.redo_checkpoints VALUES(?,?)")
            .bind(&id)
            .bind(point)
            .execute(&mut down)
            .await?;
        super::save_reset(&mut down, &id, point, next, None).await?;
        down.close().await?;
        let mut down = sqlx::MySqlConnection::connect(&uri).await?;
        let saved: (u64, u64) = sqlx::query_as(
            "SELECT through_ts,next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?",
        )
        .bind(&id)
        .fetch_one(&mut down)
        .await?;
        assert_eq!(saved, (point, next));
        assert!(super::save_reset(&mut down, &id, point - 1, next + 1, None)
            .await
            .is_err());
        let unchanged: (u64, u64) = sqlx::query_as(
            "SELECT through_ts,next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?",
        )
        .bind(&id)
        .fetch_one(&mut down)
        .await?;
        assert_eq!(unchanged, saved);
        let mut tx = down.begin().await?;
        sqlx::query("DELETE FROM tidb_cdc.redo_syncpoint_resets WHERE id=?")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        tx.rollback().await?;
        let retained: u64 =
            sqlx::query_scalar("SELECT next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?")
                .bind(&id)
                .fetch_one(&mut down)
                .await?;
        assert_eq!(retained, next);
        sqlx::query("DELETE FROM tidb_cdc.redo_syncpoint_resets WHERE id=?")
            .bind(&id)
            .execute(&mut down)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.redo_checkpoints WHERE id=?")
            .bind(&id)
            .execute(&mut down)
            .await?;
        Ok(())
    }

    #[test]
    fn cold_redo_skips_native_points_rounded_before_the_capture_base() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/syncpoint-sequence-native.json"
        ))
        .unwrap();
        let mut checked = 0;
        let mut filtered = 0;
        for case in cases.as_array().unwrap() {
            if case["operation"] != "register"
                || case["skip"] != false
                || case["start"] != case["cursor"]
            {
                continue;
            }
            let base = case["start"].as_u64().unwrap();
            let point = super::initial(
                base,
                crate::syncpoint::Spec {
                    interval_ns: case["interval_ns"].as_u64().unwrap(),
                    retention_ns: 3_600_000_000_000,
                },
            );
            assert_eq!(Some(point), case["accepted"][0].as_u64(), "{case}");
            assert!(point >= base);
            checked += 1;
            filtered += usize::from(case["first"].as_u64().unwrap() < base);
        }
        assert_eq!(checked, 48);
        assert!(filtered > 0);
    }

    #[test]
    fn a_fractional_redo_barrier_resumes_from_the_reported_point_not_a_new_cold_alignment() {
        let interval = 30_500_000_000;
        let first = crate::syncpoint::boundary((17_001_u64 << 18) | 3, interval, false);
        assert_eq!(first, 30_500_u64 << 18);
        let next = crate::syncpoint::following(first, interval);
        assert_eq!(next, 60_500_u64 << 18);
        assert_ne!(next, crate::syncpoint::boundary(first, interval, true));
    }
}
