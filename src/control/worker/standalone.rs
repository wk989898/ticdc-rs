//! Single-table capture without a coordinator. The SQL session owns delivery,
//! while the source etcd stores a CAS-protected, post-flush frontier.
use super::*;
use sha2::{Digest, Sha256};
use std::time::Instant;

pub(crate) struct Standalone {
    store: crate::presence::ManifestStore,
    pub(super) saved: u64,
    flushed: Instant,
}

#[cfg(test)]
impl Standalone {
    // Use the same feed, sink and snapshot binding as a restarted worker.
    pub(crate) async fn for_test(config: &Config, feed: &str) -> Result<Self> {
        let pd = config.bound_pd().await?;
        let mut down = crate::sql_sink::connect(&config.downstream).await?;
        let state = Self::open(&mut down, &pd, feed).await?;
        down.close().await?;
        Ok(state)
    }

    pub(crate) async fn read_saved(&mut self) -> Result<u64> {
        Ok(self
            .store
            .load()
            .await?
            .map(|value| serde_json::from_slice(&value))
            .transpose()?
            .unwrap_or(0))
    }
}

pub(super) async fn claim(down: &mut MySqlConnection, feed: &str) -> Result<()> {
    let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
        .bind(crate::sql_session::name(feed))
        .fetch_one(down)
        .await?;
    ensure!(
        held == Some(1),
        "another worker owns standalone feed {feed}"
    );
    Ok(())
}

// No checkpoint is stored here. A fresh target must never inherit another
// server's progress even if both use the same hostname and database name.
pub(crate) async fn sink_identity(down: &mut MySqlConnection) -> Result<uuid::Uuid> {
    sqlx::query("CREATE TABLE IF NOT EXISTS tidb_cdc.sink_identity (id TINYINT PRIMARY KEY,token VARCHAR(36) NOT NULL) ENGINE=InnoDB")
        .execute(&mut *down).await?;
    let read = "SELECT token FROM tidb_cdc.sink_identity WHERE id=1";
    if let Some(token) = sqlx::query_scalar::<_, String>(read)
        .fetch_optional(&mut *down)
        .await?
    {
        return Ok(token.parse()?);
    }
    sqlx::query("INSERT IGNORE INTO tidb_cdc.sink_identity VALUES(1,?)")
        .bind(uuid::Uuid::new_v4().to_string())
        .execute(&mut *down)
        .await?;
    let token: String = sqlx::query_scalar(read).fetch_one(down).await?;
    Ok(token.parse()?)
}

impl Standalone {
    pub(super) async fn open(
        down: &mut MySqlConnection,
        pd: &source::Pd,
        feed: &str,
    ) -> Result<Self> {
        let target = sink_identity(down).await?;
        let baseline: Option<u64> =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.snapshots WHERE feed=?")
                .bind(feed)
                .fetch_optional(down)
                .await?;
        let id = Sha256::digest(serde_json::to_vec(&(feed, target.as_bytes(), baseline))?);
        let key = format!("/tidb/ticdc-rs/standalone/{id:x}").into_bytes();
        let mut store = crate::presence::ManifestStore::standalone(pd, key).await?;
        let saved = store
            .load()
            .await?
            .map(|v| serde_json::from_slice(&v))
            .transpose()?
            .unwrap_or(0);
        Ok(Self {
            store,
            saved,
            flushed: Instant::now(),
        })
    }

    pub(crate) async fn persist(&mut self, ts: u64, force: bool) -> Result<()> {
        if ts > self.saved && (force || self.flushed.elapsed() >= Duration::from_secs(1)) {
            self.store.commit(serde_json::to_vec(&ts)?).await?;
            self.saved = ts;
            self.flushed = Instant::now();
        }
        Ok(())
    }
}
