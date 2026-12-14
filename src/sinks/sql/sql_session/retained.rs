//! A role may remain on an idle physical connection. This record is only a
//! lookup hint: every reuse reads current SQL ownership and checks authority.
use super::*;
use sqlx::FromRow;
use std::sync::LazyLock;

const ROLE_COLUMNS: &str = "CONNECTION_ID(),VERSION(),c.token,CAST(IS_USED_LOCK(?) AS UNSIGNED),CAST(IS_USED_LOCK(CONCAT('ticdc-rs-session:',LEFT(SHA2(c.token,256),40))) AS UNSIGNED)";
const ROLE_FILTER: &str = "FROM tidb_cdc.worker_sessions s JOIN tidb_cdc.worker_connections c ON c.feed=s.feed AND c.token=s.token AND c.etcd_cluster=s.etcd_cluster AND c.epoch=s.epoch AND c.session_id=s.session_id WHERE s.feed=? AND s.etcd_cluster=? AND s.epoch=? AND s.session_id=CONNECTION_ID()";
static ROLE: LazyLock<String> = LazyLock::new(|| format!("SELECT {ROLE_COLUMNS} {ROLE_FILTER}"));
static ROLE_AND_TARGET: LazyLock<String> = LazyLock::new(|| {
    format!("SELECT {ROLE_COLUMNS},(SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id') {ROLE_FILTER}")
});

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HeldRole {
    pub(crate) key: String,
    connection: u64,
    cluster: u64,
    epoch: u64,
    token: Vec<u8>,
}

fn error_number(error: &sqlx::Error) -> Option<u16> {
    error
        .as_database_error()?
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .map(sqlx::mysql::MySqlDatabaseError::number)
}

fn missing(error: &sqlx::Error) -> bool {
    matches!(error_number(error), Some(1049 | 1146 | 8113))
}

impl HeldRole {
    pub(crate) async fn release(self, down: &mut MySqlConnection) -> Result<()> {
        sqlx::query("SELECT RELEASE_LOCK(?)")
            .bind(witness_name(&self.token))
            .execute(&mut *down)
            .await?;
        // Dropped metadata must not prevent releasing the physical role lock.
        let removed = sqlx::query("DELETE FROM tidb_cdc.worker_connections WHERE feed=? AND token=? AND session_id=CONNECTION_ID()")
            .bind(self.key.as_bytes()).bind(&self.token).execute(&mut *down).await;
        sqlx::query("SELECT RELEASE_LOCK(?)")
            .bind(name(&self.key))
            .execute(down)
            .await?;
        if let Err(error) = removed {
            if !missing(&error) {
                return Err(error.into());
            }
        }
        Ok(())
    }
}

async fn read(
    down: &mut MySqlConnection,
    authority: &Authority,
    feed: &str,
    source: Option<u64>,
) -> Result<Option<HeldRole>> {
    // TiDB reports 1 for a used named lock. The hint never leaves its original
    // socket, and no generic borrower receives that socket without releasing
    // its locks. The fresh physical ID and unique token prevent socket/ID reuse
    // from turning this liveness observation into ownership of another session.
    type RoleRow = (u64, String, Vec<u8>, Option<u64>, Option<u64>);
    let query = if source.is_some() {
        &*ROLE_AND_TARGET
    } else {
        &*ROLE
    };
    let row = sqlx::query(query)
        .bind(name(feed))
        .bind(feed.as_bytes())
        .bind(authority.etcd_cluster)
        .bind(authority.epoch)
        .fetch_optional(down)
        .await;
    let row = match row {
        Ok(row) => row,
        Err(error) if missing(&error) => return Ok(None),
        // A SQL user can hold roles without being allowed to read mysql.tidb.
        // Retry the original independent checks in that case.
        Err(error)
            if source.is_some()
                && matches!(error_number(&error), Some(1044 | 1142 | 1143 | 1227)) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    let Some(row) = row else {
        return Ok(None);
    };
    if let Some(source) = source {
        let target: Option<String> = row.try_get(5)?;
        crate::resume::check_target_id(target.as_deref(), source)?;
    }
    let (connection, version, token, role, witness) = RoleRow::from_row(&row)?;
    let live = |owner: Option<u64>| {
        owner.is_some_and(|owner| owner != 0 && (version.contains("TiDB") || owner == connection))
    };
    if token.len() != 16 || !live(role) || !live(witness) {
        return Ok(None);
    }
    Ok(Some(HeldRole {
        key: feed.into(),
        connection,
        cluster: authority.etcd_cluster,
        epoch: authority.epoch,
        token,
    }))
}

pub(crate) async fn claim_retained(
    down: &mut MySqlConnection,
    authority: &Authority,
    feed: &str,
    source: u64,
    held: Option<HeldRole>,
) -> Result<u64> {
    authority.check().await?;
    ensure!(
        feed.contains(":managed:") && feed.len() <= 512,
        "invalid managed SQL session key"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        if let Some(held) = held.as_ref().filter(|held| {
            held.key == feed
                && held.cluster == authority.etcd_cluster
                && held.epoch == authority.epoch
        }) {
            if down.server_version_text().contains("TiDB")
                && read(down, authority, feed, Some(source)).await?.as_ref() == Some(held)
            {
                authority.check().await?;
                return Ok(held.connection);
            }
        }
        crate::resume::check_target(down, source).await?;
        if let Some(held) = held {
            if held.key == feed
                && held.cluster == authority.etcd_cluster
                && held.epoch == authority.epoch
                && read(down, authority, feed, None).await?.as_ref() == Some(&held)
            {
                authority.check().await?;
                return Ok(held.connection);
            }
            held.release(down).await?;
        }
        acquire(down, authority, feed).await
    })
    .await
    .context("retained SQL worker session did not drain before takeover")?
}

/// Read the actual registration after the writer has committed. A retry may
/// have replaced the socket and claimed a new token, so an initial hint cannot
/// be returned blindly to the pool.
pub(crate) async fn retain(
    down: &mut MySqlConnection,
    authority: &Authority,
    feed: &str,
) -> Result<HeldRole> {
    authority.check().await?;
    read(down, authority, feed, None)
        .await?
        .context("SQL role changed before returning its physical connection")
}

#[cfg(test)]
#[path = "retained/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "retained/idle_test.rs"]
mod idle_test;
