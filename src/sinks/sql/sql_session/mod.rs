//! A managed SQL worker holds a named lock on its actual data connection.
//! The persistent election revision prevents stale claimants from killing a
//! newer lock holder. Claim before opening the worker, and on every reconnect.
use crate::presence::Authority;
use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use sqlx::{mysql::MySqlPoolOptions, Executor, MySqlConnection, MySqlPool, Row};
use std::time::Duration;

mod cohort;
mod retained;
pub(crate) use cohort::{claim_control, release_control};
pub(crate) use retained::{claim_retained, retain, HeldRole};

pub(crate) fn name(feed: &str) -> String {
    let hash = format!("{:x}", Sha256::digest(feed.as_bytes()));
    format!("ticdc-rs:{}", &hash[..40])
}

#[derive(Clone, Copy)]
pub(crate) enum Role {
    Control,
    Registry,
    DdlGate,
}
impl Role {
    pub(crate) fn key(self, feed: &str) -> String {
        format!(
            "{feed}/{}",
            match self {
                Self::Control => "control",
                Self::Registry => "registry",
                Self::DdlGate => "ddl-gate",
            }
        )
    }
}

/// A pool may silently replace a killed connection. Every replacement must
/// prove current ownership before executing any registry statement.
pub(crate) async fn registry_pool(
    downstream: &str,
    feed: &str,
    authority: Option<&Authority>,
) -> Result<MySqlPool> {
    let options = MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(5));
    let authority = authority.cloned();
    let key = Role::Registry.key(feed);
    let mode = crate::sql_sink::transaction_mode(downstream)?;
    let options = options.after_connect(move |connection, _| {
        let authority = authority.clone();
        let key = key.clone();
        let mode = mode.clone();
        Box::pin(async move {
            crate::sql_sink::write_session(connection, &mode).await?;
            claim(connection, authority.as_ref(), &key, None)
                .await
                .map_err(|error| {
                    sqlx::Error::Protocol(format!("SQL registry ownership: {error:#}"))
                })
        })
    });
    Ok(options.connect_lazy_with(crate::sql_sink::pool_options(downstream).await?))
}

pub(crate) async fn claim(
    down: &mut MySqlConnection,
    authority: Option<&Authority>,
    feed: &str,
    source: Option<u64>,
) -> Result<()> {
    claim_with_id(down, authority, feed, source)
        .await
        .map(|_| ())
}

/// Return the fresh physical ID registered by this claim, while its witness
/// and role locks remain held. Callers need no second identity query for status.
pub(crate) async fn claim_with_id(
    down: &mut MySqlConnection,
    authority: Option<&Authority>,
    feed: &str,
    source: Option<u64>,
) -> Result<Option<u64>> {
    let Some(authority) = authority else {
        return Ok(None);
    };
    authority.check().await?;
    ensure!(
        feed.contains(":managed:") && feed.len() <= 512,
        "invalid managed SQL session key"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        if let Some(source) = source {
            crate::resume::check_target(down, source).await?;
        }
        acquire(down, authority, feed).await
    })
    .await
    .context("previous SQL worker session did not drain before takeover")?
    .map(Some)
}

/// Fence a separate DDL connection without retaining its locks on the metadata
/// connection. Keep the epoch row: a delayed older claimant must still fail.
pub(crate) async fn fence_ddl(
    down: &mut MySqlConnection,
    authority: Option<&Authority>,
    feed: &str,
    accepted: &[u64],
) -> Result<()> {
    if authority.is_none() {
        return Ok(());
    }
    let mut gate = claim_ddl_gate(down, authority, feed).await?;
    let admission = gate.as_ref().map(|gate| &gate.authority);
    // Submission registers its per-job role while holding this gate. Once
    // fenced, no delayed old client can register a role after this scan.
    let legacy = format!("{feed}/ddl");
    let prefix = format!("{legacy}/");
    let connections: Vec<(String, u64)> = sqlx::query_as("SELECT CAST(feed AS CHAR),session_id FROM tidb_cdc.worker_connections WHERE feed=? OR LEFT(feed,?)=?")
        .bind(legacy.as_bytes()).bind(prefix.len() as u64).bind(prefix.as_bytes()).fetch_all(&mut *down).await?;
    let mut keys = connections
        .iter()
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    keys.push(legacy);
    keys.sort();
    keys.dedup();
    for key in keys {
        if connections
            .iter()
            .any(|(k, id)| k == &key && accepted.contains(id))
        {
            continue;
        }
        claim(down, admission, &key, None).await?;
        release(down, &key).await?;
    }
    release_ddl_gate(down, feed, &mut gate).await
}

pub(crate) async fn claim_ddl_gate(
    down: &mut MySqlConnection,
    authority: Option<&Authority>,
    feed: &str,
) -> Result<Option<crate::presence::Admission>> {
    let Some(authority) = authority else {
        return Ok(None);
    };
    let role = Role::DdlGate.key(feed);
    let admission = authority.admit(&role).await?;
    claim(down, Some(&admission.authority), &role, None).await?;
    Ok(Some(admission))
}

pub(crate) async fn release_ddl_gate(
    down: &mut MySqlConnection,
    feed: &str,
    gate: &mut Option<crate::presence::Admission>,
) -> Result<()> {
    if let Some(mut admission) = gate.take() {
        release(down, &Role::DdlGate.key(feed)).await?;
        admission.close().await;
    }
    Ok(())
}

/// Release only this role's lock and witness; the durable epoch remains.
pub(crate) async fn release(down: &mut MySqlConnection, key: &str) -> Result<()> {
    let tokens: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT token FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=CONNECTION_ID()",
    )
    .bind(key.as_bytes())
    .fetch_all(&mut *down)
    .await?;
    for token in tokens {
        sqlx::query("SELECT RELEASE_LOCK(?)")
            .bind(witness_name(&token))
            .execute(&mut *down)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.worker_connections WHERE feed=? AND token=?")
            .bind(key.as_bytes())
            .bind(token)
            .execute(&mut *down)
            .await?;
    }
    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(name(key))
        .execute(down)
        .await?;
    Ok(())
}

/// Read metadata presence and identity in one fresh statement. No server fact,
/// ownership or liveness result survives this call. Missing objects use the
/// original creation path, including its fresh table scan after database creation.
async fn prepare(down: &mut MySqlConnection) -> Result<(u64, String)> {
    // Name resolution checks both tables without scanning virtual schema
    // tables or reading a worker's rows. Identity is still read on every call.
    let fresh: std::result::Result<(u64, String, Option<i64>, Option<i64>), sqlx::Error> = sqlx::query_as(
        "SELECT CONNECTION_ID(),VERSION(),(SELECT 1 FROM tidb_cdc.worker_sessions LIMIT 0),(SELECT 1 FROM tidb_cdc.worker_connections LIMIT 0)",
    ).fetch_one(&mut *down).await;
    match fresh {
        Ok((connection, version, _, _)) => Ok((connection, version)),
        Err(error)
            if error.as_database_error().is_some_and(|error| {
                error
                    .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
                    .is_some_and(|error| matches!(error.number(), 1049 | 1146 | 8113))
            }) =>
        {
            prepare_metadata(down).await
        }
        Err(error) => Err(error.into()),
    }
}

// Cold creation and invalidated metadata plans retain the original presence
// check and creation sequence. Other query errors never enter this path.
async fn prepare_metadata(down: &mut MySqlConnection) -> Result<(u64, String)> {
    let rows: Vec<(u64, String, String)> = sqlx::query_as(
        "SELECT CONNECTION_ID(),VERSION(),CAST(SCHEMA_NAME AS CHAR) FROM information_schema.schemata WHERE SCHEMA_NAME='tidb_cdc' UNION ALL SELECT CONNECTION_ID(),VERSION(),CAST(TABLE_NAME AS CHAR) FROM information_schema.tables WHERE TABLE_SCHEMA='tidb_cdc' AND TABLE_NAME IN ('worker_sessions','worker_connections')",
    )
    .fetch_all(&mut *down)
    .await?;
    if ["tidb_cdc", "worker_sessions", "worker_connections"]
        .iter()
        .all(|name| rows.iter().any(|row| row.2 == *name))
    {
        let (connection, version, _) = &rows[0];
        ensure!(
            rows.iter()
                .all(|row| row.0 == *connection && row.1 == *version),
            "SQL claim identity changed within its metadata statement"
        );
        return Ok((*connection, version.clone()));
    }
    crate::sql_metadata::ensure(down, &[
        ("worker_sessions","CREATE TABLE IF NOT EXISTS tidb_cdc.worker_sessions (feed VARBINARY(512) PRIMARY KEY, etcd_cluster BIGINT UNSIGNED NOT NULL, epoch BIGINT UNSIGNED NOT NULL, session_id BIGINT UNSIGNED NOT NULL, token BINARY(16) NOT NULL)"),
        ("worker_connections","CREATE TABLE IF NOT EXISTS tidb_cdc.worker_connections (feed VARBINARY(512) NOT NULL, token BINARY(16) NOT NULL, etcd_cluster BIGINT UNSIGNED NOT NULL, epoch BIGINT UNSIGNED NOT NULL, session_id BIGINT UNSIGNED NOT NULL, PRIMARY KEY(feed,token))"),
    ]).await?;
    // Creation may have raced another claimant. Re-read identity after that
    // path, immediately before registering this connection's unique witness.
    Ok(sqlx::query_as("SELECT CONNECTION_ID(),VERSION()")
        .fetch_one(down)
        .await?)
}

async fn acquire(down: &mut MySqlConnection, authority: &Authority, feed: &str) -> Result<u64> {
    let (connection, version) = prepare(down).await?;
    let lock = name(feed);
    let token = uuid::Uuid::new_v4();
    sqlx::query("INSERT IGNORE INTO tidb_cdc.worker_sessions VALUES(?,?,0,0,?)")
        .bind(feed.as_bytes())
        .bind(authority.etcd_cluster)
        .bind([0u8; 16].as_slice())
        .execute(&mut *down)
        .await?;

    let witness = witness_name(token.as_bytes());
    let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
        .bind(&witness)
        .fetch_one(&mut *down)
        .await?;
    ensure!(held == Some(1), "cannot acquire unique SQL session witness");
    sqlx::query("INSERT INTO tidb_cdc.worker_connections VALUES(?,?,?,?,?)")
        .bind(feed.as_bytes())
        .bind(token.as_bytes().as_slice())
        .bind(authority.etcd_cluster)
        .bind(authority.epoch)
        .bind(connection)
        .execute(&mut *down)
        .await?;
    loop {
        let updated = sqlx::query("UPDATE tidb_cdc.worker_sessions SET epoch=?,session_id=?,token=? WHERE feed=? AND etcd_cluster=? AND epoch<=?")
            .bind(authority.epoch).bind(connection).bind(token.as_bytes().as_slice())
            .bind(feed.as_bytes()).bind(authority.etcd_cluster).bind(authority.epoch)
            .execute(&mut *down).await?;
        if updated.rows_affected() == 0 {
            confirm(down, authority, feed, token.as_bytes()).await?;
        }
        let candidates = sqlx::query("SELECT token,etcd_cluster,epoch,session_id FROM tidb_cdc.worker_connections WHERE feed=? AND token<>? AND epoch<=?")
            .bind(feed.as_bytes()).bind(token.as_bytes().as_slice()).bind(authority.epoch)
            .fetch_all(&mut *down).await?;
        for row in candidates {
            let other: Vec<u8> = row.try_get("token")?;
            ensure!(
                other.len() == 16
                    && row.try_get::<u64, _>("etcd_cluster")? == authority.etcd_cluster,
                "invalid SQL worker connection registration"
            );
            let witness = witness_name(&other);
            let holder: u64 = row.try_get("session_id")?;
            if let Some(owner) = used(down, &witness).await? {
                // TiDB v8.5.8 IS_USED_LOCK returns 1, not CONNECTION_ID.
                // A unique per-connection witness proves a registration is
                // still live; stale rows after a SQL restart cannot authorize
                // killing an unrelated connection with a reused numeric ID.
                ensure!(
                    holder != connection && (version.contains("TiDB") || owner == holder),
                    "SQL session witness differs from its registered connection"
                );
                confirm(down, authority, feed, token.as_bytes()).await?;
                let result = down
                    .execute(
                        format!(
                            "KILL {} {holder}",
                            if version.contains("TiDB") {
                                "TIDB"
                            } else {
                                "CONNECTION"
                            }
                        )
                        .as_str(),
                    )
                    .await;
                if let Err(error) = result {
                    let number = error
                        .as_database_error()
                        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .map(|e| e.number());
                    if number != Some(1094) {
                        return Err(error.into());
                    }
                }
                // KILL's acknowledgement alone does not prove DML/DDL stopped.
                while used(down, &witness).await?.is_some() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            sqlx::query("DELETE FROM tidb_cdc.worker_connections WHERE feed=? AND token=?")
                .bind(feed.as_bytes())
                .bind(&other)
                .execute(&mut *down)
                .await?;
        }
        let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
            .bind(&lock)
            .fetch_one(&mut *down)
            .await?;
        if acquired == Some(1) {
            confirm(down, authority, feed, token.as_bytes()).await?;
            authority.check().await?;
            return Ok(connection);
        }
        ensure!(
            acquired == Some(0),
            "SQL target does not support session advisory locks"
        );
        authority.check().await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn witness_name(token: &[u8]) -> String {
    let hash = format!("{:x}", Sha256::digest(token));
    format!("ticdc-rs-session:{}", &hash[..40])
}

async fn used(down: &mut MySqlConnection, lock: &str) -> Result<Option<u64>> {
    // TiDB changes the result's signedness when a previously held lock becomes
    // NULL. Keep prepared-statement metadata stable across that transition.
    let owner: Option<u64> = sqlx::query_scalar("SELECT CAST(IS_USED_LOCK(?) AS UNSIGNED)")
        .bind(lock)
        .fetch_one(down)
        .await?;
    Ok(owner.filter(|owner| *owner != 0))
}

/// Standalone redo holds its archive lock and admission gate before calling
/// this. Delayed receivers cannot register until they recheck the new root.
pub(crate) async fn drain_redo_ranges(down: &mut MySqlConnection, prefix: &str) -> Result<()> {
    ensure!(
        prefix.contains(":managed:") && prefix.ends_with("/replay-span/"),
        "invalid redo drain scope"
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        let connection: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *down)
            .await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *down)
            .await?;
        let rows: Vec<(Vec<u8>, Vec<u8>, u64)> = sqlx::query_as(
            "SELECT feed,token,session_id FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
        )
        .bind(prefix.len() as u64)
        .bind(prefix.as_bytes())
        .fetch_all(&mut *down)
        .await?;
        for (feed, token, holder) in rows {
            ensure!(token.len() == 16, "invalid redo SQL witness");
            let witness = witness_name(&token);
            if let Some(owner) = used(down, &witness).await? {
                ensure!(
                    holder != connection && (version.contains("TiDB") || owner == holder),
                    "redo SQL witness differs from registered connection"
                );
                let result = down
                    .execute(
                        format!(
                            "KILL {} {holder}",
                            if version.contains("TiDB") {
                                "TIDB"
                            } else {
                                "CONNECTION"
                            }
                        )
                        .as_str(),
                    )
                    .await;
                if let Err(error) = result {
                    let number = error
                        .as_database_error()
                        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                        .map(|e| e.number());
                    if number != Some(1094) {
                        return Err(error.into());
                    }
                }
                while used(down, &witness).await?.is_some() {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            sqlx::query("DELETE FROM tidb_cdc.worker_connections WHERE feed=? AND token=?")
                .bind(feed)
                .bind(token)
                .execute(&mut *down)
                .await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .context("previous redo range sessions did not drain")?
}

async fn confirm(
    down: &mut MySqlConnection,
    authority: &Authority,
    feed: &str,
    token: &[u8; 16],
) -> Result<()> {
    let row =
        sqlx::query("SELECT etcd_cluster,epoch,token FROM tidb_cdc.worker_sessions WHERE feed=?")
            .bind(feed.as_bytes())
            .fetch_one(down)
            .await?;
    let actual_cluster: u64 = row.try_get("etcd_cluster")?;
    let actual_epoch: u64 = row.try_get("epoch")?;
    let witness_matches = row.try_get::<Vec<u8>, _>("token")? == token;
    let valid = actual_cluster == authority.etcd_cluster
        && actual_epoch == authority.epoch
        && witness_matches;
    if !valid {
        authority.fail();
        anyhow::bail!("SQL worker was fenced by a newer owner or session: role={feed} expected_cluster={} actual_cluster={actual_cluster} expected_epoch={} actual_epoch={actual_epoch} witness_matches={witness_matches}", authority.etcd_cluster, authority.epoch);
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "setup_test.rs"]
mod setup_tests;

#[cfg(test)]
#[path = "prepare_test.rs"]
mod prepare_tests;
