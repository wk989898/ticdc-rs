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
mod tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires owned SQL target and real PD via OWNER_RESIGN_TEST_TARGET/PD"]
    async fn coordinator_resignation_fences_live_sql_and_stale_reconnects() {
        let target = std::env::var("OWNER_RESIGN_TEST_TARGET").unwrap();
        let pd = std::env::var("OWNER_RESIGN_TEST_PD").unwrap();
        let cluster = format!("sql-resign-{}", uuid::Uuid::new_v4());
        let (failed_a, failure_a) = tokio::sync::watch::channel(false);
        let (failed_b, failure_b) = tokio::sync::watch::channel(false);
        let mut a = crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:1", failed_a)
            .await
            .unwrap();
        let mut b = crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:2", failed_b)
            .await
            .unwrap();
        assert!(a.try_lead().await.unwrap());
        assert!(!b.try_lead().await.unwrap());
        let registration = a.registration();
        let old = a.authority().unwrap();
        let feed = format!("1:managed:{cluster}:fencing");
        let mut first = crate::sql_sink::connect(&target).await.unwrap();
        let first_id = claim_with_id(&mut first, Some(&old), &feed, None)
            .await
            .unwrap()
            .unwrap();
        a.resign().await.unwrap();
        assert!(b.try_lead().await.unwrap());
        assert!(!a.try_lead().await.unwrap());
        let next = b.authority().unwrap();
        let mut second = crate::sql_sink::connect(&target).await.unwrap();
        let second_id = claim_with_id(&mut second, Some(&next), &feed, None)
            .await
            .unwrap()
            .unwrap();
        assert_ne!(first_id, second_id);
        assert!(first.execute("SELECT 1").await.is_err());
        let mut stale = crate::sql_sink::connect(&target).await.unwrap();
        assert!(claim(&mut stale, Some(&old), &feed, None).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>(
                "SELECT session_id FROM tidb_cdc.worker_sessions WHERE feed=?"
            )
            .bind(&feed)
            .fetch_one(&mut second)
            .await
            .unwrap(),
            second_id
        );
        assert_eq!(
            sqlx::query_scalar::<_, i32>("SELECT 1")
                .fetch_one(&mut second)
                .await
                .unwrap(),
            1
        );
        b.resign().await.unwrap();
        assert!(a.try_lead().await.unwrap());
        let current = a.authority().unwrap();
        assert!(current.epoch > next.epoch && next.epoch > old.epoch);
        let mut third = crate::sql_sink::connect(&target).await.unwrap();
        let third_id = claim_with_id(&mut third, Some(&current), &feed, None)
            .await
            .unwrap()
            .unwrap();
        assert!(second.execute("SELECT 1").await.is_err());
        assert!(claim(&mut stale, Some(&next), &feed, None).await.is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>(
                "SELECT session_id FROM tidb_cdc.worker_sessions WHERE feed=?"
            )
            .bind(&feed)
            .fetch_one(&mut third)
            .await
            .unwrap(),
            third_id
        );
        registration.check().await.unwrap();
        assert!(!*failure_a.borrow() && !*failure_b.borrow());
        release(&mut third, &feed).await.unwrap();
        sqlx::query("DELETE FROM tidb_cdc.worker_sessions WHERE feed=?")
            .bind(&feed)
            .execute(&mut third)
            .await
            .unwrap();
        a.close().await;
        b.close().await;
        println!("PASS: real coordinator resignation kills old SQL holders and rejects stale reconnects without killing captures");
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL target and real PD via DDL_GATE_TEST_TARGET/PD"]
    async fn current_parent_admits_after_a_newer_child_ddl_gate() {
        let target = std::env::var("DDL_GATE_TEST_TARGET").unwrap();
        let pd = std::env::var("DDL_GATE_TEST_PD").unwrap();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let cluster = format!("ddl-gate-{id}");
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let source = crate::source::Pd::connect(&pd).await.unwrap().cluster_id;
        let feed = format!("{source}:managed:{id}:gate");
        let slot = crate::dispatcher::slot(&feed);
        let parent = root
            .assign(&feed, b"parent".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let child = parent
            .assign(&slot, b"child".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(child.epoch > parent.epoch);
        let mut job = crate::sql_sink::connect(&target).await.unwrap();
        let job_role = format!("{feed}/ddl/1/accepted");
        claim(&mut job, Some(&child), &job_role, None)
            .await
            .unwrap();
        let job_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut job)
            .await
            .unwrap();
        let mut down = crate::sql_sink::connect(&target).await.unwrap();
        fence_ddl(&mut down, Some(&child), &feed, &[job_id])
            .await
            .unwrap();
        parent.check().await.unwrap();
        let gate = Role::DdlGate.key(&feed);
        let previous: u64 =
            sqlx::query_scalar("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                .bind(&gate)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert!(previous >= child.epoch);
        // An exact, still-current parent must remain able to fence this shared
        // gate without changing its feed assignment or killing accepted jobs.
        fence_ddl(&mut down, Some(&parent), &feed, &[job_id])
            .await
            .unwrap();
        parent.check().await.unwrap();
        assert_eq!(
            parent.assignment(&feed).await.unwrap().unwrap().1,
            parent.epoch
        );
        assert!(used(&mut down, &name(&job_role)).await.unwrap().is_some());
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT CONNECTION_ID()")
                .fetch_one(&mut job)
                .await
                .unwrap(),
            job_id
        );
        let current: u64 =
            sqlx::query_scalar("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                .bind(&gate)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert!(current > previous);
        parent
            .assign(&slot, b"successor".to_vec(), &root.capture_id)
            .await
            .unwrap();
        assert!(fence_ddl(&mut down, Some(&child), &feed, &[job_id])
            .await
            .is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                .bind(&gate)
                .fetch_one(&mut down)
                .await
                .unwrap(),
            current
        );
        assert!(used(&mut down, &name(&job_role)).await.unwrap().is_some());
        job.close().await.unwrap();
        down.close().await.unwrap();
        presence.close().await;
        println!("PASS: current parent reenters shared DDL admission after a newer child; accepted job stays live and stale child is rejected");
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL target and real PD via DDL_GATE_TEST_TARGET/PD"]
    async fn ddl_admission_serializes_live_holders_and_fences_a_lost_lease() {
        let target = std::env::var("DDL_GATE_TEST_TARGET").unwrap();
        let pd = std::env::var("DDL_GATE_TEST_PD").unwrap();
        let id = uuid::Uuid::new_v4().simple().to_string();
        let cluster = format!("ddl-lease-{id}");
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&pd, &cluster, "127.0.0.1:1", failed)
                .await
                .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let source = crate::source::Pd::connect(&pd).await.unwrap().cluster_id;
        let feed = format!("{source}:managed:{id}:lease");
        let parent = root
            .assign(&feed, b"parent".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let child = parent
            .assign(
                &crate::dispatcher::slot(&feed),
                b"child".to_vec(),
                &root.capture_id,
            )
            .await
            .unwrap();
        let mut first = crate::sql_sink::connect(&target).await.unwrap();
        let mut first_gate = claim_ddl_gate(&mut first, Some(&child), &feed)
            .await
            .unwrap();
        let first_epoch = first_gate.as_ref().unwrap().authority.epoch;
        let waiting = tokio::spawn({
            let target = target.clone();
            let feed = feed.clone();
            let parent = parent.clone();
            async move {
                let mut connection = crate::sql_sink::connect(&target).await.unwrap();
                let gate = claim_ddl_gate(&mut connection, Some(&parent), &feed)
                    .await
                    .unwrap();
                (connection, gate)
            }
        });
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            !waiting.is_finished(),
            "a valid holder must not be preempted"
        );
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT CAST(1 AS UNSIGNED)")
                .fetch_one(&mut first)
                .await
                .unwrap(),
            1
        );
        release_ddl_gate(&mut first, &feed, &mut first_gate)
            .await
            .unwrap();
        let (mut second, mut second_gate) = tokio::time::timeout(Duration::from_secs(20), waiting)
            .await
            .unwrap()
            .unwrap();
        let second_epoch = second_gate.as_ref().unwrap().authority.epoch;
        assert!(second_epoch > first_epoch);
        // Revoke just the admission lease while leaving the old SQL session
        // alive, as with a lost/expired lease before its client can clean up.
        let retired = second_gate.as_ref().unwrap().authority.clone();
        second_gate.as_mut().unwrap().close().await;
        parent.check().await.unwrap();
        child.check().await.unwrap();
        assert!(used(&mut first, &name(&Role::DdlGate.key(&feed)))
            .await
            .unwrap()
            .is_some());
        let mut replacement = crate::sql_sink::connect(&target).await.unwrap();
        let mut replacement_gate = tokio::time::timeout(
            Duration::from_secs(20),
            claim_ddl_gate(&mut replacement, Some(&parent), &feed),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(replacement_gate.as_ref().unwrap().authority.epoch > second_epoch);
        assert!(sqlx::query("SELECT 1").execute(&mut second).await.is_err());
        let mut late = crate::sql_sink::connect(&target).await.unwrap();
        let late_role = format!("{feed}/ddl/2/late");
        assert!(claim(&mut late, Some(&retired), &late_role, None)
            .await
            .is_err());
        assert_eq!(
            sqlx::query_scalar::<_, u64>(
                "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE feed=?"
            )
            .bind(&late_role)
            .fetch_one(&mut replacement)
            .await
            .unwrap(),
            0
        );
        assert_eq!(
            sqlx::query_scalar::<_, u64>("SELECT CAST(1 AS UNSIGNED)")
                .fetch_one(&mut replacement)
                .await
                .unwrap(),
            1
        );
        release_ddl_gate(&mut replacement, &feed, &mut replacement_gate)
            .await
            .unwrap();
        assert!(used(&mut first, &name(&Role::DdlGate.key(&feed)))
            .await
            .unwrap()
            .is_none());
        first.close().await.unwrap();
        let _ = second.close().await;
        late.close().await.unwrap();
        replacement.close().await.unwrap();
        presence.close().await;
        println!("PASS: live DDL admissions serialize; loss of a lease drains its SQL holder and rejects late job registration without fencing the valid parent");
    }
}

#[cfg(test)]
mod setup_tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires disposable SQL and real PD via SQL_SETUP_TEST_TARGET/PD"]
    async fn fresh_claim_setup_recovers_metadata_and_fences_old_transactions() {
        crate::logging::init(None, log::LevelFilter::Debug).unwrap();
        let target = std::env::var("SQL_SETUP_TEST_TARGET").unwrap();
        let pd = std::env::var("SQL_SETUP_TEST_PD").unwrap();
        let token = uuid::Uuid::new_v4().simple().to_string();
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &pd,
            &format!("claim-setup-{token}"),
            "127.0.0.1:1",
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let source = crate::source::Pd::connect(&pd).await.unwrap().cluster_id;
        let feed = format!("{source}:managed:{token}:setup");
        let parent = root
            .assign(&feed, b"old".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut down = crate::sql_sink::connect(&target).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        let id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut down)
            .await
            .unwrap();
        let cold = format!("{feed}/cold");
        claim(&mut down, Some(&parent), &cold, Some(source))
            .await
            .unwrap();
        let registered: u64 =
            sqlx::query_scalar("SELECT session_id FROM tidb_cdc.worker_connections WHERE feed=?")
                .bind(&cold)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(registered, id);
        release(&mut down, &cold).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        // No registered role is live during this intentional metadata removal.
        // The next claim must recreate the missing table, even after warm claims.
        down.execute("DROP TABLE tidb_cdc.worker_connections")
            .await
            .unwrap();
        claim(&mut down, Some(&parent), &cold, Some(source))
            .await
            .unwrap();
        release(&mut down, &cold).await.unwrap();
        let db = format!("claim_setup_{token}");
        down.execute(format!("CREATE DATABASE `{db}`").as_str())
            .await
            .unwrap();
        down.execute(
            format!("CREATE TABLE `{db}`.t(id INT PRIMARY KEY,n INT NOT NULL) ENGINE=InnoDB")
                .as_str(),
        )
        .await
        .unwrap();
        let insert = format!("INSERT INTO `{db}`.t VALUES(?,?)");
        let roles: Vec<String> = (0..4).map(|i| format!("{feed}/rows/{i}")).collect();
        for role in &roles {
            claim(&mut down, Some(&parent), role, Some(source))
                .await
                .unwrap();
            release(&mut down, role).await.unwrap();
        }
        let iterations = 200;
        log::info!("claim_setup phase=hot_begin iterations={iterations}");
        let started = std::time::Instant::now();
        for i in 0..iterations {
            let role = &roles[i % roles.len()];
            claim(&mut down, Some(&parent), role, Some(source))
                .await
                .unwrap();
            let mut tx = down.begin().await.unwrap();
            sqlx::query(&insert)
                .bind(i as i64)
                .bind(i as i64)
                .execute(&mut *tx)
                .await
                .unwrap();
            parent.check().await.unwrap();
            tx.commit().await.unwrap();
            release(&mut down, role).await.unwrap();
        }
        let elapsed = started.elapsed().as_secs_f64();
        log::info!("claim_setup phase=hot_end iterations={iterations}");
        let actual: (i64, i64) = sqlx::query_as(&format!(
            "SELECT COUNT(*),CAST(COALESCE(SUM(n),0) AS SIGNED) FROM `{db}`.t"
        ))
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(actual, (200, 19900));
        let remaining: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?",
        )
        .bind(feed.len() as u64)
        .bind(&feed)
        .fetch_one(&mut down)
        .await
        .unwrap();
        assert_eq!(remaining, 0);

        let fence = format!("{feed}/fence");
        claim(&mut down, Some(&parent), &fence, Some(source))
            .await
            .unwrap();
        let mut tx = down.begin().await.unwrap();
        sqlx::query(&insert)
            .bind(1000)
            .bind(1000)
            .execute(&mut *tx)
            .await
            .unwrap();
        let replacement = root
            .assign(&feed, b"new".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut next = crate::sql_sink::connect(&target).await.unwrap();
        let next_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut next)
            .await
            .unwrap();
        assert_ne!(id, next_id);
        claim(&mut next, Some(&replacement), &fence, Some(source))
            .await
            .unwrap();
        assert!(tx.commit().await.is_err());
        let remaining: i64 =
            sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{db}`.t WHERE id=1000"))
                .fetch_one(&mut next)
                .await
                .unwrap();
        assert_eq!(remaining, 0);
        let registered: u64 =
            sqlx::query_scalar("SELECT session_id FROM tidb_cdc.worker_connections WHERE feed=?")
                .bind(&fence)
                .fetch_one(&mut next)
                .await
                .unwrap();
        assert_eq!(registered, next_id);
        let late = format!("{feed}/late");
        assert!(claim(&mut next, Some(&parent), &late, Some(source))
            .await
            .is_err());
        release(&mut next, &fence).await.unwrap();
        let _ = down.close().await;
        next.close().await.unwrap();
        presence.close().await;
        println!(
            "CLAIM_SETUP_RESULT {}",
            serde_json::json!({
                "completed":true,"iterations":iterations,"elapsed_seconds":elapsed,"rows":actual.0,"sum":actual.1,
                "cold_and_missing_metadata_recovered":true,"current_physical_ids_verified":true,
                "takeover_rolled_back_old_transaction":true,"stale_authority_rejected":true,
                "idle_role_records":0,"database":db
            })
        );
    }
}

#[cfg(test)]
mod prepare_tests {
    use super::*;
    use sqlx::Connection;

    async fn identity(down: &mut MySqlConnection) -> Result<(u64, String)> {
        Ok(sqlx::query_as("SELECT CONNECTION_ID(),VERSION()")
            .fetch_one(down)
            .await?)
    }

    async fn metadata_tables(down: &mut MySqlConnection) -> Result<()> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_SCHEMA='tidb_cdc' AND TABLE_NAME IN ('worker_sessions','worker_connections')")
        .fetch_one(down).await?;
        ensure!(count == 2, "claim metadata tables were not recovered");
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_PREPARE_TEST_TARGET real MySQL or TiDB"]
    async fn fresh_prepare_recovers_metadata_and_keeps_physical_identity() -> Result<()> {
        let url = std::env::var("SQL_PREPARE_TEST_TARGET")?;
        let mut down = crate::sql_sink::connect(&url).await?;
        let mut admin = crate::sql_sink::connect(&url).await?;
        let expected = identity(&mut down).await?;
        let db = format!("prepare_guard_{}", uuid::Uuid::new_v4().simple());
        admin.execute(format!("CREATE DATABASE `{db}`;CREATE TABLE `{db}`.marker(id INT PRIMARY KEY);INSERT INTO `{db}`.marker VALUES(7)").as_str()).await?;
        admin.execute("DROP DATABASE IF EXISTS tidb_cdc").await?;
        ensure!(
            prepare(&mut down).await? == expected,
            "cold prepare identity changed"
        );
        metadata_tables(&mut admin).await?;

        let mut timings = Vec::new();
        for _ in 0..5 {
            let start = std::time::Instant::now();
            for _ in 0..100 {
                ensure!(
                    prepare(&mut down).await? == expected,
                    "warm prepare identity changed"
                );
            }
            timings.push(start.elapsed().as_secs_f64());
        }
        // Removing metadata from a separate connection invalidates any warm
        // statement/server plan while the claimant's physical connection stays live.
        for table in ["worker_sessions", "worker_connections"] {
            admin
                .execute(format!("DROP TABLE tidb_cdc.{table}").as_str())
                .await?;
            ensure!(
                prepare(&mut down).await? == expected,
                "missing-table recovery reused another identity"
            );
            metadata_tables(&mut admin).await?;
        }
        admin.execute("DROP DATABASE tidb_cdc").await?;
        ensure!(
            prepare(&mut down).await? == expected,
            "missing-database recovery changed identity"
        );
        metadata_tables(&mut admin).await?;

        // Exercise the actual server's cached-statement invalidation and consume
        // its error before the production prepare path recovers the missing table.
        down.execute("PREPARE metadata_probe FROM 'SELECT COUNT(*) FROM tidb_cdc.worker_sessions';EXECUTE metadata_probe").await?;
        admin.execute("DROP TABLE tidb_cdc.worker_sessions").await?;
        let error = down.execute("EXECUTE metadata_probe").await.unwrap_err();
        let code = error
            .as_database_error()
            .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(|e| e.number());
        if expected.1.contains("TiDB") {
            ensure!(
                code == Some(8113),
                "unexpected TiDB cached-schema error: {error}"
            );
        }
        ensure!(
            prepare(&mut down).await? == expected,
            "cached-schema failure did not recover"
        );
        metadata_tables(&mut admin).await?;
        down.execute("DEALLOCATE PREPARE metadata_probe").await?;

        let marker: i64 = sqlx::query_scalar(&format!("SELECT id FROM `{db}`.marker"))
            .fetch_one(&mut admin)
            .await?;
        ensure!(
            marker == 7,
            "metadata recovery changed an unrelated namespace"
        );
        let mut other = crate::sql_sink::connect(&url).await?;
        let next = identity(&mut other).await?;
        ensure!(
            next.0 != expected.0 && prepare(&mut other).await? == next,
            "prepare reused a different physical connection's identity"
        );
        admin
            .execute(
                format!(
                    "KILL {} {}",
                    if expected.1.contains("TiDB") {
                        "TIDB"
                    } else {
                        "CONNECTION"
                    },
                    expected.0
                )
                .as_str(),
            )
            .await?;
        ensure!(
            prepare(&mut down).await.is_err(),
            "killed connection returned a cached successful identity"
        );
        ensure!(
            prepare(&mut other).await? == next,
            "independent connection lost its identity"
        );
        admin
            .execute(format!("DROP DATABASE `{db}`").as_str())
            .await?;
        let _ = down.close().await;
        other.close().await?;
        admin.close().await?;
        timings.sort_by(f64::total_cmp);
        println!(
            "SQL_PREPARE_RESULT {}",
            serde_json::json!({"completed":true,"calls_per_sample":100,"samples":timings,"median_seconds_per_100":timings[2],"cold_recovered":true,"both_tables_recovered":true,"database_recovered":true,"cached_schema_error_code":code,"physical_identity_fresh":true,"unrelated_namespace_preserved":true,"killed_connection_rejected":true})
        );
        Ok(())
    }
}
