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
    source: impl Into<Option<u64>>,
    held: Option<HeldRole>,
) -> Result<u64> {
    let source = source.into();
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
                && read(down, authority, feed, source).await?.as_ref() == Some(held)
            {
                authority.check().await?;
                return Ok(held.connection);
            }
        }
        if let Some(source) = source {
            crate::resume::check_target(down, source).await?;
        }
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
mod tests {
    use super::*;
    use crate::sql_pool::Pool;
    use sqlx::Connection;
    use std::sync::Arc;

    async fn cycle(
        pool: &Arc<Pool>,
        authority: &Authority,
        key: &str,
        source: u64,
    ) -> Result<HeldRole> {
        let (mut down, permit, hint) = pool.take_role(Some(key)).await?.into_role_parts();
        let connection = claim_retained(&mut down, authority, key, source, hint).await?;
        let held = retain(&mut down, authority, key).await?;
        ensure!(
            held.connection == connection,
            "retained a different physical connection"
        );
        pool.put_role(down, permit, Some(held.clone())).await?;
        Ok(held)
    }

    async fn registrations(admin: &mut MySqlConnection, key: &str) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed=?")
                .bind(key.as_bytes())
                .fetch_one(admin)
                .await?,
        )
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_RETAIN_TEST_TARGET/PD real TiDB or MySQL"]
    async fn retained_roles_recheck_identity_epoch_metadata_and_cleanup() -> Result<()> {
        let uri = std::env::var("SQL_RETAIN_TEST_TARGET")?;
        let endpoint = std::env::var("SQL_RETAIN_TEST_PD")?;
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("retained-{}", uuid::Uuid::new_v4().simple()),
            "127.0.0.1:1",
            failed,
        )
        .await?;
        ensure!(presence.try_lead().await?, "test coordinator did not lead");
        let root = presence.authority()?;
        let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
        let prefix = format!("{source}:managed:{}", uuid::Uuid::new_v4().simple());
        let key = format!("{prefix}/span-a");
        let other_key = format!("{prefix}/span-b");
        let mut authority = root
            .assign(&key, b"first".to_vec(), &root.capture_id)
            .await?;
        let other = root
            .assign(&other_key, b"other".to_vec(), &root.capture_id)
            .await?;
        let pool = Pool::new(&uri, 1, 4)?;
        let mut admin = crate::sql_sink::connect(&uri).await?;
        let first = cycle(&pool, &authority, &key, source).await?;
        for _ in 0..5 {
            ensure!(
                cycle(&pool, &authority, &key, source).await? == first,
                "warm reuse changed the live witness"
            );
            ensure!(
                registrations(&mut admin, &key).await? == 1,
                "unbounded warm registrations"
            );
        }
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut admin)
            .await?;
        let tidb = version.contains("TiDB");
        if tidb {
            let target: String = sqlx::query_scalar(
                "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
            )
            .fetch_one(&mut admin)
            .await?;
            let target = target.parse::<u64>()?;
            ensure!(target != source, "the test requires independent clusters");
            let (mut down, permit, hint) = pool.take_role(Some(&key)).await?.into_role_parts();
            let error = claim_retained(&mut down, &authority, &key, target, hint).await;
            ensure!(
                error.is_err_and(|e| e.is::<crate::resume::SameCluster>()),
                "warm claim accepted the target as its own source"
            );
            let held = retain(&mut down, &authority, &key).await?;
            ensure!(held == first, "rejected claim changed the warm role");
            pool.put_role(down, permit, Some(held)).await?;

            let user = format!("retained_{:.16}", uuid::Uuid::new_v4().simple().to_string());
            let password = uuid::Uuid::new_v4().simple().to_string();
            admin
                .execute(format!("CREATE USER '{user}'@'%' IDENTIFIED BY '{password}'").as_str())
                .await?;
            admin
                .execute(format!("GRANT ALL ON tidb_cdc.* TO '{user}'@'%'").as_str())
                .await?;
            let mut limited_uri = reqwest::Url::parse(&uri)?;
            limited_uri.set_username(&user).unwrap();
            limited_uri.set_password(Some(&password)).unwrap();
            let mut limited = crate::sql_sink::connect(limited_uri.as_str()).await?;
            let denied = sqlx::query("SELECT VARIABLE_VALUE FROM mysql.tidb")
                .fetch_optional(&mut limited)
                .await;
            let code = denied.as_ref().err().and_then(error_number);
            ensure!(
                matches!(code, Some(1142 | 1143)),
                "expected access denial for mysql.tidb, got {code:?}"
            );
            limited.close().await?;
            let limited_key = format!("{prefix}/limited");
            let limited_authority = root
                .assign(&limited_key, b"limited".to_vec(), &root.capture_id)
                .await?;
            let limited_pool = Pool::new(limited_uri.as_str(), 1, 4)?;
            let expected = cycle(&limited_pool, &limited_authority, &limited_key, source).await?;
            ensure!(
                cycle(&limited_pool, &limited_authority, &limited_key, source).await? == expected,
                "denied cluster metadata read prevented a valid warm claim"
            );
            limited_pool.close().await?;
            admin
                .execute(format!("DROP USER '{user}'@'%'").as_str())
                .await?;
        }
        pool.flush_idle().await?;
        ensure!(
            cycle(&pool, &authority, &key, source).await? == first,
            "statement flush discarded its role"
        );

        // Capacity one must remain available to generic statement preparation.
        let prepared =
            tokio::time::timeout(Duration::from_secs(2), pool.statement("SELECT 37")).await??;
        drop(prepared);
        ensure!(
            registrations(&mut admin, &key).await? == 0
                && used(&mut admin, &name(&key)).await?.is_none(),
            "generic borrower retained an unrelated role"
        );
        let refreshed = cycle(&pool, &authority, &key, source).await?;
        ensure!(
            refreshed.connection == first.connection && refreshed.token != first.token,
            "generic role cleanup lost the reusable socket or retained its token"
        );
        let second = cycle(&pool, &other, &other_key, source).await?;
        ensure!(
            second.connection == first.connection && registrations(&mut admin, &key).await? == 0,
            "role switch leaked its old registration"
        );

        let old = authority.clone();
        authority = root
            .assign(&key, b"new epoch".to_vec(), &root.capture_id)
            .await?;
        let changed = cycle(&pool, &authority, &key, source).await?;
        ensure!(
            changed.epoch > first.epoch
                && changed.token != first.token
                && changed.connection == first.connection,
            "new epoch reused stale ownership"
        );
        ensure!(
            registrations(&mut admin, &other_key).await? == 0,
            "evicted role leaked"
        );
        ensure!(
            cycle(&pool, &old, &key, source).await.is_err(),
            "stale authority reused a warm socket"
        );
        cycle(&pool, &authority, &key, source).await?;

        for object in [
            "TABLE tidb_cdc.worker_connections",
            "TABLE tidb_cdc.worker_sessions",
            "DATABASE tidb_cdc",
        ] {
            let before = cycle(&pool, &authority, &key, source).await?;
            admin.execute(format!("DROP {object}").as_str()).await?;
            let after = cycle(&pool, &authority, &key, source).await?;
            ensure!(
                after.connection == before.connection && after.token != before.token,
                "metadata recreation accepted a stale witness"
            );
        }

        let before_kill = cycle(&pool, &authority, &key, source).await?;
        admin
            .execute(
                format!(
                    "KILL {} {}",
                    if tidb { "TIDB" } else { "CONNECTION" },
                    before_kill.connection
                )
                .as_str(),
            )
            .await?;
        let replacement = cycle(&pool, &authority, &key, source).await?;
        ensure!(
            replacement.connection != before_kill.connection
                && replacement.token != before_kill.token,
            "replacement retained a dead socket's identity"
        );

        // A cancelled query closes its lease; a new claim drains the old witness.
        let (mut down, permit, hint) = pool.take_role(Some(&key)).await?.into_role_parts();
        claim_retained(&mut down, &authority, &key, source, hint).await?;
        ensure!(
            tokio::time::timeout(Duration::from_millis(50), down.execute("SELECT SLEEP(5)"))
                .await
                .is_err(),
            "cancellation probe did not block"
        );
        drop(down);
        drop(permit);
        cycle(&pool, &authority, &key, source).await?;

        pool.close().await?;
        ensure!(
            registrations(&mut admin, &key).await? == 0
                && used(&mut admin, &name(&key)).await?.is_none(),
            "pool shutdown left its live registration or role"
        );
        let pool = Pool::new(&uri, 1, 4)?;
        cycle(&pool, &authority, &key, source).await?;
        // Keep the etcd assignment live while advancing the durable SQL fence.
        sqlx::query("UPDATE tidb_cdc.worker_sessions SET epoch=epoch+100 WHERE feed=?")
            .bind(key.as_bytes())
            .execute(&mut admin)
            .await?;
        ensure!(
            cycle(&pool, &authority, &key, source).await.is_err(),
            "older SQL epoch was admitted"
        );
        pool.close().await?;
        // The rejected cold claim can leave its dead registration, as in the
        // original claim protocol. Its unique witness must already be gone.
        let tokens: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT token FROM tidb_cdc.worker_connections WHERE feed=?")
                .bind(key.as_bytes())
                .fetch_all(&mut admin)
                .await?;
        for token in tokens {
            ensure!(
                used(&mut admin, &witness_name(&token)).await?.is_none(),
                "failed claim left live work"
            );
        }
        sqlx::query("DELETE FROM tidb_cdc.worker_connections WHERE feed=? OR feed=?")
            .bind(key.as_bytes())
            .bind(other_key.as_bytes())
            .execute(&mut admin)
            .await?;
        ensure!(
            used(&mut admin, &name(&key)).await?.is_none(),
            "pool shutdown left its role live"
        );
        admin.close().await?;
        presence.close().await;
        println!(
            "RETAINED_ROLE_RESULT {}",
            serde_json::json!({"completed":true,
        "capacity":1,"warm_token_preserved":true,"generic_prepare_not_starved":true,
        "other_role_released":true,"fresh_epoch_checked":true,"stale_authority_rejected":true,
        "metadata_recreated":3,"killed_socket_rejected":true,"replacement_identity_fresh":true,
        "cancelled_socket_drained":true,"newer_sql_epoch_rejected":true,"shutdown_role_released":true,
        "same_cluster_warm_claim_rejected":tidb,"restricted_user_warm_claim_preserved":tidb})
        );
        Ok(())
    }
}

#[cfg(test)]
mod idle_test {
    use super::*;
    use crate::sql_pool::Pool;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires disposable SQL_RETAIN_TEST_TARGET/PD real TiDB or MySQL"]
    async fn routing_drain_releases_idle_locks_and_keeps_active_and_idle_sockets() -> Result<()> {
        let uri = std::env::var("SQL_RETAIN_TEST_TARGET")?;
        let endpoint = std::env::var("SQL_RETAIN_TEST_PD")?;
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("idle-routing-{}", uuid::Uuid::new_v4().simple()),
            "127.0.0.1:1",
            failed,
        )
        .await?;
        ensure!(presence.try_lead().await?, "test owner did not lead");
        let root = presence.authority()?;
        let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
        let feed = format!("{source}:managed:{}", uuid::Uuid::new_v4().simple());
        let pool = Pool::new(&uri, 2, 4)?;
        let mut entries = Vec::new();
        for span in ["active", "idle"] {
            let role = format!("{feed}/span/{span}");
            let authority = root.assign(&role, vec![], &root.capture_id).await?;
            let (mut conn, permit, hint) = pool.take_role(Some(&role)).await?.into_role_parts();
            claim_retained(&mut conn, &authority, &role, source, hint).await?;
            let held = retain(&mut conn, &authority, &role).await?;
            entries.push((authority, conn, permit, held));
        }
        let (idle_authority, idle, idle_permit, idle_role) = entries.pop().unwrap();
        let (active_authority, mut active, active_permit, active_role) = entries.pop().unwrap();
        pool.put_role(idle, idle_permit, Some(idle_role.clone()))
            .await?;
        sqlx::query("START TRANSACTION")
            .execute(&mut active)
            .await?;
        let mut observer = crate::sql_sink::connect(&uri).await?;
        let witness = witness_name(&idle_role.token);
        let probe = std::time::Instant::now();
        assert!(used(&mut observer, &witness).await?.is_some());
        let held_probe = probe.elapsed();

        let drain = std::time::Instant::now();
        assert_eq!(pool.release_idle_roles().await?, 1);
        let idle_drain = drain.elapsed();
        let probe = std::time::Instant::now();
        assert!(used(&mut observer, &witness).await?.is_none());
        let released_probe = probe.elapsed();
        assert_eq!(pool.release_idle_roles().await?, 0);
        sqlx::query("ROLLBACK").execute(&mut active).await?;
        assert_eq!(
            retain(&mut active, &active_authority, &active_role.key).await?,
            active_role
        );
        drop(tokio::time::timeout(Duration::from_secs(1), pool.reserve()).await??);
        let (mut idle, idle_permit, hint) = pool
            .take_role(Some(&idle_role.key))
            .await?
            .into_role_parts();
        assert!(hint.is_none());
        let id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut idle)
            .await?;
        assert_eq!(id, idle_role.connection);
        let registered: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed=? AND token=?",
        )
        .bind(idle_role.key.as_bytes())
        .bind(&idle_role.token)
        .fetch_one(&mut idle)
        .await?;
        assert_eq!(registered, 0);
        assert!(used(&mut idle, &name(&idle_role.key)).await?.is_none());
        assert!(used(&mut idle, &witness).await?.is_none());
        assert_eq!(
            claim_retained(&mut idle, &idle_authority, &idle_role.key, source, None).await?,
            id
        );
        let renewed = retain(&mut idle, &idle_authority, &idle_role.key).await?;
        assert_ne!(renewed.token, idle_role.token);
        pool.put_role(idle, idle_permit, Some(renewed)).await?;
        pool.put_role(active, active_permit, Some(active_role))
            .await?;
        pool.close().await?;
        observer.close().await?;
        presence.close().await;
        println!(
            "FROZEN_SQL_LOCK_PROBE held_ms={} released_ms={} drain_ms={}",
            held_probe.as_millis(),
            released_probe.as_millis(),
            idle_drain.as_millis()
        );
        Ok(())
    }

    async fn check(flush: bool) -> Result<()> {
        let uri = std::env::var("SQL_RETAIN_TEST_TARGET")?;
        let endpoint = std::env::var("SQL_RETAIN_TEST_PD")?;
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("idle-recovery-{}", uuid::Uuid::new_v4().simple()),
            "127.0.0.1:1",
            failed,
        )
        .await?;
        ensure!(presence.try_lead().await?, "test owner did not lead");
        let root = presence.authority()?;
        let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
        let feed = format!("{source}:managed:{}", uuid::Uuid::new_v4().simple());
        let live_key = format!("{feed}/live");
        let dead_key = format!("{feed}/dead");
        let live = root
            .assign(&live_key, b"live".to_vec(), &root.capture_id)
            .await?;
        let dead = root
            .assign(&dead_key, b"dead".to_vec(), &root.capture_id)
            .await?;
        let pool = Pool::new(&uri, 2, 4)?;
        let (mut a, permit_a, _) = pool.take_role(Some(&live_key)).await?.into_role_parts();
        let (mut b, permit_b, _) = pool.take_role(Some(&dead_key)).await?.into_role_parts();
        claim_retained(&mut a, &live, &live_key, source, None).await?;
        claim_retained(&mut b, &dead, &dead_key, source, None).await?;
        let live_hint = retain(&mut a, &live, &live_key).await?;
        let dead_hint = retain(&mut b, &dead, &dead_key).await?;
        ensure!(
            live_hint.connection != dead_hint.connection,
            "fixture reused a leased socket"
        );
        pool.put_role(a, permit_a, Some(live_hint.clone())).await?;
        pool.put_role(b, permit_b, Some(dead_hint.clone())).await?;
        let mut admin = crate::sql_sink::connect(&uri).await?;
        crate::worker::metadata(&mut admin).await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,77,'{}')")
            .bind(&feed)
            .execute(&mut admin)
            .await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut admin)
            .await?;
        admin
            .execute(
                format!(
                    "KILL {} {}",
                    if version.contains("TiDB") {
                        "TIDB"
                    } else {
                        "CONNECTION"
                    },
                    dead_hint.connection
                )
                .as_str(),
            )
            .await?;
        tokio::time::timeout(Duration::from_secs(3), async {
            while used(&mut admin, &witness_name(&dead_hint.token))
                .await?
                .is_some()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        if flush {
            pool.flush_idle()
                .await
                .context("flush should discard the killed idle role socket")?;
        } else {
            drop(
                pool.statement("SELECT 37")
                    .await
                    .context("generic prepare should replace the killed idle role socket")?,
            );
        }
        let first_permit = tokio::time::timeout(Duration::from_secs(1), pool.reserve()).await??;
        let second_permit = tokio::time::timeout(Duration::from_secs(1), pool.reserve()).await??;
        drop(first_permit);
        drop(second_permit);
        let (mut a, permit_a, hint) = pool.take_role(Some(&live_key)).await?.into_role_parts();
        ensure!(
            hint.as_ref() == Some(&live_hint),
            "maintenance discarded the healthy role"
        );
        claim_retained(&mut a, &live, &live_key, source, hint).await?;
        ensure!(
            retain(&mut a, &live, &live_key).await? == live_hint,
            "healthy role identity changed"
        );
        pool.put_role(a, permit_a, Some(live_hint)).await?;
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut admin)
                .await?;
        ensure!(checkpoint == 77, "pool maintenance advanced SQL root");
        // A normal fresh claim must still replace the dead registration.
        let (mut down, permit, hint) = pool.take_role(Some(&dead_key)).await?.into_role_parts();
        let replacement = claim_retained(&mut down, &dead, &dead_key, source, hint).await?;
        ensure!(
            replacement != dead_hint.connection,
            "killed physical identity was reused"
        );
        let held = retain(&mut down, &dead, &dead_key).await?;
        pool.put_role(down, permit, Some(held)).await?;
        pool.close().await?;
        ensure!(
            used(&mut admin, &name(&live_key)).await?.is_none()
                && used(&mut admin, &name(&dead_key)).await?.is_none(),
            "closed pool left a live role"
        );
        admin.close().await?;
        presence.close().await;
        println!(
            "IDLE_RECOVERY_RESULT {}",
            serde_json::json!({"completed":true,"flush":flush,"capacity":2,
        "dead_socket_discarded":true,"healthy_role_preserved":true,"permits_preserved":true,
        "sql_root_unchanged":true,"replacement_freshly_claimed":true,"shutdown_released":true})
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_RETAIN_TEST_TARGET/PD"]
    async fn generic_prepare_recovers_a_killed_idle_role_without_restarting_work() -> Result<()> {
        check(false).await
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_RETAIN_TEST_TARGET/PD"]
    async fn idle_flush_discards_a_killed_role_and_preserves_healthy_roles() -> Result<()> {
        check(true).await
    }
}
