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
        replacement.connection != before_kill.connection && replacement.token != before_kill.token,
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
