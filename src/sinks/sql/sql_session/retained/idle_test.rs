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
    let checkpoint: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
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
