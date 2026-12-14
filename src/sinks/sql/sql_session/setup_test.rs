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
        format!("CREATE TABLE `{db}`.t(id INT PRIMARY KEY,n INT NOT NULL) ENGINE=InnoDB").as_str(),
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
    let remaining: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?")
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
