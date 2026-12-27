//! Two independent SQL drains retain each role's original admission protocol.
use super::*;

pub(super) async fn drain(
    down: &mut sqlx::MySqlConnection,
    parent: &Authority,
    roles: &[String],
    source: Option<u64>,
) -> Result<()> {
    for role in roles {
        let mut admission = parent.admit(role).await?;
        let result = async {
            // Burn the old SQL epoch and cached Work independently per role.
            let fence = admission
                .authority
                .assign(role, b"{\"guard\":true}".to_vec(), &parent.capture_id)
                .await?;
            crate::sql_session::claim(down, Some(&fence), role, source).await?;
            crate::sql_session::release(down, role).await
        }
        .await;
        admission.close().await;
        result?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use sqlx::Executor;

    fn lock_name(role: &str) -> String {
        let hash = format!("{:x}", Sha256::digest(role.as_bytes()));
        format!("ticdc-rs:{}", &hash[..40])
    }

    #[tokio::test]
    #[ignore = "requires disposable real SPAN_RECOVERY_TEST_TARGET/PD"]
    async fn two_span_drains_keep_role_fences_and_cancel_blocked_sockets() -> Result<()> {
        let target = std::env::var("SPAN_RECOVERY_TEST_TARGET")?;
        let endpoint = std::env::var("SPAN_RECOVERY_TEST_PD")?;
        let (failed, _) = watch::channel(false);
        let token = uuid::Uuid::new_v4().simple().to_string();
        let mut presence = crate::presence::Presence::register(
            &endpoint,
            &format!("span-drain-{token}"),
            "127.0.0.1:1",
            failed,
        )
        .await?;
        ensure!(presence.try_lead().await?, "test coordinator did not lead");
        let root = presence.authority().context("missing drain owner")?;
        let source = crate::source::Pd::connect(&endpoint).await?.cluster_id;
        let mut observer = crate::sql_sink::connect(&target).await?;
        crate::worker::metadata(&mut observer).await?;
        let mut results = Vec::new();
        for cancel in [false, true] {
            let feed = format!("{source}:managed:{token}:drain-{cancel}");
            let parent = root
                .assign(&feed, b"maintainer".to_vec(), &root.capture_id)
                .await?;
            let mut config = Config::from_env()?;
            config.authority = Some(parent.clone());
            config.downstream = target.clone();
            config.pd = endpoint.clone();
            config.mq = None;
            let roles = (0..4)
                .map(|n| format!("{}/span/{n:02}", slot(&feed)))
                .collect::<Vec<_>>();
            // Enter the production setup path before seeding a stale registration.
            // worker::metadata does not own the SQL session's two private tables.
            let setup_role = format!("{feed}/setup");
            crate::sql_session::claim(&mut observer, Some(&parent), &setup_role, Some(source))
                .await?;
            crate::sql_session::release(&mut observer, &setup_role).await?;
            let marker = format!("{feed}/probe");
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,10,'{}')")
                .bind(&marker)
                .execute(&mut observer)
                .await?;
            let mut external = crate::sql_sink::connect(&target).await?;
            let external_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut external)
                .await?;
            let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
                .bind(lock_name(&roles[0]))
                .fetch_one(&mut external)
                .await?;
            ensure!(held == Some(1), "test did not hold external role lock");
            // Its stale registration has no live unique witness, so it must never
            // authorize KILL of this actual, unregistered external lock holder.
            sqlx::query("INSERT INTO tidb_cdc.worker_connections(feed,token,etcd_cluster,epoch,session_id) VALUES(?,?,?,0,?)")
            .bind(roles[0].as_bytes()).bind([0u8;16].as_slice()).bind(parent.etcd_cluster).bind(external_id).execute(&mut observer).await?;
            let mut workers = Vec::new();
            let mut authorities = Vec::new();
            for role in &roles[1..] {
                let authority = parent
                    .assign(role, b"worker".to_vec(), &root.capture_id)
                    .await?;
                let mut connection = crate::sql_sink::connect(&target).await?;
                crate::sql_session::claim(&mut connection, Some(&authority), role, Some(source))
                    .await?;
                if role == &roles[2] {
                    connection.execute("BEGIN").await?;
                    sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=11 WHERE feed=?")
                        .bind(&marker)
                        .execute(&mut connection)
                        .await?;
                }
                workers.push(connection);
                authorities.push(authority);
            }
            let mut task = tokio::spawn({
                let config = config.clone();
                let feed = feed.clone();
                async move { recover_spans(&config, &feed, source).await }
            });
            let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
            let waiting = loop {
                ensure!(!task.is_finished(), "external role did not block its drain");
                let first: Option<u64> = sqlx::query_scalar("SELECT session_id FROM tidb_cdc.worker_connections WHERE feed=? AND epoch>0 ORDER BY epoch DESC LIMIT 1")
                .bind(roles[0].as_bytes()).fetch_optional(&mut observer).await?;
                let second: Option<u64> =
                    sqlx::query_scalar("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                        .bind(roles[2].as_bytes())
                        .fetch_optional(&mut observer)
                        .await?;
                let fourth: Option<u64> =
                    sqlx::query_scalar("SELECT epoch FROM tidb_cdc.worker_sessions WHERE feed=?")
                        .bind(roles[3].as_bytes())
                        .fetch_optional(&mut observer)
                        .await?;
                if let Some(id) = first.filter(|_| {
                    second.is_some_and(|epoch| epoch > authorities[1].epoch)
                        && fourth.is_some_and(|epoch| epoch > authorities[2].epoch)
                }) {
                    break id;
                }
                ensure!(
                    tokio::time::Instant::now() < deadline,
                    "independent second drain did not finish behind blocked first role"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            ensure!(
                sqlx::query_scalar::<_, i64>("SELECT 1")
                    .fetch_one(&mut workers[1])
                    .await
                    .is_err(),
                "old transaction connection survived its role drain"
            );
            let marker_ts: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&marker)
                    .fetch_one(&mut observer)
                    .await?;
            ensure!(marker_ts == 10, "drained transaction advanced checkpoint");
            let alive: i64 = sqlx::query_scalar("SELECT 1")
                .fetch_one(&mut workers[0])
                .await?;
            ensure!(
                alive == 1,
                "more than two drains ran past the blocked first partition"
            );
            if cancel {
                task.abort();
                ensure!(
                    (&mut task).await.unwrap_err().is_cancelled(),
                    "drain task was not cancelled"
                );
                // The abandoned waiting socket must disappear, while the external
                // lock holder and the not-yet-visited role keep their real sessions.
                let version: String = sqlx::query_scalar("SELECT VERSION()")
                    .fetch_one(&mut observer)
                    .await?;
                let processlist = if version.contains("TiDB") {
                    "cluster_processlist"
                } else {
                    "processlist"
                };
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                loop {
                    let count: i64 = sqlx::query_scalar(&format!(
                        "SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID=?"
                    ))
                    .bind(waiting)
                    .fetch_one(&mut observer)
                    .await?;
                    if count == 0 {
                        break;
                    }
                    ensure!(
                        tokio::time::Instant::now() < deadline,
                        "cancelled drain socket remained live"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            let alive: i64 = sqlx::query_scalar("SELECT 1")
                .fetch_one(&mut external)
                .await?;
            ensure!(alive == 1, "unregistered external lock holder was killed");
            let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
                .bind(lock_name(&roles[0]))
                .fetch_one(&mut external)
                .await?;
            ensure!(released == Some(1), "external lock was stolen");
            if cancel {
                recover_spans(&config, &feed, source).await?;
            } else {
                task.await??;
            }
            let remaining: u64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=?")
            .bind(format!("{}/span/",slot(&feed)).len()as u64).bind(format!("{}/span/",slot(&feed))).fetch_one(&mut observer).await?;
            ensure!(remaining == 0, "span drain left registrations");
            ensure!(
                crate::sql_session::claim(
                    &mut observer,
                    Some(&authorities[1]),
                    &roles[2],
                    Some(source)
                )
                .await
                .is_err(),
                "old role authority reconnected after its Work was burned"
            );
            parent.check().await?;
            // A stale maintainer cannot kill a new worker generation.
            let replacement = root
                .assign(&feed, b"replacement".to_vec(), &root.capture_id)
                .await?;
            let current = replacement
                .assign(&roles[2], b"current".to_vec(), &root.capture_id)
                .await?;
            let mut fresh = crate::sql_sink::connect(&target).await?;
            crate::sql_session::claim(&mut fresh, Some(&current), &roles[2], Some(source)).await?;
            ensure!(
                recover_spans(&config, &feed, source).await.is_err(),
                "stale maintainer drained current worker"
            );
            let alive: i64 = sqlx::query_scalar("SELECT 1").fetch_one(&mut fresh).await?;
            ensure!(alive == 1, "stale maintainer killed current SQL session");
            crate::sql_session::release(&mut fresh, &roles[2]).await?;
            fresh.close().await?;
            external.close().await?;
            results.push(json!({"cancelled":cancel,"second_partition_completed_while_first_blocked":true,"first_partition_later_role_remained_live":true,"old_transaction_rolled_back":true,"checkpoint_unchanged":true,"external_holder_not_killed":true,"all_registrations_released":true,"stale_role_rejected":true,"stale_maintainer_rejected":true}));
        }
        observer.close().await?;
        presence.close().await;
        println!(
            "SPAN_DRAIN_RESULT {}",
            json!({"completed":true,"maximum_drains":2,"cases":results})
        );
        Ok(())
    }
}
