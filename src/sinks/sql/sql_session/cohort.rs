//! Bounded control cohorts retain one SQL witness and epoch for every role.
//! Contended takeovers use the ordinary per-role kill-and-drain protocol.
use super::*;
use sqlx::{MySql, QueryBuilder};

fn selection<'a>(query: &mut QueryBuilder<'a, MySql>, feeds: &'a [String]) {
    query.push("feed IN (");
    let mut list = query.separated(",");
    for feed in feeds {
        list.push_bind(feed.as_bytes());
    }
    query.push(")");
}

async fn locks(
    down: &mut MySqlConnection,
    names: &[String],
    acquire: bool,
) -> Result<Vec<Option<i64>>> {
    let mut query = QueryBuilder::<MySql>::new("SELECT ");
    for (index, name) in names.iter().enumerate() {
        if index != 0 {
            query.push(",");
        }
        query
            .push(if acquire {
                "GET_LOCK("
            } else {
                "RELEASE_LOCK("
            })
            .push_bind(name);
        query.push(if acquire { ",0)" } else { ")" });
    }
    let row = query.build().fetch_one(down).await?;
    (0..names.len())
        .map(|index| row.try_get(index).map_err(Into::into))
        .collect()
}

pub(crate) async fn claim_many(
    down: &mut MySqlConnection,
    authority: Option<&Authority>,
    feeds: &[String],
) -> Result<()> {
    let Some(authority) = authority else {
        return Ok(());
    };
    ensure!(
        !feeds.is_empty() && feeds.len() <= 8 && feeds.windows(2).all(|pair| pair[0] < pair[1]),
        "invalid managed SQL role cohort"
    );
    if feeds.len() == 1
        || feeds
            .iter()
            .any(|feed| !feed.contains(":managed:") || feed.len() > 512)
    {
        for feed in feeds {
            claim(down, Some(authority), feed, None).await?;
        }
        return Ok(());
    }
    authority.check().await?;
    let fast = tokio::time::timeout(
        Duration::from_secs(10),
        claim_uncontended(down, authority, feeds),
    )
    .await
    .context("SQL control cohort admission timed out")??;
    if !fast {
        for feed in feeds {
            claim(down, Some(authority), feed, None).await?;
        }
    }
    Ok(())
}

async fn claim_uncontended(
    down: &mut MySqlConnection,
    authority: &Authority,
    feeds: &[String],
) -> Result<bool> {
    let (connection, _) = prepare(down).await?;
    let mut query = QueryBuilder::<MySql>::new(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE ",
    );
    selection(&mut query, feeds);
    query.push(" AND epoch<=").push_bind(authority.epoch);
    let existing: u64 = query.build_query_scalar().fetch_one(&mut *down).await?;
    if existing != 0 {
        return Ok(false);
    }
    let tokens = feeds
        .iter()
        .map(|_| uuid::Uuid::new_v4())
        .collect::<Vec<_>>();
    let witnesses = tokens
        .iter()
        .map(|token| witness_name(token.as_bytes()))
        .collect::<Vec<_>>();
    let mut query = QueryBuilder::<MySql>::new(
        "INSERT IGNORE INTO tidb_cdc.worker_sessions (feed,etcd_cluster,epoch,session_id,token) ",
    );
    query.push_values(feeds, |mut row, feed| {
        row.push_bind(feed.as_bytes())
            .push_bind(authority.etcd_cluster)
            .push("0")
            .push("0")
            .push_bind([0u8; 16].as_slice());
    });
    query.build().execute(&mut *down).await?;
    ensure!(
        locks(down, &witnesses, true)
            .await?
            .iter()
            .all(|held| *held == Some(1)),
        "cannot acquire unique SQL cohort witnesses"
    );
    let mut query = QueryBuilder::<MySql>::new(
        "INSERT INTO tidb_cdc.worker_connections (feed,token,etcd_cluster,epoch,session_id) ",
    );
    query.push_values(feeds.iter().zip(&tokens), |mut row, (feed, token)| {
        row.push_bind(feed.as_bytes())
            .push_bind(token.as_bytes().as_slice())
            .push_bind(authority.etcd_cluster)
            .push_bind(authority.epoch)
            .push_bind(connection);
    });
    query.build().execute(&mut *down).await?;
    let mut query = QueryBuilder::<MySql>::new("UPDATE tidb_cdc.worker_sessions SET epoch=");
    query
        .push_bind(authority.epoch)
        .push(",session_id=")
        .push_bind(connection)
        .push(",token=CASE feed ");
    for (feed, token) in feeds.iter().zip(&tokens) {
        query
            .push("WHEN ")
            .push_bind(feed.as_bytes())
            .push(" THEN ")
            .push_bind(token.as_bytes().as_slice())
            .push(" ");
    }
    query
        .push("END WHERE etcd_cluster=")
        .push_bind(authority.etcd_cluster)
        .push(" AND epoch<=")
        .push_bind(authority.epoch)
        .push(" AND ");
    selection(&mut query, feeds);
    query.build().execute(&mut *down).await?;
    let names = feeds.iter().map(|feed| name(feed)).collect::<Vec<_>>();
    let held = locks(down, &names, true).await?;
    ensure!(
        held.iter().all(|value| matches!(value, Some(0 | 1))),
        "SQL target does not support session advisory locks"
    );
    if held.contains(&Some(0)) {
        release_registered(down, feeds).await?;
        return Ok(false);
    }
    let mut query = QueryBuilder::<MySql>::new(
        "SELECT feed,etcd_cluster,epoch,token FROM tidb_cdc.worker_sessions WHERE ",
    );
    selection(&mut query, feeds);
    let rows = query.build().fetch_all(&mut *down).await?;
    ensure!(
        rows.len() == feeds.len(),
        "incomplete SQL cohort epoch proof"
    );
    for row in rows {
        let feed: Vec<u8> = row.try_get("feed")?;
        let index = feeds
            .iter()
            .position(|key| key.as_bytes() == feed)
            .context("foreign SQL cohort role")?;
        let valid = row.try_get::<u64, _>("etcd_cluster")? == authority.etcd_cluster
            && row.try_get::<u64, _>("epoch")? == authority.epoch
            && row.try_get::<Vec<u8>, _>("token")? == tokens[index].as_bytes();
        if !valid {
            authority.fail();
            anyhow::bail!(
                "SQL worker was fenced by a newer owner or session: role={}",
                feeds[index]
            );
        }
    }
    authority.check().await?;
    Ok(true)
}

pub(crate) async fn release_many(down: &mut MySqlConnection, feeds: &[String]) -> Result<()> {
    ensure!(
        !feeds.is_empty() && feeds.len() <= 8,
        "invalid SQL release cohort"
    );
    release_registered(down, feeds).await
}

// At most eight execution roles plus their SQL DDL gate. Public role cohorts
// retain their existing bound; only this control operation includes the gate.
async fn release_registered(down: &mut MySqlConnection, feeds: &[String]) -> Result<()> {
    ensure!(
        !feeds.is_empty() && feeds.len() <= 9,
        "invalid SQL control registration set"
    );
    if feeds.len() == 1 {
        return release(down, &feeds[0]).await;
    }
    let mut query = QueryBuilder::<MySql>::new(
        "SELECT token FROM tidb_cdc.worker_connections WHERE session_id=CONNECTION_ID() AND ",
    );
    selection(&mut query, feeds);
    let tokens: Vec<Vec<u8>> = query.build_query_scalar().fetch_all(&mut *down).await?;
    for chunk in tokens.chunks(9) {
        let witnesses = chunk
            .iter()
            .map(|token| witness_name(token))
            .collect::<Vec<_>>();
        locks(down, &witnesses, false).await?;
    }
    let mut query = QueryBuilder::<MySql>::new(
        "DELETE FROM tidb_cdc.worker_connections WHERE session_id=CONNECTION_ID() AND ",
    );
    selection(&mut query, feeds);
    query.build().execute(&mut *down).await?;
    let names = feeds.iter().map(|feed| name(feed)).collect::<Vec<_>>();
    locks(down, &names, false).await?;
    Ok(())
}

/// A control operation registers its SQL gate and execution roles under the
/// same fresh KV admission. The uncontended path checks every witness/epoch;
/// a conflict retains the gate-first kill-and-drain protocol.
pub(crate) async fn claim_control(
    down: &mut MySqlConnection,
    authority: Option<&Authority>,
    feed: &str,
    roles: &[String],
) -> Result<Option<crate::presence::Admission>> {
    let Some(authority) = authority else {
        return Ok(None);
    };
    let gate = Role::DdlGate.key(feed);
    ensure!(
        !roles.is_empty()
            && roles.len() <= 8
            && roles.windows(2).all(|pair| pair[0] < pair[1])
            && !roles.contains(&gate),
        "invalid control gate role cohort"
    );
    let admission = authority.admit(&gate).await?;
    let mut all = roles.to_vec();
    all.push(gate.clone());
    all.sort();

    let eligible = all
        .iter()
        .all(|role| role.contains(":managed:") && role.len() <= 512);
    let fast = if eligible {
        admission.authority.check().await?;
        tokio::time::timeout(
            Duration::from_secs(10),
            claim_uncontended(down, &admission.authority, &all),
        )
        .await
        .context("SQL control gate cohort admission timed out")??
    } else {
        false
    };
    if !fast {
        claim(down, Some(&admission.authority), &gate, None).await?;

        claim_many(down, Some(&admission.authority), roles).await?;
    }
    Ok(Some(admission))
}

pub(crate) async fn release_control(
    down: &mut MySqlConnection,
    feed: &str,
    roles: &[String],
    gate: &mut Option<crate::presence::Admission>,
) -> Result<()> {
    if let Some(mut admission) = gate.take() {
        let mut all = roles.to_vec();
        all.push(Role::DdlGate.key(feed));
        all.sort();
        ensure!(
            all.windows(2).all(|pair| pair[0] < pair[1]),
            "duplicate control gate release role"
        );

        release_registered(down, &all).await?;

        admission.close().await;
    } else {
        release_many(down, roles).await?;
    }
    Ok(())
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    use crate::{sql_control::Session, sql_pool::Pool};
    use sqlx::Connection;

    async fn questions(connection: &mut MySqlConnection, mysql: bool) -> Option<u64> {
        if !mysql {
            return None;
        }
        let (_, value): (String, String) = sqlx::query_as("SHOW SESSION STATUS LIKE 'Questions'")
            .fetch_one(connection)
            .await
            .unwrap();
        Some(value.parse().unwrap())
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_CONTROL_TEST_TARGET/PD; MySQL query evidence needs TABLE general log"]
    async fn real_control_gate_and_roles() {
        let target = std::env::var("SQL_CONTROL_TEST_TARGET").unwrap();
        let pd_url = std::env::var("SQL_CONTROL_TEST_PD").unwrap();
        let token = uuid::Uuid::new_v4().simple().to_string();
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence = crate::presence::Presence::register(
            &pd_url,
            &format!("gate-budget-{token}"),
            "127.0.0.1:1",
            failed,
        )
        .await
        .unwrap();
        assert!(presence.try_lead().await.unwrap());
        let root = presence.authority().unwrap();
        let source = crate::source::Pd::connect(&pd_url)
            .await
            .unwrap()
            .cluster_id;
        let feed = format!("{source}:managed:{token}:gate-budget");
        let child = root
            .assign(&feed, b"child".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let mut observer = crate::sql_sink::connect(&target).await.unwrap();
        crate::worker::metadata(&mut observer).await.unwrap();
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        let mysql = !version.contains("TiDB");
        if mysql {
            assert_eq!(version, "8.0.36");
            let log: i64 = sqlx::query_scalar("SELECT @@GLOBAL.general_log")
                .fetch_one(&mut observer)
                .await
                .unwrap();
            let output: String = sqlx::query_scalar("SELECT @@GLOBAL.log_output")
                .fetch_one(&mut observer)
                .await
                .unwrap();
            assert_eq!(log, 1);
            assert!(output.contains("TABLE"));
        }
        let pool = Pool::new(&target, 1, 1).unwrap();
        let mut previous_epoch = 0;
        let mut budgets = Vec::new();
        for count in [1usize, 3, 8] {
            let roles = (0..count)
                .map(|n| format!("{feed}/roles-{count}/{n}"))
                .collect::<Vec<_>>();
            Session::open_many(pool.clone(), Some(&child), &feed, roles.clone())
                .await
                .unwrap()
                .finish()
                .await
                .unwrap();
            let mut connection = pool.take().await.unwrap();
            let physical: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            let before = questions(&mut connection, mysql).await;
            connection.release().await.unwrap();
            let mut session = Session::open_many(pool.clone(), Some(&child), &feed, roles.clone())
                .await
                .unwrap();
            let opened = questions(&mut session, mysql).await;
            session.check_admission().await.unwrap();
            let mut all = roles.clone();
            all.push(Role::DdlGate.key(&feed));
            all.sort();
            let mut tokens = crate::compat::collections::BTreeSet::new();
            let mut epoch = None;
            for role in &all {
                let (holder, saved_epoch, witness): (u64, u64, Vec<u8>) = sqlx::query_as(
                    "SELECT session_id,epoch,token FROM tidb_cdc.worker_connections WHERE feed=?",
                )
                .bind(role.as_bytes())
                .fetch_one(&mut observer)
                .await
                .unwrap();
                assert_eq!(holder, physical);
                assert_eq!(witness.len(), 16);
                assert!(tokens.insert(witness));
                assert!(epoch.is_none_or(|value| value == saved_epoch));
                epoch = Some(saved_epoch);
            }
            assert!(epoch.unwrap() > previous_epoch);
            previous_epoch = epoch.unwrap();
            let before_finish = questions(&mut session, mysql).await;
            session.finish().await.unwrap();
            let mut connection = pool.take().await.unwrap();
            let finished = questions(&mut connection, mysql).await;
            let after_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut *connection)
                .await
                .unwrap();
            assert_eq!(physical, after_id);
            let remaining: u64 = sqlx::query_scalar(
            "SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.worker_connections WHERE session_id=?",
        )
        .bind(physical)
        .fetch_one(&mut observer)
        .await
        .unwrap();
            assert_eq!(remaining, 0);
            connection.release().await.unwrap();
            let row = serde_json::json!({"roles":count,"registered_roles_including_gate":all.len(),"distinct_tokens":tokens.len(),"same_physical_connection":true,"epoch":epoch,"open_questions":opened.zip(before).map(|(a,b)|a-b),"finish_questions":finished.zip(before_finish).map(|(a,b)|a-b),"all_registrations_released":true});
            println!("GATE_ROLE_BUDGET {row}");
            budgets.push(row);
        }

        // A live SQL gate without a witness registration cannot authorize KILL.
        // Even with free operation roles, opening must wait, then cancellation
        // must close its real socket and permit a later clean admission.
        let blocked_feed = format!("{source}:managed:{token}:unregistered-gate");
        let blocked_parent = root
            .assign(&blocked_feed, b"guard".to_vec(), &root.capture_id)
            .await
            .unwrap();
        let gate = Role::DdlGate.key(&blocked_feed);
        let lock = name(&gate);
        let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
            .bind(&lock)
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(held, Some(1));
        sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,10,'{}')")
            .bind(&blocked_feed)
            .execute(&mut observer)
            .await
            .unwrap();
        let roles = (0..8)
            .map(|n| format!("{blocked_feed}/roles/{n}"))
            .collect::<Vec<_>>();
        let running = {
            let pool = pool.clone();
            let parent = blocked_parent.clone();
            let feed = blocked_feed.clone();
            let roles = roles.clone();
            tokio::spawn(async move {
                let mut session = Session::open_many(pool, Some(&parent), &feed, roles).await?;
                sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=11 WHERE feed=?")
                    .bind(&feed)
                    .execute(&mut *session)
                    .await?;
                session.finish().await?;
                Ok::<_, anyhow::Error>(())
            })
        };
        let mut waiting = None;
        let mut attempts = 0;
        for _ in 0..200 {
            assert!(
                !running.is_finished(),
                "unregistered live gate did not block control admission"
            );
            waiting = sqlx::query_scalar::<_, u64>("SELECT session_id FROM tidb_cdc.worker_connections WHERE feed=? ORDER BY epoch DESC LIMIT 1")
            .bind(gate.as_bytes()).fetch_optional(&mut observer).await.unwrap();
            if let Some(id) = waiting {
                if mysql {
                    attempts = sqlx::query_scalar::<_, u64>("SELECT CAST(COUNT(*) AS UNSIGNED) FROM mysql.general_log WHERE thread_id=? AND command_type IN ('Query','Execute') AND argument LIKE 'SELECT GET_LOCK(%' AND (LOCATE(?,argument)>0 OR LOCATE(LOWER(HEX(?)),argument)>0)")
                    .bind(id).bind(&lock).bind(&lock).fetch_one(&mut observer).await.unwrap();
                    if attempts > 0 {
                        break;
                    }
                } else {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(waiting.is_some());
        if mysql {
            assert!(attempts > 0);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!running.is_finished());
        let checkpoint: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&blocked_feed)
                .fetch_one(&mut observer)
                .await
                .unwrap();
        assert_eq!(checkpoint, 10);
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());
        let still_live: i64 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(still_live, 1);
        let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
            .bind(&lock)
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(released, Some(1));
        let mut current = tokio::time::timeout(
            Duration::from_secs(20),
            Session::open_many(
                pool.clone(),
                Some(&blocked_parent),
                &blocked_feed,
                roles.clone(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        current.check_admission().await.unwrap();
        let current_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *current)
            .await
            .unwrap();
        assert_ne!(Some(current_id), waiting);
        current.finish().await.unwrap();
        let saved: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&blocked_feed)
            .fetch_one(&mut observer)
            .await
            .unwrap();
        assert_eq!(saved, 10);
        blocked_parent.check().await.unwrap();
        child.check().await.unwrap();
        pool.close().await.unwrap();
        observer.close().await.unwrap();
        presence.close().await;
        println!(
            "GATE_ROLE_INVARIANTS {}",
            serde_json::json!({"version":version,"budgets":budgets,"unregistered_gate_waited":true,"actual_mysql_gate_attempts":if mysql{Some(attempts)}else{None},"unregistered_holder_not_killed":true,"cancelled_socket_replaced":true,"checkpoint_preserved":true,"fresh_admission_after_release":true,"parent_authorities_retained":true})
        );
    }
}
