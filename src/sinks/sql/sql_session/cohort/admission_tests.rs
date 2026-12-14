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
        let mut tokens = std::collections::BTreeSet::new();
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
    let checkpoint: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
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
