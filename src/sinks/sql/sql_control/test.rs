use super::*;
use sqlx::{Connection, Executor};
use std::time::Duration;

async fn id(session: &mut Session) -> u64 {
    sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut **session)
        .await
        .unwrap()
}
async fn gone(observer: &mut MySqlConnection, ids: &[u64]) {
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *observer)
        .await
        .unwrap();
    let table = if version.contains("TiDB") {
        "cluster_processlist"
    } else {
        "processlist"
    };
    for _ in 0..100 {
        let mut count = 0;
        for id in ids {
            count += sqlx::query_scalar::<_, i64>(&format!(
                "SELECT COUNT(*) FROM information_schema.{table} WHERE ID={id}"
            ))
            .fetch_one(&mut *observer)
            .await
            .unwrap();
        }
        if count == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("control sessions did not close: {ids:?}");
}
fn finding(findings: &mut Vec<&'static str>, text: &'static str) {
    findings.push(text);
    println!("CONTROL: {text}");
}

#[tokio::test]
#[ignore = "requires disposable SQL and real PD via SQL_CONTROL_TEST_TARGET/PD"]
async fn real_native_control_lifetimes() {
    crate::failpoints::init().unwrap();
    let target = std::env::var("SQL_CONTROL_TEST_TARGET").unwrap();
    let pd = std::env::var("SQL_CONTROL_TEST_PD").unwrap();
    let expected: u64 = std::env::var("SQL_CONTROL_EXPECT_CAPACITY")
        .unwrap()
        .parse()
        .unwrap();
    let token = uuid::Uuid::new_v4().simple().to_string();
    let (failed, _) = tokio::sync::watch::channel(false);
    let mut presence = crate::presence::Presence::register(
        &pd,
        &format!("control-{token}"),
        "127.0.0.1:1",
        failed,
    )
    .await
    .unwrap();
    assert!(presence.try_lead().await.unwrap());
    let root = presence.authority().unwrap();
    let source = crate::source::Pd::connect(&pd).await.unwrap().cluster_id;
    let feed = format!("{source}:managed:{token}:control");
    let parent = root
        .assign(&feed, b"parent".to_vec(), &root.capture_id)
        .await
        .unwrap();
    let slot = crate::dispatcher::slot(&feed);
    let child = parent
        .assign(&slot, b"child".to_vec(), &root.capture_id)
        .await
        .unwrap();
    let pool = open(&target).await.unwrap();
    assert_eq!(pool.capacity(), expected);
    let mut observer = crate::sql_sink::connect(&target).await.unwrap();
    let scope = format!("ctl_{token}");
    observer
        .execute(format!("CREATE DATABASE `{scope}`").as_str())
        .await
        .unwrap();
    observer
        .execute(format!("CREATE TABLE `{scope}`.t(id INT PRIMARY KEY)").as_str())
        .await
        .unwrap();
    let mut findings = Vec::new();
    let cohort = cohort_lifetimes(&pool, &child, &feed, &mut observer, &scope).await;
    finding(&mut findings, "bounded cohort retains every SQL role; conflict and late member fencing roll back all markers; cancellation closes the real multi-role session");
    let create_replay = crate::ddl_job::replay_tests::real_cases(
        &pool,
        &child,
        &feed,
        &scope,
        &target,
        &pd,
        &mut observer,
    )
    .await;
    finding(&mut findings, "convergent CREATE replay verifies held admission, checkpoint and identity; owned TiDB cases cover missing submission, a late CREATE, schema mismatch and stale ownership");
    let index_replay = crate::ddl_job::replay_tests::real_index_cases(
        &pool,
        &child,
        &feed,
        &scope,
        &target,
        &pd,
        &mut observer,
    )
    .await;
    let drop_column_replay = crate::ddl_job::replay_tests::real_drop_cases(
        &pool,
        &child,
        &feed,
        &scope,
        &target,
        &pd,
        &mut observer,
        false,
    )
    .await;
    let drop_index_replay = crate::ddl_job::replay_tests::real_drop_cases(
        &pool,
        &child,
        &feed,
        &scope,
        &target,
        &pd,
        &mut observer,
        true,
    )
    .await;
    let truncate_replay = crate::ddl_job::replay_tests::real_truncate_cases(
        &pool, &child, &feed, &scope, &target, &pd, &mut observer,
    )
    .await;
    let mut held = Vec::new();
    let mut ids = Vec::new();
    for n in 0..expected {
        let mut session = Session::open(
            pool.clone(),
            Some(&child),
            &feed,
            format!("{feed}/ddl/test-{n}"),
        )
        .await
        .unwrap();
        session.check_admission().await.unwrap();
        session.release_gate().await.unwrap();
        assert!(session.check_admission().await.is_err());
        ids.push(id(&mut session).await);
        session
            .execute(format!("SET @control_probe={n}").as_str())
            .await
            .unwrap();
        held.push(session);
    }
    assert_eq!(
        ids.iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        expected as usize
    );
    for session in &mut held {
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT 1")
                .fetch_one(&mut **session)
                .await
                .unwrap(),
            1
        );
    }
    finding(
        &mut findings,
        "control capacity is four or forced one; distinct live roles do not fence peers",
    );
    let uri = format!(
        "{}{}worker-count=1",
        target,
        if target.contains('?') { '&' } else { '?' }
    );
    let dml = crate::sql_pool::Pool::open(&uri).await.unwrap();
    assert_eq!(dml.capacity(), 2);
    let first = dml.take().await.unwrap();
    let second = dml.take().await.unwrap();
    first.release().await.unwrap();
    second.release().await.unwrap();
    dml.close().await.unwrap();
    finding(
        &mut findings,
        "a full control pool leaves both worker-plus-one DML slots available",
    );

    let waiting = tokio::spawn({
        let pool = pool.clone();
        async move { pool.take().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished());
    waiting.abort();
    assert!(matches!(waiting.await, Err(error) if error.is_cancelled()));
    let released = held.pop().unwrap();
    let old = *ids.last().unwrap();
    released.finish().await.unwrap();
    let mut reused = Session::open(
        pool.clone(),
        Some(&child),
        &feed,
        format!("{feed}/ddl/reused"),
    )
    .await
    .unwrap();
    reused.release_gate().await.unwrap();
    assert_eq!(id(&mut reused).await, old);
    let marker: i64 = sqlx::query_scalar("SELECT @control_probe")
        .fetch_one(&mut *reused)
        .await
        .unwrap();
    assert_eq!(marker, expected as i64 - 1);
    reused.finish().await.unwrap();
    for session in held.drain(..) {
        session.finish().await.unwrap();
    }
    finding(&mut findings, "an exhausted pool queues and cancels waiters without losing capacity; healthy physical sessions are reused");

    let mut dirty = Session::open(
        pool.clone(),
        Some(&child),
        &feed,
        format!("{feed}/ddl/dirty"),
    )
    .await
    .unwrap();
    dirty.release_gate().await.unwrap();
    let dirty_id = id(&mut dirty).await;
    dirty.execute("BEGIN").await.unwrap();
    dirty
        .execute(format!("INSERT INTO `{scope}`.t VALUES(1)").as_str())
        .await
        .unwrap();
    drop(dirty);
    gone(&mut observer, &[dirty_id]).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(&format!("SELECT COUNT(*) FROM `{scope}`.t"))
            .fetch_one(&mut observer)
            .await
            .unwrap(),
        0
    );
    let mut replacement = Session::open(
        pool.clone(),
        Some(&child),
        &feed,
        format!("{feed}/ddl/replacement"),
    )
    .await
    .unwrap();
    replacement.release_gate().await.unwrap();
    assert_ne!(id(&mut replacement).await, dirty_id);
    replacement.finish().await.unwrap();
    finding(&mut findings, "dropping an uncommitted lease closes its physical session and rolls back instead of returning it idle");

    let timeout_uri = format!(
        "{}{}read-timeout=100ms",
        target,
        if target.contains('?') { '&' } else { '?' }
    );
    let timeouts = open(&timeout_uri).await.unwrap();
    let mut timed = Session::open(
        timeouts.clone(),
        Some(&child),
        &feed,
        format!("{feed}/ddl/timeout"),
    )
    .await
    .unwrap();
    timed.release_gate().await.unwrap();
    let timed_id = id(&mut timed).await;
    assert!(timed.execute("SELECT SLEEP(2)").await.is_err());
    timed.reconnect_status().await.unwrap();
    let status_id = id(&mut timed).await;
    assert_ne!(status_id, timed_id);
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut observer)
        .await
        .unwrap();
    let table = if version.contains("TiDB") {
        "cluster_processlist"
    } else {
        "processlist"
    };
    assert_eq!(sqlx::query_scalar::<_, i64>(&format!("SELECT COUNT(*) FROM information_schema.{table} WHERE ID={timed_id} AND INFO='SELECT SLEEP(2)'"))
        .fetch_one(&mut observer).await.unwrap(), 1, "status reconnect must not kill the still-running old command");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT 1")
            .fetch_one(&mut *timed)
            .await
            .unwrap(),
        1
    );
    timed.finish().await.unwrap();
    gone(&mut observer, &[timed_id]).await;
    timeouts.close().await.unwrap();
    gone(&mut observer, &[status_id]).await;
    finding(&mut findings, "a real socket timeout discards the unread connection and borrows status capacity without killing the old server command");

    let mut closing_ids = Vec::new();
    for n in 0..expected {
        let mut session = Session::open(
            pool.clone(),
            Some(&child),
            &feed,
            format!("{feed}/ddl/closing-{n}"),
        )
        .await
        .unwrap();
        session.release_gate().await.unwrap();
        closing_ids.push(id(&mut session).await);
        held.push(session);
    }
    let waiting = tokio::spawn({
        let pool = pool.clone();
        async move { pool.take().await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished());
    pool.close().await.unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .unwrap(),
        Err(sqlx::Error::PoolClosed)
    ));
    for session in held.drain(..) {
        session.finish().await.unwrap();
    }
    gone(&mut observer, &closing_ids).await;
    finding(&mut findings, "closing wakes a blocked borrower and closes outstanding leases when their owned operations drain");

    let stale = open(&target).await.unwrap();
    let session = Session::open(
        stale.clone(),
        Some(&child),
        &feed,
        format!("{feed}/ddl/stale"),
    )
    .await
    .unwrap();
    session.finish().await.unwrap();
    let _newer = parent
        .assign(&slot, b"replacement".to_vec(), &root.capture_id)
        .await
        .unwrap();
    assert!(Session::open(
        stale.clone(),
        Some(&child),
        &feed,
        format!("{feed}/ddl/late")
    )
    .await
    .is_err());
    stale.close().await.unwrap();
    finding(
        &mut findings,
        "a pooled reconnect still proves the current assignment and cannot admit a stale owner",
    );
    let witnesses: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE LEFT(feed,?)=? AND IS_USED_LOCK(CONCAT('ticdc-rs-session:',LEFT(SHA2(token,256),40))) IS NOT NULL")
        .bind(feed.len() as u64).bind(feed.as_bytes()).fetch_one(&mut observer).await.unwrap();
    assert_eq!(witnesses, 0);
    observer
        .execute(format!("DROP DATABASE `{scope}`").as_str())
        .await
        .unwrap();
    observer.close().await.unwrap();
    presence.close().await;
    println!(
        "CONTROL_RECEIPT {}",
        serde_json::json!({"capacity":expected,"control_ids":ids,"closing_ids":closing_ids,"dirty_id":dirty_id,"timed_id":timed_id,"status_id":status_id,"findings":findings,"cohort":cohort,"create_replay":create_replay,"index_replay":index_replay,"drop_column_replay":drop_column_replay,"drop_index_replay":drop_index_replay,"truncate_replay":truncate_replay})
    );
}

async fn cohort_lifetimes(
    pool: &Arc<Pool>,
    parent: &Authority,
    feed: &str,
    observer: &mut MySqlConnection,
    scope: &str,
) -> serde_json::Value {
    crate::worker::metadata(observer).await.unwrap();
    let mut members = Vec::new();
    let mut roles = Vec::new();
    for n in 0..3 {
        let role = format!("{feed}/cohort/{n}");
        members.push(
            parent
                .assign(&role, b"member".to_vec(), &parent.capture_id)
                .await
                .unwrap(),
        );
        roles.push(format!("{role}/block"));
    }
    let joined = Authority::intersect(&members).await.unwrap();
    let mut session = Session::open_many(pool.clone(), Some(&joined), feed, roles.clone())
        .await
        .unwrap();
    let connection = id(&mut session).await;
    let mut tokens = std::collections::BTreeSet::new();
    for role in &roles {
        let (owner, token): (u64, Vec<u8>) = sqlx::query_as("SELECT session_id,token FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=?")
            .bind(role.as_bytes()).bind(connection).fetch_one(&mut *observer).await.unwrap();
        assert_eq!(owner, connection);
        assert!(tokens.insert(token));
    }
    sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,99,'{}')")
        .bind(feed)
        .execute(&mut *observer)
        .await
        .unwrap();
    sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,100,'{}')")
        .bind(feed)
        .execute(&mut *observer)
        .await
        .unwrap();
    sqlx::query("INSERT INTO tidb_cdc.span_blocks VALUES(?,'part1',101)")
        .bind(feed)
        .execute(&mut *observer)
        .await
        .unwrap();
    let spans = vec!["part0".into(), "part1".into(), "part2".into()];
    assert!(
        crate::ddl_block::accept_many(&mut session, feed, &spans, 100, Some(&joined))
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed=? AND span<>'part1'"
        )
        .bind(feed)
        .fetch_one(&mut *observer)
        .await
        .unwrap(),
        0
    );
    sqlx::query("UPDATE tidb_cdc.span_blocks SET ts=100 WHERE feed=?")
        .bind(feed)
        .execute(&mut *observer)
        .await
        .unwrap();
    for _ in 0..2 {
        crate::ddl_block::accept_many(&mut session, feed, &spans, 100, Some(&joined))
            .await
            .unwrap();
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed=? AND ts=100"
        )
        .bind(feed)
        .fetch_one(&mut *observer)
        .await
        .unwrap(),
        3
    );
    assert_eq!(
        sqlx::query_scalar::<_, u64>("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(feed)
            .fetch_one(&mut *observer)
            .await
            .unwrap(),
        99
    );
    session.finish().await.unwrap();
    for role in &roles {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM tidb_cdc.worker_connections WHERE feed=? AND session_id=?"
            )
            .bind(role.as_bytes())
            .bind(connection)
            .fetch_one(&mut *observer)
            .await
            .unwrap(),
            0
        );
    }
    // A newer assignment arriving after SQL admission must still abort the
    // transaction, including inserts for members whose own assignment is valid.
    let mut late = Session::open_many(pool.clone(), Some(&joined), feed, roles.clone())
        .await
        .unwrap();
    let _replacement = parent
        .assign(
            &format!("{feed}/cohort/1"),
            b"replacement".to_vec(),
            &parent.capture_id,
        )
        .await
        .unwrap();
    let late_spans = vec!["late0".into(), "late1".into(), "late2".into()];
    assert!(
        crate::ddl_block::accept_many(&mut late, feed, &late_spans, 100, Some(&joined))
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed=? AND span LIKE 'late%'"
        )
        .bind(feed)
        .fetch_one(&mut *observer)
        .await
        .unwrap(),
        0
    );
    late.finish().await.unwrap();
    // Opening a later invalid role after a successful claim must discard the
    // socket and the gate rather than putting partial ownership into the pool.
    let partial = format!("{feed}/cohort/partial");
    assert!(Session::open_many(
        pool.clone(),
        Some(parent),
        feed,
        vec![partial.clone(), "zz-invalid-role".into()]
    )
    .await
    .is_err());
    let partial_id: u64 =
        sqlx::query_scalar("SELECT session_id FROM tidb_cdc.worker_sessions WHERE feed=?")
            .bind(partial.as_bytes())
            .fetch_one(&mut *observer)
            .await
            .unwrap();
    gone(observer, &[partial_id]).await;
    let (send, receive) = tokio::sync::oneshot::channel();
    let held = tokio::spawn({
        let (pool, parent, feed, scope, roles) = (
            pool.clone(),
            parent.clone(),
            feed.to_owned(),
            scope.to_owned(),
            roles.clone(),
        );
        async move {
            let mut session = Session::open_many(pool, Some(&parent), &feed, roles)
                .await
                .unwrap();
            let connection = id(&mut session).await;
            session.execute("BEGIN").await.unwrap();
            session
                .execute(format!("INSERT INTO `{scope}`.t VALUES(81)").as_str())
                .await
                .unwrap();
            send.send(connection).unwrap();
            std::future::pending::<()>().await;
            session.finish().await.unwrap();
        }
    });
    let cancelled = receive.await.unwrap();
    held.abort();
    assert!(held.await.unwrap_err().is_cancelled());
    gone(observer, &[cancelled]).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(&format!("SELECT COUNT(*) FROM `{scope}`.t WHERE id=81"))
            .fetch_one(&mut *observer)
            .await
            .unwrap(),
        0
    );
    for table in ["span_blocks", "pending_ddl", "checkpoints"] {
        sqlx::query(&format!("DELETE FROM tidb_cdc.{table} WHERE feed=?"))
            .bind(feed)
            .execute(&mut *observer)
            .await
            .unwrap();
    }
    let mut clean = Session::open_many(pool.clone(), Some(parent), feed, roles.clone())
        .await
        .unwrap();
    assert_ne!(id(&mut clean).await, cancelled);
    clean.finish().await.unwrap();
    serde_json::json!({"roles":roles,"connection":connection,"partial_id":partial_id,"cancelled_id":cancelled,"markers":3,"late_markers":0})
}
