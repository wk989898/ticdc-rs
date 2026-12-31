//! SQL-only handoff for standalone replay. Admission serializes registration
//! against draining; a unique root witness rejects delayed range requests.
use crate::compat::collections::BTreeMap;
use crate::presence::Authority;
use anyhow::{ensure, Result};
use sqlx::MySqlConnection;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

#[derive(Default)]
struct Probe {
    started: AtomicU64,
    completed: tokio::sync::Mutex<Option<u64>>,
    connection: tokio::sync::Mutex<Option<MySqlConnection>>,
}
impl Probe {
    async fn tidb(&self, token: &str, url: &str) -> Result<()> {
        self.run(async {
            let mut idle = self.connection.lock().await;
            // Only successful cleanup returns the socket. Cancellation or any
            // uncertain response drops it while leaving the probe marker intact.
            let mut connection = if let Some(connection) = idle.take() {
                connection
            } else {
                crate::sql_sink::connect_witness(url).await?
            };
            ensure!(
                tidb_probe(&mut connection, token).await?,
                "redo SQL root session has ended"
            );
            *idle = Some(connection);
            Ok(())
        })
        .await
    }
    async fn run(&self, check: impl Future<Output = Result<()>>) -> Result<()> {
        // A request may share only a probe that started after its arrival.
        // Requests arriving during a probe require a subsequent probe. No
        // serial request can reuse an earlier completed liveness check.
        let observed = self.started.load(Ordering::Acquire);
        let mut completed = self.completed.lock().await;
        if completed.is_some_and(|generation| generation > observed) {
            return Ok(());
        }
        let generation = self.started.fetch_add(1, Ordering::AcqRel) + 1;
        // Failure or cancellation must never expose a previous success.
        *completed = None;
        check.await?;
        *completed = Some(generation);
        Ok(())
    }
}

#[derive(Default)]
pub(in crate::redo) struct Probes {
    roots: Mutex<BTreeMap<(String, String), Arc<Probe>>>,
}
impl Probes {
    pub(super) async fn alive(
        &self,
        down: &mut MySqlConnection,
        token: &str,
        url: &str,
    ) -> Result<()> {
        // MySQL witnesses are checked on each request's physical session.
        // Only TiDB's cluster-wide advisory witness uses shared probes.
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *down)
            .await?;
        if !version.contains("TiDB") {
            return alive(down, token, url).await;
        }
        let probe = {
            let key = (token.to_owned(), url.to_owned());
            let mut roots = self.roots.lock().unwrap();
            if !roots.contains_key(&key) && roots.len() >= 64 {
                let oldest = roots.keys().next().cloned().expect("nonempty probe map");
                roots.remove(&oldest);
            }
            roots.entry(key).or_default().clone()
        };
        probe.tidb(token, url).await
    }
}

fn gate(id: &str) -> String {
    format!("ticdc-redo-admit-{id}")
}
fn witness(token: &str) -> String {
    format!("ticdc-redo-session-{token}")
}
async fn lock(down: &mut MySqlConnection, name: &str) -> Result<()> {
    let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,10)")
        .bind(name)
        .fetch_one(down)
        .await?;
    ensure!(
        held == Some(1),
        "previous redo range admission did not drain"
    );
    Ok(())
}
async fn release(down: &mut MySqlConnection, name: &str) -> Result<()> {
    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(name)
        .execute(down)
        .await?;
    Ok(())
}
pub(in crate::redo) async fn start(down: &mut MySqlConnection, id: &str) -> Result<()> {
    let token = uuid::Uuid::new_v4().to_string();
    lock(down, &witness(&token)).await?;
    sqlx::query("REPLACE INTO tidb_cdc.redo_range_roots VALUES(?,?)")
        .bind(id)
        .bind(token)
        .execute(down)
        .await?;
    Ok(())
}
pub(super) async fn token(down: &mut MySqlConnection, id: &str) -> Result<String> {
    Ok(
        sqlx::query_scalar("SELECT token FROM tidb_cdc.redo_range_roots WHERE id=?")
            .bind(id)
            .fetch_one(down)
            .await?,
    )
}
fn number(error: &sqlx::Error) -> Option<u16> {
    error
        .as_database_error()?
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .map(|e| e.number())
}

/// A marker precedes every isolated TiDB probe. A dead or interrupted probe
/// keeps it permanently: session close can release the advisory gate before
/// its temporary row lock, which must never masquerade as the root witness.
async fn tidb_alive(url: &str, token: &str) -> Result<bool> {
    let mut probe = crate::sql_sink::connect_witness(url).await?;
    tidb_probe(&mut probe, token).await
}

async fn tidb_probe(probe: &mut MySqlConnection, token: &str) -> Result<bool> {
    let gate = format!("ticdc-redo-probe-{token}");
    let marker = format!("probe-{token}");
    lock(&mut *probe, &gate).await?;
    let unfinished: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.redo_range_roots WHERE id=?")
            .bind(&marker)
            .fetch_one(&mut *probe)
            .await?;
    ensure!(
        unfinished == 0,
        "redo SQL root session has ended or its previous witness probe did not finish"
    );
    sqlx::query("INSERT INTO tidb_cdc.redo_range_roots VALUES(?,?)")
        .bind(&marker)
        .bind(token)
        .execute(&mut *probe)
        .await?;
    sqlx::query("BEGIN PESSIMISTIC")
        .execute(&mut *probe)
        .await?;
    let result = sqlx::query_scalar::<_, String>(
        "SELECT lock_name FROM mysql.advisory_locks WHERE lock_name=? FOR UPDATE NOWAIT",
    )
    .bind(witness(token))
    .fetch_optional(&mut *probe)
    .await;
    sqlx::query("ROLLBACK").execute(&mut *probe).await?;
    let live = match result {
        Err(error) if number(&error) == Some(3572) => true,
        Ok(None) => false,
        // The public fallback also holds the gate and marker. This prevents
        // it from observing another probe's temporary row lock.
        Err(error)
            if matches!(
                number(&error),
                Some(1044 | 1049 | 1064 | 1142 | 1143 | 1146)
            ) =>
        {
            public_alive(&mut *probe, token).await?
        }
        Err(error) => return Err(error.into()),
        Ok(Some(_)) => anyhow::bail!("unexpected committed redo root witness"),
    };
    if live {
        sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=?")
            .bind(marker)
            .execute(&mut *probe)
            .await?;
    }
    release(&mut *probe, &gate).await?;
    Ok(live)
}

async fn public_alive(down: &mut MySqlConnection, token: &str) -> Result<bool> {
    let owner: Option<u64> = sqlx::query_scalar("SELECT CAST(IS_USED_LOCK(?) AS UNSIGNED)")
        .bind(witness(token))
        .fetch_one(down)
        .await?;
    Ok(owner.is_some_and(|id| id != 0))
}

pub(super) async fn alive(down: &mut MySqlConnection, token: &str, url: &str) -> Result<()> {
    uuid::Uuid::parse_str(token)?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *down)
        .await?;
    let live = if version.contains("TiDB") {
        tidb_alive(url, token).await?
    } else {
        public_alive(down, token).await?
    };
    ensure!(live, "redo SQL root session has ended");
    Ok(())
}
#[allow(clippy::too_many_arguments)]
pub(super) async fn enter(
    down: &mut MySqlConnection,
    id: &str,
    expected: &str,
    authority: &Authority,
    role: &str,
    source: u64,
    url: &str,
    registered: bool,
    probes: &Probes,
) -> Result<()> {
    // The token comparison inside admission orders registration against a
    // replacement root, whose new token is written before it drains.
    probes.alive(down, expected, url).await?;
    let gate = gate(id);
    lock(down, &gate).await?;
    let result = async {
        ensure!(
            token(down, id).await? == expected,
            "redo SQL root generation changed"
        );
        if registered {
            // This exact Actor retained its already claimed physical socket.
            // Recheck target identity even though no reconnect occurred.
            crate::resume::check_target(down, source).await?;
            authority.check().await
        } else {
            crate::sql_session::claim(down, Some(authority), role, Some(source)).await
        }
    }
    .await;
    let unlock = release(down, &gate).await;
    result?;
    unlock
}
pub(in crate::redo) async fn offline(
    down: &mut MySqlConnection,
    id: &str,
    owner: &str,
) -> Result<()> {
    let namespace = super::feed(owner, id);
    let supported: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) = 0 OR COUNT(CASE WHEN span='admitted-v1' THEN 1 END) > 0 FROM tidb_cdc.redo_range_progress WHERE feed=?",
    )
    .bind(namespace)
    .fetch_one(&mut *down)
    .await?;
    ensure!(
        supported == 1,
        "legacy SQL range progress requires managed coordinator fencing before standalone replay"
    );
    let gate = gate(id);
    lock(down, &gate).await?;
    let result = crate::sql_session::drain_redo_ranges(down, &super::role_prefix(owner)).await;
    let unlock = release(down, &gate).await;
    result?;
    unlock
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires ADMISSION_TEST_TARGET real MySQL or TiDB"]
    async fn root_witness_rejects_concurrent_late_probes() {
        let url = std::env::var("ADMISSION_TEST_TARGET").unwrap();
        let mut root = crate::sql_sink::connect(&url).await.unwrap();
        crate::worker::metadata(&mut root).await.unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        start(&mut root, &id).await.unwrap();
        let token = token(&mut root, &id).await.unwrap();
        let mut probe = crate::sql_sink::connect(&url).await.unwrap();
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut probe)
            .await
            .unwrap();
        let mut witness = crate::sql_sink::connect_witness(&url).await.unwrap();
        let first: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut witness)
            .await
            .unwrap();
        witness.close().await.unwrap();
        let mut witness = crate::sql_sink::connect_witness(&url).await.unwrap();
        let second: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut witness)
            .await
            .unwrap();
        assert_ne!(first, second, "witness must open a fresh physical session");
        if version.contains("TiDB") {
            let external: String =
                sqlx::query_scalar("SELECT CAST(@@SESSION.tidb_enable_external_ts_read AS CHAR)")
                    .fetch_one(&mut witness)
                    .await
                    .unwrap();
            assert!(matches!(external.as_str(), "0" | "OFF"));
        }
        witness.close().await.unwrap();
        if version.contains("TiDB") {
            assert!(tidb_alive(&url, &token).await.unwrap());
            let marker = format!("probe-{token}");
            sqlx::query("INSERT INTO tidb_cdc.redo_range_roots VALUES(?,?)")
                .bind(&marker)
                .bind(&token)
                .execute(&mut probe)
                .await
                .unwrap();
            assert!(
                format!("{:#}", alive(&mut probe, &token, &url).await.unwrap_err())
                    .contains("previous witness probe did not finish")
            );
            sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=?")
                .bind(marker)
                .execute(&mut probe)
                .await
                .unwrap();
            assert!(tidb_alive(&url, &token).await.unwrap());
        }
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let url = url.clone();
            let token = token.clone();
            tasks.spawn(async move {
                let mut down = crate::sql_sink::connect(&url).await.unwrap();
                alive(&mut down, &token, &url).await
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap().unwrap();
        }
        root.close().await.unwrap();
        // Repeated concurrent probes of a dead root must never treat another
        // probe's temporary row lock as a live witness.
        for _ in 0..4 {
            for _ in 0..16 {
                let url = url.clone();
                let token = token.clone();
                tasks.spawn(async move {
                    let mut down = crate::sql_sink::connect(&url).await.unwrap();
                    alive(&mut down, &token, &url).await
                });
            }
            while let Some(result) = tasks.join_next().await {
                assert!(format!("{:#}", result.unwrap().unwrap_err())
                    .contains("root session has ended"));
            }
        }
        if version.contains("TiDB") {
            let user = format!("arp_{}", &uuid::Uuid::new_v4().simple().to_string()[..16]);
            sqlx::query(&format!(
                "CREATE USER '{user}'@'%' IDENTIFIED BY 'admission-test'"
            ))
            .execute(&mut probe)
            .await
            .unwrap();
            sqlx::query(&format!(
                "GRANT SELECT,INSERT,DELETE ON tidb_cdc.redo_range_roots TO '{user}'@'%'"
            ))
            .execute(&mut probe)
            .await
            .unwrap();
            let mut restricted = reqwest::Url::parse(&url).unwrap();
            restricted.set_username(&user).unwrap();
            restricted.set_password(Some("admission-test")).unwrap();
            let restricted = restricted.to_string();
            let mut replacement = crate::sql_sink::connect(&url).await.unwrap();
            start(&mut replacement, &id).await.unwrap();
            let new_token = super::token(&mut replacement, &id).await.unwrap();
            let mut limited = crate::sql_sink::connect(&restricted).await.unwrap();
            assert!(
                sqlx::query("SELECT lock_name FROM mysql.advisory_locks LIMIT 1")
                    .execute(&mut limited)
                    .await
                    .is_err()
            );
            assert!(tidb_alive(&restricted, &new_token).await.unwrap());
            alive(&mut limited, &new_token, &restricted).await.unwrap();
            assert!(alive(&mut limited, &token, &restricted).await.is_err());
            replacement.close().await.unwrap();
            assert!(alive(&mut limited, &new_token, &restricted).await.is_err());
            limited.close().await.unwrap();
            sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=?")
                .bind(format!("probe-{new_token}"))
                .execute(&mut probe)
                .await
                .unwrap();
            sqlx::query(&format!("DROP USER '{user}'@'%'"))
                .execute(&mut probe)
                .await
                .unwrap();
        }
        sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=? OR id=?")
            .bind(format!("probe-{token}"))
            .bind(id)
            .execute(&mut probe)
            .await
            .unwrap();
    }
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    use std::{pin::Pin, task::Poll};
    async fn pending<F: Future>(mut future: Pin<&mut F>) {
        std::future::poll_fn(|cx| {
            assert!(future.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await
    }
    #[tokio::test]
    async fn overlapping_requests_require_a_probe_started_after_arrival() {
        let probe = Probe::default();
        let calls = AtomicU64::new(0);
        let release = tokio::sync::Notify::new();
        let mut first = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            release.notified().await;
            Ok(())
        }));
        pending(first.as_mut()).await;
        let mut second = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }));
        let mut third = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }));
        pending(second.as_mut()).await;
        pending(third.as_mut()).await;
        release.notify_one();
        first.await.unwrap();
        second.await.unwrap();
        third.await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        probe
            .run(async {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            calls.load(Ordering::Relaxed),
            3,
            "a later serial request needs a fresh check"
        );
    }
    #[tokio::test]
    async fn failed_probe_does_not_authorize_waiting_requests() {
        let probe = Probe::default();
        let release = tokio::sync::Notify::new();
        let mut first = Box::pin(probe.run(async {
            release.notified().await;
            anyhow::bail!("root ended")
        }));
        pending(first.as_mut()).await;
        let calls = AtomicU64::new(0);
        let mut second = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("root still ended")
        }));
        pending(second.as_mut()).await;
        release.notify_one();
        assert!(first.await.is_err());
        assert!(second.await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
    #[tokio::test]
    async fn cancelled_probe_does_not_reuse_an_older_success() {
        let probe = Probe::default();
        probe.run(async { Ok(()) }).await.unwrap();
        let mut cancelled = Box::pin(probe.run(std::future::pending::<Result<()>>()));
        pending(cancelled.as_mut()).await;
        let calls = AtomicU64::new(0);
        let mut next = Box::pin(probe.run(async {
            calls.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("fresh probe failed")
        }));
        pending(next.as_mut()).await;
        drop(cancelled);
        assert!(next.await.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
}

#[cfg(test)]
mod socket_test {
    use super::*;
    use crate::compat::collections::BTreeSet;
    use sqlx::Connection;
    use std::time::Duration;

    async fn ids(down: &mut MySqlConnection) -> BTreeSet<u64> {
        sqlx::query_scalar(
            "SELECT CAST(ID AS UNSIGNED) FROM information_schema.PROCESSLIST WHERE USER='root'",
        )
        .fetch_all(down)
        .await
        .unwrap()
        .into_iter()
        .collect()
    }
    async fn id(down: &mut MySqlConnection) -> u64 {
        sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(down)
            .await
            .unwrap()
    }
    async fn fixture() -> (String, String, String, MySqlConnection, MySqlConnection) {
        let url = std::env::var("ADMISSION_TEST_TARGET").unwrap();
        let mut root = crate::sql_sink::connect(&url).await.unwrap();
        crate::worker::metadata(&mut root).await.unwrap();
        let archive = uuid::Uuid::new_v4().to_string();
        start(&mut root, &archive).await.unwrap();
        let token = token(&mut root, &archive).await.unwrap();
        let down = crate::sql_sink::connect(&url).await.unwrap();
        (url, archive, token, root, down)
    }
    async fn single_socket(down: &mut MySqlConnection, before: &BTreeSet<u64>) -> Option<u64> {
        // A closed previous request may remain in PROCESSLIST briefly. A reusable
        // probe is idle, and retains the same ID after this observation window.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let after = ids(down).await;
        let added = after.difference(before).copied().collect::<Vec<_>>();
        match added.as_slice() {
            [] => None,
            [value] => Some(*value),
            _ => panic!("unexpected private test connections: {added:?}"),
        }
    }
    async fn clear(down: &mut MySqlConnection, archive: &str, token: &str) {
        sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=? OR id=?")
            .bind(archive)
            .bind(format!("probe-{token}"))
            .execute(down)
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
    async fn probe_socket_serial_checks_reuse_transport_and_reject_a_dead_root() {
        let (url, archive, token, root, mut down) = fixture().await;
        let before = ids(&mut down).await;
        let probes = Probes::default();
        let mut sockets = Vec::new();
        for _ in 0..3 {
            probes.alive(&mut down, &token, &url).await.unwrap();
            sockets.push(single_socket(&mut down, &before).await);
        }
        root.close().await.unwrap();
        let dead = probes.alive(&mut down, &token, &url).await.unwrap_err();
        assert!(format!("{dead:#}").contains("root session has ended"));
        clear(&mut down, &archive, &token).await;
        println!(
            "PROBE_SOCKET_RESULT {}",
            serde_json::json!({"case":"serial","sockets":sockets,"dead_root_rejected":true})
        );
        assert!(
            sockets[0].is_some() && sockets.iter().all(|value| *value == sockets[0]),
            "serial probes must reuse one idle physical witness socket: {sockets:?}"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
    async fn probe_socket_broken_transport_is_discarded_before_retry() {
        let (url, archive, token, root, mut down) = fixture().await;
        let before = ids(&mut down).await;
        let probes = Probes::default();
        probes.alive(&mut down, &token, &url).await.unwrap();
        let socket = single_socket(&mut down, &before)
            .await
            .expect("successful witness must retain its physical socket");
        sqlx::query(&format!("KILL TIDB CONNECTION {socket}"))
            .execute(&mut down)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while ids(&mut down).await.contains(&socket) {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            probes.alive(&mut down, &token, &url).await.is_err(),
            "broken cached transport cannot acknowledge a fresh probe"
        );
        probes.alive(&mut down, &token, &url).await.unwrap();
        let replacement = single_socket(&mut down, &before)
            .await
            .expect("retry should retain a replacement socket");
        assert_ne!(socket, replacement);
        root.close().await.unwrap();
        assert!(probes.alive(&mut down, &token, &url).await.is_err());
        clear(&mut down, &archive, &token).await;
        println!(
            "PROBE_SOCKET_RESULT {}",
            serde_json::json!({"case":"broken","socket":socket,"replacement":replacement,"failure_rechecked":true,"dead_root_rejected":true})
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
    async fn probe_socket_cancelled_lock_wait_cannot_return_an_unread_socket() {
        let (url, archive, token, root, mut down) = fixture().await;
        let mut blocker = crate::sql_sink::connect(&url).await.unwrap();
        let mut requester = crate::sql_sink::connect(&url).await.unwrap();
        let before = ids(&mut down).await;
        let probes = Arc::new(Probes::default());
        probes.alive(&mut down, &token, &url).await.unwrap();
        let socket = single_socket(&mut down, &before)
            .await
            .expect("successful witness must retain its physical socket");
        let blocker_id = id(&mut blocker).await;
        let gate = format!("ticdc-redo-probe-{token}");
        lock(&mut blocker, &gate).await.unwrap();
        let task = {
            let probes = probes.clone();
            let token = token.clone();
            let url = url.clone();
            tokio::spawn(async move { probes.alive(&mut requester, &token, &url).await })
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let info: Option<Option<String>> = sqlx::query_scalar(
                "SELECT CAST(INFO AS CHAR) FROM information_schema.PROCESSLIST WHERE ID=?",
            )
            .bind(socket)
            .fetch_optional(&mut down)
            .await
            .unwrap();
            if info
                .flatten()
                .is_some_and(|value| value.contains("GET_LOCK"))
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "probe never reached the held advisory gate"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            id(&mut blocker).await,
            blocker_id,
            "the external lock holder must remain alive"
        );
        let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,0)")
            .bind(&gate)
            .fetch_one(&mut down)
            .await
            .unwrap();
        assert_eq!(
            acquired,
            Some(0),
            "cancellation must not release the external holder's gate"
        );
        release(&mut blocker, &gate).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
        while ids(&mut down).await.contains(&socket) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "cancelled witness socket still active"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        probes.alive(&mut down, &token, &url).await.unwrap();
        let replacement = single_socket(&mut down, &before)
            .await
            .expect("retry should retain a replacement socket");
        assert_ne!(socket, replacement);
        root.close().await.unwrap();
        assert!(probes.alive(&mut down, &token, &url).await.is_err());
        clear(&mut down, &archive, &token).await;
        println!(
            "PROBE_SOCKET_RESULT {}",
            serde_json::json!({"case":"cancelled","socket":socket,"replacement":replacement,"actual_lock_wait_observed":true,"holder_preserved":true,"dead_root_rejected":true})
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated ADMISSION_TEST_TARGET real TiDB"]
    async fn probe_socket_cache_keeps_root_generation_and_complete_uri_separate() {
        let (url, archive, token, root, mut down) = fixture().await;
        let mut other_root = crate::sql_sink::connect(&url).await.unwrap();
        let other_archive = uuid::Uuid::new_v4().to_string();
        start(&mut other_root, &other_archive).await.unwrap();
        let other_token = super::token(&mut other_root, &other_archive).await.unwrap();
        let before = ids(&mut down).await;
        let mut uri = reqwest::Url::parse(&url).unwrap();
        uri.query_pairs_mut().append_pair("time-zone", "UTC");
        let other_url = uri.to_string();
        let probes = Probes::default();
        for (token, url) in [(&token, &url), (&token, &other_url), (&other_token, &url)] {
            probes.alive(&mut down, token, url).await.unwrap();
        }
        let sockets = ids(&mut down)
            .await
            .difference(&before)
            .copied()
            .collect::<BTreeSet<_>>();
        for (token, url) in [(&token, &url), (&token, &other_url), (&other_token, &url)] {
            probes.alive(&mut down, token, url).await.unwrap();
        }
        let reused = ids(&mut down)
            .await
            .difference(&before)
            .copied()
            .collect::<BTreeSet<_>>();
        root.close().await.unwrap();
        assert!(probes.alive(&mut down, &token, &url).await.is_err());
        assert!(probes.alive(&mut down, &token, &other_url).await.is_err());
        probes.alive(&mut down, &other_token, &url).await.unwrap();
        other_root.close().await.unwrap();
        assert!(probes.alive(&mut down, &other_token, &url).await.is_err());
        clear(&mut down, &archive, &token).await;
        clear(&mut down, &other_archive, &other_token).await;
        println!(
            "PROBE_SOCKET_RESULT {}",
            serde_json::json!({"case":"keys","sockets":sockets,"reused":reused,"root_generations_isolated":true})
        );
        assert_eq!(
            sockets.len(),
            3,
            "each complete URI/root generation needs an independent retained witness socket"
        );
        assert_eq!(sockets, reused);
    }
}
