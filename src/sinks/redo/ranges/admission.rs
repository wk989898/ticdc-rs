//! SQL-only handoff for standalone replay. Admission serializes registration
//! against draining; a unique root witness rejects delayed range requests.
use crate::presence::Authority;
use anyhow::{ensure, Result};
use sqlx::MySqlConnection;
use std::{
    collections::BTreeMap,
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
#[path = "admission/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "admission/probe_tests.rs"]
mod probe_tests;

#[cfg(test)]
#[path = "admission/socket_test.rs"]
mod socket_test;
