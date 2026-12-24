//! Native SQL DDL recovery metadata, separate from the atomic data checkpoint.
use crate::{codec::Table, presence::Authority, worker::Control};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Executor, MySqlConnection, Row};
use std::{collections::BTreeSet, sync::atomic::Ordering};

const EXISTS: &str = "SELECT COUNT(1) FROM information_schema.tables WHERE table_schema = 'tidb_cdc' AND table_name = 'ddl_ts_v1'";
const CREATE: &str = "CREATE TABLE IF NOT EXISTS ddl_ts_v1
	(
		ticdc_cluster_id varchar (255),
		changefeed varchar(255),
		ddl_ts varchar(18),
		table_id bigint(21),
		finished bool,
		is_syncpoint bool,
		INDEX (ticdc_cluster_id, changefeed, table_id),
		PRIMARY KEY (ticdc_cluster_id, changefeed, table_id)
	);";

pub(crate) fn enabled(uri: &str) -> Result<bool> {
    let uri = crate::go_uri::Uri::parse(uri)?;
    match uri.get("enable-ddl-ts") {
        b"" | b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => Ok(true),
        b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => Ok(false),
        _ => anyhow::bail!("invalid enable-ddl-ts boolean"),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Identity {
    pub cluster: String,
    pub changefeed: String,
}
impl Identity {
    pub fn managed(authority: Option<&Authority>, feed: &str, uri: &str) -> Result<Option<Self>> {
        Self::managed_scoped(authority, feed, uri, None)
    }
    pub fn managed_scoped(
        authority: Option<&Authority>,
        feed: &str,
        uri: &str,
        scope: Option<&crate::source::KeyspaceIdentity>,
    ) -> Result<Option<Self>> {
        let Some(authority) = authority else {
            return Ok(None);
        };
        let Some(changefeed) = managed_changefeed(feed, scope)? else {
            return Ok(None);
        };
        // The native option gates publication, not recovery reads or cleanup.
        enabled(uri)?;
        Ok(Some(Self {
            cluster: authority.cdc_cluster.clone(),
            changefeed,
        }))
    }
    fn keys(&self) -> String {
        format!(
            "{}, {}",
            crate::codec::sql_string(&self.cluster, 0),
            crate::codec::sql_string(&self.changefeed, 0)
        )
    }
    fn select(&self, ids: &[i64]) -> String {
        let keys = self.keys();
        let terms = ids
            .iter()
            .copied()
            .chain([-1])
            .map(|id| format!("({keys}, {id})"))
            .collect::<Vec<_>>();
        format!("SELECT table_id, ddl_ts, finished, is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed, table_id) IN ({})", terms.join(", "))
    }
    fn delete(&self) -> String {
        format!(
            "DELETE FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed) IN (({}))",
            self.keys()
        )
    }
}

pub(crate) fn managed_changefeed(
    feed: &str,
    scope: Option<&crate::source::KeyspaceIdentity>,
) -> Result<Option<String>> {
    let Some((_, managed)) = feed.split_once(":managed:") else {
        return Ok(None);
    };
    let (_, name) = managed
        .split_once(':')
        .context("invalid managed feed identity")?;
    // Table children and redo delivery have separate progress contracts.
    // Only the managed feed root owns this native changefeed identity.
    if name.contains('/') {
        return Ok(None);
    }
    let (namespace, name) = if let Some(scope) = scope {
        scope.validate()?;
        ensure!(
            !scope.name.contains('/') && !matches!(scope.name.as_str(), "." | ".."),
            "invalid native DDL keyspace path component"
        );
        let prefix = format!("keyspace:{}:", scope.id);
        (
            scope.name.as_str(),
            name.strip_prefix(&prefix)
                .context("managed DDL keyspace identity changed")?,
        )
    } else {
        ("default", name)
    };
    ensure!(
        !name.is_empty() && !name.contains(':'),
        "invalid managed feed identity"
    );
    Ok(Some(format!("{namespace}/{name}")))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Recovery {
    pub ts: i64,
    pub skip_syncpoint: bool,
    pub skip_dml: bool,
}
#[derive(Clone, Copy)]
struct Entry {
    ts: i64,
    finished: bool,
    syncpoint: bool,
}
fn decode(entry: Entry) -> Recovery {
    if entry.finished {
        Recovery {
            ts: entry.ts,
            skip_syncpoint: entry.syncpoint,
            skip_dml: false,
        }
    } else if entry.syncpoint {
        Recovery {
            ts: entry.ts,
            ..Default::default()
        }
    } else {
        Recovery {
            ts: entry.ts.wrapping_sub(1),
            skip_syncpoint: false,
            skip_dml: true,
        }
    }
}

pub(crate) async fn create(down: &mut MySqlConnection) -> Result<()> {
    let mut tx = down.begin().await?;
    tx.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc").await?;
    tx.execute("USE tidb_cdc").await?;
    tx.execute(CREATE).await?;
    tx.commit().await?;
    Ok(())
}
enum Action {
    Ignore,
    Report,
    Retry,
}
async fn classify(down: &mut MySqlConnection, error: &sqlx::Error) -> Result<Action> {
    if error
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .is_some_and(|e| matches!(e.number(), 1049 | 1146))
    {
        return Ok(Action::Ignore);
    }
    match sqlx::query_scalar::<_, i64>(EXISTS)
        .fetch_one(&mut *down)
        .await
    {
        Ok(0) => Ok(Action::Ignore),
        Ok(_) => Ok(Action::Report),
        Err(_) => {
            create(down).await?;
            Ok(Action::Retry)
        }
    }
}
pub(crate) async fn recovery(
    down: &mut MySqlConnection,
    identity: &Identity,
    ids: &[i64],
) -> Result<Vec<Recovery>> {
    let query = identity.select(ids);
    let rows = match sqlx::query(&query).fetch_all(&mut *down).await {
        Ok(rows) => rows,
        Err(error) => match classify(down, &error).await? {
            Action::Ignore => return Ok(vec![Recovery::default(); ids.len()]),
            Action::Report => return Err(error.into()),
            Action::Retry => sqlx::query(&query).fetch_all(&mut *down).await?,
        },
    };
    let mut tables = std::collections::BTreeMap::new();
    let mut syncpoint = None;
    for row in rows {
        let id: i64 = row.try_get("table_id")?;
        let entry = Entry {
            ts: row.try_get::<String, _>("ddl_ts")?.parse()?,
            finished: row.try_get("finished")?,
            syncpoint: row.try_get("is_syncpoint")?,
        };
        if id == -1 {
            syncpoint = Some(entry);
        } else {
            tables.insert(id, entry);
        }
    }
    Ok(ids
        .iter()
        .map(|id| {
            tables.get(id).map_or_else(Recovery::default, |table| {
                decode(syncpoint.filter(|s| s.ts >= table.ts).unwrap_or(*table))
            })
        })
        .collect())
}
async fn delete_once(
    down: &mut MySqlConnection,
    query: &str,
) -> std::result::Result<(), sqlx::Error> {
    let mut tx = down.begin().await?;
    if let Err(error) = tx.execute(query).await {
        let _ = tx.rollback().await;
        return Err(error);
    }
    tx.commit().await
}
pub(crate) async fn remove(down: &mut MySqlConnection, identity: &Identity) -> Result<()> {
    let query = identity.delete();
    if let Err(error) = delete_once(down, &query).await {
        match classify(down, &error).await? {
            Action::Ignore => (),
            Action::Report => return Err(error.into()),
            Action::Retry => delete_once(down, &query).await?,
        }
    }
    Ok(())
}

/// Sink-level recovery: input progress wins only when it is strictly newer.
/// Equal timestamps retain the writer's skip flags, including unfinished DDL.
pub(crate) async fn table_recovery(
    down: &mut MySqlConnection,
    identity: Option<&Identity>,
    ids: &[i64],
    starts: &[i64],
    remove_ddl_ts: bool,
) -> Result<Vec<Recovery>> {
    ensure!(
        ids.len() == starts.len(),
        "table recovery input length mismatch"
    );
    let fresh = || {
        starts
            .iter()
            .map(|ts| Recovery {
                ts: *ts,
                ..Default::default()
            })
            .collect()
    };
    let Some(identity) = identity else {
        return Ok(fresh());
    };
    if remove_ddl_ts {
        remove(down, identity).await?;
        return Ok(fresh());
    }
    let mut recovery = recovery(down, identity, ids).await?;
    for (entry, start) in recovery.iter_mut().zip(starts) {
        if *start > entry.ts {
            *entry = Recovery {
                ts: *start,
                ..Default::default()
            };
        }
    }
    Ok(recovery)
}

/// A newly created feed must not inherit markers from a previous incarnation
/// with the same public name. Existing Rust baselines retain their markers.
pub(crate) async fn initialize(
    down: &mut MySqlConnection,
    config: &crate::worker::Config,
    feed: &str,
) -> Result<()> {
    // A scoped imported baseline already has native SQL recovery markers.
    // An explicit Rust resume also clears its old markers before reopening.
    if config.mq.is_some() || (config.keyspace.is_some() && config.checkpoint_override) {
        return Ok(());
    }
    let Some(identity) = Identity::managed_scoped(
        config.authority.as_ref(),
        feed,
        &config.downstream,
        config.keyspace.as_ref(),
    )?
    else {
        return Ok(());
    };
    // Startup already owns this fenced metadata connection. No DML/checkpoint
    // transaction is open yet, and the persistent control pool is created only
    // once later by the running worker.
    let mut gate =
        crate::sql_session::claim_ddl_gate(down, config.authority.as_ref(), feed).await?;
    let result: Result<()> = async {
        let existing: Option<u64> =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(feed)
                .fetch_optional(&mut *down)
                .await?;
        if existing.is_none() {
            table_recovery(down, Some(&identity), &[0], &[0], true).await?;
        }
        Ok(())
    }
    .await;
    let released = crate::sql_session::release_ddl_gate(down, feed, &mut gate).await;
    result?;
    released?;
    Ok(())
}

#[derive(Default, Debug)]
pub(crate) struct Plan {
    pub ids: Vec<i64>,
    pub dropped: Vec<i64>,
}
impl Plan {
    pub fn tables(before: &[(&Table, &Table, bool)], kind: u64) -> Self {
        let mut ids = BTreeSet::new();
        let mut dropped = BTreeSet::new();
        let mut trigger = matches!(kind, 1 | 2 | 3 | 4 | 14 | 21 | 24 | 26 | 47 | 60 | 63);
        for (old, new, removed) in before {
            let old: BTreeSet<_> = old.physical.iter().copied().collect();
            let new: BTreeSet<_> = if *removed {
                BTreeSet::new()
            } else {
                new.physical.iter().copied().collect()
            };
            trigger |= old != new;
            if kind == 42 {
                ids.extend(old.symmetric_difference(&new).copied());
            } else {
                ids.extend(old.union(&new).copied());
            }
            dropped.extend(old.difference(&new).copied());
        }
        // EXCHANGE moves physical IDs between members, rather than dropping them.
        if kind == 42 {
            dropped.clear();
            trigger = true;
        }
        if trigger {
            ids.insert(0);
        }
        Self {
            ids: ids.into_iter().collect(),
            dropped: dropped.into_iter().collect(),
        }
    }
    pub fn catalog(
        before: &crate::catalog::Catalog,
        prepared: &crate::catalog::Catalog,
        changes: &[crate::catalog::Change],
        job: &serde_json::Value,
        blocked: &[(String, String)],
        object: bool,
    ) -> Result<Self> {
        let kind = job["type"].as_u64().context("missing DDL kind")?;
        let old = changes
            .iter()
            .filter(|c| c.execute)
            .map(|c| {
                prepared
                    .tables
                    .iter()
                    .find(|m| m.key == c.key)
                    .context("missing DDL-ts member")?
                    .table()
            })
            .collect::<Result<Vec<_>>>()?;
        let next = changes.iter().filter(|c| c.execute).collect::<Vec<_>>();
        let mut plan = Self::tables(
            &old.iter()
                .zip(&next)
                .map(|(old, c)| (old, &c.ddl.table, c.remove))
                .collect::<Vec<_>>(),
            kind,
        );
        if !object && next.is_empty() {
            return Ok(Self::default());
        }
        for table in before.tables()? {
            if kind == 21
                || matches!(kind, 2 | 26)
                    && job["schema_name"]
                        .as_str()
                        .is_some_and(|db| table.db.eq_ignore_ascii_case(db))
                || kind == 3
                    && blocked.iter().any(|(db, name)| {
                        table.db.eq_ignore_ascii_case(db) && table.name.eq_ignore_ascii_case(name)
                    })
            {
                plan.ids.extend(&table.physical);
            }
        }
        plan.ids.sort_unstable();
        plan.ids.dedup();
        Ok(plan)
    }
}

pub(crate) struct Pending {
    identity: Identity,
    plan: Plan,
    pub completed: bool,
}
async fn write(
    down: &mut MySqlConnection,
    identity: &Identity,
    plan: &Plan,
    ts: u64,
    finished: bool,
    authority: Option<&Authority>,
) -> Result<()> {
    let mut tx = down.begin().await?;
    if !plan.ids.is_empty() {
        let keys = identity.keys();
        let rows = plan
            .ids
            .iter()
            .map(|id| format!("({keys}, '{ts}', {id}, {}, 0)", u8::from(finished)))
            .collect::<Vec<_>>();
        tx.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) VALUES {} ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);", rows.join(", ")).as_str()).await?;
    }
    if finished && !plan.dropped.is_empty() {
        let keys = identity.keys();
        let terms = plan
            .dropped
            .iter()
            .map(|id| format!("({keys}, {id})"))
            .collect::<Vec<_>>();
        tx.execute(format!("DELETE FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed, table_id) IN ({})", terms.join(", ")).as_str()).await?;
    }
    if let Some(authority) = authority {
        authority.check().await?;
    }
    tx.commit().await?;
    Ok(())
}
pub(crate) async fn pre(
    control: &mut Control,
    feed: &str,
    ts: u64,
    plan: Plan,
    replay: bool,
) -> Result<Option<Pending>> {
    if control.mq.is_some() || plan.ids.is_empty() {
        return Ok(None);
    }
    let Some(identity) = Identity::managed_scoped(
        control.authority.as_ref(),
        feed,
        &control.downstream,
        control.source_binding.scope.as_ref(),
    )?
    else {
        return Ok(None);
    };
    pre_identified(control, feed, ts, plan, replay, identity).await
}

async fn pre_identified(
    control: &mut Control,
    feed: &str,
    ts: u64,
    plan: Plan,
    replay: bool,
    identity: Identity,
) -> Result<Option<Pending>> {
    if control.recovery.historical(&plan, ts, replay) {
        return Ok(Some(Pending {
            identity,
            plan,
            completed: true,
        }));
    }
    let publish = enabled(&control.downstream)?;
    if !publish && !replay {
        return Ok(None);
    }
    let pool = control.control_pool().await?;
    let mut session = crate::sql_control::Session::open(
        pool.clone(),
        control.authority.as_ref(),
        feed,
        format!("{feed}/ddl/{ts}/native-pre"),
    )
    .await?;
    let retained = plan
        .ids
        .iter()
        .filter(|id| !plan.dropped.contains(id))
        .copied()
        .collect::<Vec<_>>();
    let completed = if replay && !retained.is_empty() {
        recovery(&mut session, &identity, &retained)
            .await?
            .iter()
            .all(|r| r.ts == ts as i64 && !r.skip_dml)
    } else {
        false
    };
    if !completed && !publish {
        session.finish().await?;
        return Ok(None);
    }
    if !completed {
        if !pool.ddl_ts_ready.load(Ordering::Acquire) {
            create(&mut session).await?;
            pool.ddl_ts_ready.store(true, Ordering::Release);
        }
        write(
            &mut session,
            &identity,
            &plan,
            ts,
            false,
            control.authority.as_ref(),
        )
        .await?;
    }
    session.finish().await?;
    Ok(Some(Pending {
        identity,
        plan,
        completed,
    }))
}
pub(crate) async fn post(
    control: &mut Control,
    feed: &str,
    ts: u64,
    pending: Option<Pending>,
) -> Result<()> {
    let Some(pending) = pending else {
        return Ok(());
    };
    if pending.completed {
        return Ok(());
    }
    let pool = control.control_pool().await?;
    let mut session = crate::sql_control::Session::open(
        pool,
        control.authority.as_ref(),
        feed,
        format!("{feed}/ddl/{ts}/native-post"),
    )
    .await?;
    write(
        &mut session,
        &pending.identity,
        &pending.plan,
        ts,
        true,
        control.authority.as_ref(),
    )
    .await?;
    session.finish().await?;
    Ok(())
}

#[cfg(test)]
mod pinned_mysql_writer_tests;

#[cfg(test)]
mod pinned_mysql_sink_tests;

#[cfg(test)]
mod pinned_mysql_writer_ddl_tests;
#[cfg(test)]
include!("inline_tests.rs");

#[cfg(test)]
#[path = "test.rs"]
mod tests;

pub(crate) mod merge;
mod startup;
pub(crate) use startup::{Start, Startup};

#[cfg(test)]
#[path = "startup_test.rs"]
mod startup_tests;
