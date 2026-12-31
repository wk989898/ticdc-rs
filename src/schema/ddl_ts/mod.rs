//! Native SQL DDL recovery metadata, separate from the atomic data checkpoint.
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{codec::Table, presence::Authority, worker::Control};
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, Executor, MySqlConnection, Row};
use std::sync::atomic::Ordering;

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
    let uri = crate::compat::uri::Uri::parse(uri)?;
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
    let mut tables = BTreeMap::new();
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
pub(crate) use pinned_mysql_writer_ddl_tests::pre_original_mysql_writer_event;

pub(crate) mod merge;
mod startup;
pub(crate) use startup::{Start, Startup};

#[cfg(test)]
mod pinned_mysql_writer_tests {
    //! Bind comprehensive TiCDC writer recovery cases to actual SQLx recovery calls.
    use super::*;
    use crate::compat::collections::BTreeMap;
    use serde_json::{json, Value};
    use std::path::Path;

    fn native_cases() -> Vec<Value> {
        let native: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap();
        let records = native["records"].as_array().unwrap();
        let mut previous = BTreeMap::new();
        let mut cases = Vec::new();
        for call in records.iter().filter(|call| {
            matches!(
                call["kind"].as_str(),
                Some("operation_Writer.GetTableRecoveryInfo" | "operation_Writer.RemoveDDLTsItem")
            )
        }) {
            let test = call["test"].as_str().unwrap();
            let sequence = call["sequence"].as_u64().unwrap();
            let start = previous.insert(test, sequence).unwrap_or(0);
            let mut commands = Vec::new();
            let mut errors = Vec::new();
            let mut rows = Vec::new();
            let mut metadata_count = None;
            for begin in records.iter().filter(|record| {
                record["test"] == test
                    && record["kind"] == "sqlmock_driver_begin"
                    && record["sequence"].as_u64().unwrap() > start
                    && record["sequence"].as_u64().unwrap() < sequence
            }) {
                let data = &begin["data"];
                let operation = data["operation"].as_str().unwrap();
                let query = match operation {
                    "BeginTx" => "BEGIN",
                    "Commit" => "COMMIT",
                    "Rollback" => "ROLLBACK",
                    "QueryContext" | "ExecContext" => {
                        data["arguments"]["items"][1]["value"].as_str().unwrap()
                    }
                    _ => continue,
                };
                commands.push(query.to_owned());
                let end = records
                    .iter()
                    .find(|record| {
                        record["kind"] == "sqlmock_driver_end"
                            && record["data"]["id"] == data["id"]
                            && record["data"]["dsn"] == data["dsn"]
                            && record["data"]["operation"] == operation
                    })
                    .unwrap();
                let returns = end["data"]["returns"]["items"].as_array().unwrap();
                let error = returns.last().unwrap();
                if error["go_type"] != "<nil>" {
                    assert!(matches!(operation, "QueryContext" | "ExecContext"));
                    // Plain TiCDC driver errors need a wire code on the real server.
                    // Preserve native MySQL numbers; use an unrecognized number
                    // for plain errors so they follow the metadata fallback.
                    let code = error["native_json"]["Number"].as_u64().unwrap_or(9997);
                    errors.push(json!({"match":query,"code":code,"native_error":error}));
                } else if operation == "QueryContext" {
                    let sets = returns[0]["value"]["sets"].as_array().unwrap();
                    assert_eq!(sets.len(), 1);
                    let result = sets[0]["rows"].as_array().unwrap();
                    if query.starts_with("SELECT table_id, ddl_ts") {
                        rows = result
                            .iter()
                            .map(|row| {
                                row["items"]
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .map(|cell| cell["value"].clone())
                                    .collect::<Vec<_>>()
                            })
                            .collect();
                    } else if query == EXISTS {
                        metadata_count = Some(result[0]["items"][0]["value"].as_i64().unwrap());
                    } else {
                        panic!("unexpected recovery query {query}");
                    }
                }
            }
            let input = &call["data"]["arguments"]["items"];
            let ids = if call["kind"] == "operation_Writer.GetTableRecoveryInfo" {
                input[1]["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| id["value"].clone())
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let output = &call["data"]["returns"]["items"];
            let expected_error = output.as_array().unwrap().last().unwrap()["go_type"] != "<nil>";
            let expected = if !expected_error
                && call["kind"] == "operation_Writer.GetTableRecoveryInfo"
            {
                (0..ids.len()).map(|i|json!({"ts":output[0]["items"][i]["value"],
                "skip_syncpoint":output[1]["items"][i]["value"],"skip_dml":output[2]["items"][i]["value"]})).collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            let identity = Identity {
                cluster: "default".into(),
                changefeed: input[0]["value"]["changefeed"].as_str().unwrap().into(),
            };
            cases.push(json!({"test":test,"root":call["root"],"sequence":sequence,"read":call["kind"]=="operation_Writer.GetTableRecoveryInfo",
            "changefeed":identity.changefeed,"ids":ids,"commands":commands,"errors":errors,
            "rows":rows,"metadata_count":metadata_count,"expected_error":expected_error,"expected":expected}));
        }
        assert_eq!(cases.len(), 23);
        cases
    }
    fn normal(sql: &str) -> String {
        sql.split_ascii_whitespace().collect::<Vec<_>>().join(" ")
    }
    fn wire_commands(path: &Path) -> Vec<String> {
        std::fs::read(path)
            .unwrap()
            .split(|b| *b == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice::<Value>(line).unwrap())
            .filter(|row| row["kind"] == "request" && row["command"] == 3)
            .map(|row| {
                let sql = row["sql"].as_str().unwrap();
                normal(if sql == "START TRANSACTION" {
                    "BEGIN"
                } else {
                    sql
                })
            })
            .collect()
    }

    #[test]
    fn comprehensive_native_writer_recovery_and_cleanup_queries_keep_identity_and_duplicates() {
        let mut reads = 0;
        let mut deletes = 0;
        for case in native_cases() {
            let identity = Identity {
                cluster: "default".into(),
                changefeed: case["changefeed"].as_str().unwrap().into(),
            };
            let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
            let query = if case["read"] == true {
                reads += 1;
                identity.select(&ids)
            } else {
                deletes += 1;
                identity.delete()
            };
            assert!(
                case["commands"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|command| command == &query),
                "{}",
                case["test"]
            );
        }
        assert_eq!((reads, deletes), (16, 7));
    }

    #[tokio::test]
    #[ignore = "requires owned DDL_TS_TEST_TARGET, ADMIN, CONTROL and WIRE relay"]
    async fn comprehensive_native_writer_recovery_and_cleanup_replay_actual_sqlx_calls() {
        let target = std::env::var("DDL_TS_TEST_TARGET").unwrap();
        let admin_uri = std::env::var("DDL_TS_TEST_ADMIN").unwrap();
        let arm = std::path::PathBuf::from(std::env::var("DDL_TS_CONTROL").unwrap());
        let wire = std::path::PathBuf::from(std::env::var("DDL_TS_WIRE").unwrap());
        let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
        let mut observed = Vec::new();
        for case in native_cases() {
            let _ = std::fs::remove_file(&arm);
            admin
                .execute("DROP DATABASE IF EXISTS tidb_cdc")
                .await
                .unwrap();
            if case["metadata_count"] != 0 {
                create(&mut admin).await.unwrap();
                for row in case["rows"].as_array().unwrap() {
                    let ts = if let Some(ts) = row[1].as_str() {
                        ts.to_owned()
                    } else {
                        row[1].to_string()
                    };
                    let query = format!(
                        "INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default',{}, {}, {}, {}, {})",
                        crate::codec::sql_string(case["changefeed"].as_str().unwrap(), 0),
                        crate::codec::sql_string(&ts, 0),
                        row[0],
                        u8::from(row[2].as_bool().unwrap()),
                        u8::from(row[3].as_bool().unwrap())
                    );
                    admin.execute(query.as_str()).await.unwrap();
                }
            }
            let mut down = pool.take().await.unwrap();
            let start = wire_commands(&wire).len();
            std::fs::write(
                &arm,
                json!({"mode":"ddl_ts_errors","errors":case["errors"]}).to_string(),
            )
            .unwrap();
            let identity = Identity {
                cluster: "default".into(),
                changefeed: case["changefeed"].as_str().unwrap().into(),
            };
            let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
            let result = if case["read"] == true {
                recovery(&mut down, &identity, &ids)
                    .await
                    .map(|rows| serde_json::to_value(rows).unwrap())
            } else {
                remove(&mut down, &identity).await.map(|_| Value::Null)
            };
            assert_eq!(
                result.is_err(),
                case["expected_error"].as_bool().unwrap(),
                "{}: {result:?}",
                case["test"]
            );
            if case["read"] == true && !case["expected_error"].as_bool().unwrap() {
                assert_eq!(
                    result.as_ref().unwrap(),
                    &case["expected"],
                    "{}",
                    case["test"]
                );
            }
            let remaining: Value = serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
            assert_eq!(remaining["errors"], json!([]), "{}", case["test"]);
            down.release().await.unwrap();
            let actual = wire_commands(&wire)
                .into_iter()
                .skip(start)
                .collect::<Vec<_>>();
            let expected = case["commands"]
                .as_array()
                .unwrap()
                .iter()
                .map(|sql| normal(sql.as_str().unwrap()))
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{}", case["test"]);
            observed.push(json!({"test":case["test"],"commands":actual,"returned_error":result.is_err(),"result":result.ok()}));
        }
        pool.close().await.unwrap();
        admin.close().await.unwrap();
        println!("MYSQL_WRITER_NATIVE_DDL_TS {}", json!(observed));
    }
}

#[cfg(test)]
mod pinned_mysql_sink_tests {
    //! Original outer sink recovery calls replayed against disposable real SQL.
    use super::*;
    use serde_json::{json, Value};
    use std::path::Path;

    fn items(value: &Value) -> &[Value] {
        value["items"].as_array().unwrap()
    }

    fn native_cases() -> Vec<Value> {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-sink-original-native.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["source_commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        let records = fixture["records"].as_array().unwrap();
        let roots = [
            "TestGetTableRecoveryInfo_StartTsGreaterThanDDLTs",
            "TestGetTableRecoveryInfo_RemoveDDLTs",
        ];
        roots
            .iter()
            .map(|root| {
                let calls = records
                    .iter()
                    .filter(|record| {
                        record["root"] == *root
                            && record["kind"] == "operation_Sink.GetTableRecoveryInfo"
                    })
                    .collect::<Vec<_>>();
                assert_eq!(calls.len(), 1);
                let arguments = items(&calls[0]["data"]["arguments"]);
                assert_eq!(arguments.len(), 4);
                assert_eq!(
                    arguments[0]["value"]["config"]["exported"]["EnableDDLTs"],
                    true
                );
                let ids = items(&arguments[1])
                    .iter()
                    .map(|id| id["value"].clone())
                    .collect::<Vec<_>>();
                let starts = items(&arguments[2])
                    .iter()
                    .map(|ts| ts["value"].clone())
                    .collect::<Vec<_>>();
                let returns = items(&calls[0]["data"]["returns"]);
                assert_eq!(returns.len(), 4);
                assert_eq!(returns[3]["go_type"], "<nil>");
                let expected = (0..ids.len())
                    .map(|index| {
                        json!({"ts":items(&returns[0])[index]["value"],
                    "skip_syncpoint":items(&returns[1])[index]["value"],
                    "skip_dml":items(&returns[2])[index]["value"]})
                    })
                    .collect::<Vec<_>>();
                let mut commands = Vec::new();
                let mut rows = Vec::new();
                for begin in records.iter().filter(|record| {
                    record["root"] == *root && record["kind"] == "sqlmock_driver_begin"
                }) {
                    let data = &begin["data"];
                    let operation = data["operation"].as_str().unwrap();
                    match operation {
                        "BeginTx" => commands.push("BEGIN".to_owned()),
                        "Commit" => commands.push("COMMIT".to_owned()),
                        "QueryContext" | "ExecContext" => {
                            commands.push(
                                items(&data["arguments"])[1]["value"]
                                    .as_str()
                                    .unwrap()
                                    .to_owned(),
                            );
                            let end = records
                                .iter()
                                .find(|record| {
                                    record["kind"] == "sqlmock_driver_end"
                                        && record["data"]["id"] == data["id"]
                                        && record["data"]["dsn"] == data["dsn"]
                                        && record["data"]["operation"] == operation
                                })
                                .unwrap();
                            let output = items(&end["data"]["returns"]);
                            assert_eq!(output.last().unwrap()["go_type"], "<nil>");
                            if operation == "QueryContext" {
                                let sets = output[0]["value"]["sets"].as_array().unwrap();
                                assert_eq!(sets.len(), 1);
                                rows = sets[0]["rows"]
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .map(|row| {
                                        items(row)
                                            .iter()
                                            .map(|cell| cell["value"].clone())
                                            .collect::<Vec<_>>()
                                    })
                                    .collect();
                            }
                        }
                        _ => (),
                    }
                }
                json!({"root":root,"ids":ids,"starts":starts,"remove":arguments[3]["value"],
                "expected":expected,"native_rows":rows,"commands":commands})
            })
            .collect()
    }

    fn wire_commands(path: &Path) -> Vec<String> {
        std::fs::read(path)
            .unwrap()
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice::<Value>(line).unwrap())
            .filter(|row| row["kind"] == "request" && row["command"] == 3)
            .map(|row| {
                let sql = row["sql"].as_str().unwrap();
                if sql == "START TRANSACTION" {
                    "BEGIN".to_owned()
                } else {
                    sql.to_owned()
                }
            })
            .collect()
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_SINK_RECOVERY_TARGET, ADMIN and WIRE relay"]
    async fn original_sink_recovery_resets_newer_start_flags_and_removes_only_its_identity() {
        let target = std::env::var("MYSQL_SINK_RECOVERY_TARGET").unwrap();
        let admin_uri = std::env::var("MYSQL_SINK_RECOVERY_ADMIN").unwrap();
        let wire = std::path::PathBuf::from(std::env::var("MYSQL_SINK_RECOVERY_WIRE").unwrap());
        let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
        let identity = Identity {
            cluster: "default".into(),
            changefeed: "test/test".into(),
        };
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut admin)
            .await
            .unwrap();
        let processlist = if version.contains("TiDB") {
            "cluster_processlist"
        } else {
            "processlist"
        };
        let mut observed = Vec::new();
        for case in native_cases() {
            admin
                .execute("DROP DATABASE IF EXISTS tidb_cdc")
                .await
                .unwrap();
            create(&mut admin).await.unwrap();
            let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
            let starts: Vec<i64> = serde_json::from_value(case["starts"].clone()).unwrap();
            let remove = case["remove"].as_bool().unwrap();
            let rows = case["native_rows"].as_array().unwrap();
            if remove {
                assert!(rows.is_empty());
                // TiCDC supplied only a mocked affected-row count for cleanup. These
                // real witness rows come from the original arguments, not a TiCDC DB capture.
                for (id, ts) in ids.iter().zip(&starts) {
                    admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{ts}',{id},0,0)").as_str()).await.unwrap();
                }
            } else {
                for row in rows {
                    admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{}',{}, {}, {})",
                    row[1],row[0],u8::from(row[2].as_bool().unwrap()),u8::from(row[3].as_bool().unwrap())).as_str()).await.unwrap();
                }
            }
            // Supplemental isolation witness; not an extra observed input.
            admin
                .execute(
                    "INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','other/feed','987',1,0,0)",
                )
                .await
                .unwrap();
            let pool = crate::sql_pool::Pool::new(&target, 1, 1).unwrap();
            let mut down = pool.take().await.unwrap();
            let connection_id: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
                .fetch_one(&mut *down)
                .await
                .unwrap();
            let start = wire_commands(&wire).len();
            let recovery = table_recovery(&mut down, Some(&identity), &ids, &starts, remove)
                .await
                .unwrap();
            assert_eq!(recovery.len(), ids.len());
            assert_eq!(
                serde_json::to_value(&recovery).unwrap(),
                case["expected"],
                "{}",
                case["root"]
            );
            down.release().await.unwrap();
            let commands = wire_commands(&wire)
                .into_iter()
                .skip(start)
                .collect::<Vec<_>>();
            assert_eq!(
                serde_json::to_value(&commands).unwrap(),
                case["commands"],
                "{}",
                case["root"]
            );
            let own_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test'")
            .fetch_one(&mut admin).await.unwrap();
            assert_eq!(own_rows, if remove { 0 } else { rows.len() as i64 });
            let other_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='other/feed' AND ddl_ts='987'")
            .fetch_one(&mut admin).await.unwrap();
            assert_eq!(other_rows, 1);
            pool.close().await.unwrap();
            let mut gone = false;
            for _ in 0..100 {
                let count: i64 = sqlx::query_scalar(&format!(
                "SELECT COUNT(*) FROM information_schema.{processlist} WHERE ID={connection_id}"
            ))
                .fetch_one(&mut admin)
                .await
                .unwrap();
                if count == 0 {
                    gone = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(gone, "sink recovery connection survived pool close");
            observed.push(json!({"root":case["root"],"ids":ids,"starts":starts,"remove":remove,
            "result":recovery,"commands":commands,"own_rows_after":own_rows,"other_identity_rows":other_rows,
            "connection_closed":gone,"cleanup_seed_from_native_arguments_not_Go_database_capture":remove}));
        }
        admin.close().await.unwrap();
        println!("MYSQL_SINK_NATIVE_RECOVERY {}", json!(observed));
    }
}

#[cfg(test)]
mod pinned_mysql_writer_ddl_tests {
    //! Native raw DDL inputs with the production pre/post marker state machine.
    use super::*;
    use serde_json::{json, Value};
    use sqlx::Row;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn wire(path: &std::path::Path) -> Result<Vec<Value>> {
        std::fs::read(path)?
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| Ok(serde_json::from_slice(line)?))
            .collect()
    }
    async fn markers(down: &mut MySqlConnection) -> Result<Vec<(i64, String, bool, bool)>> {
        sqlx::query("SELECT table_id,ddl_ts,finished,is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE ticdc_cluster_id='default' AND changefeed='test/test' ORDER BY table_id").fetch_all(down).await?.iter().map(|row|Ok((row.try_get(0)?,row.try_get(1)?,row.try_get(2)?,row.try_get(3)?))).collect::<Result<_>>()
    }
    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_DDL_TARGET, PD and WIRE"]
    async fn original_raw_flush_ddl_events_publish_unfinished_then_finished_markers_around_real_ddl(
    ) -> Result<()> {
        let target = std::env::var("MYSQL_WRITER_DDL_TARGET")?;
        let pd = std::env::var("MYSQL_WRITER_DDL_PD")?;
        let trace = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DDL_WIRE")?);
        let mut down = crate::sql_sink::connect(&target).await?;
        crate::worker::metadata(&mut down).await?;
        down.execute("CREATE DATABASE IF NOT EXISTS test").await?;
        down.execute("DROP TABLE IF EXISTS test.t").await?;
        down.execute("DROP TABLE IF EXISTS tidb_cdc.ddl_ts_v1")
            .await?;
        let (failed, _) = tokio::sync::watch::channel(false);
        let mut presence =
            crate::presence::Presence::register(&pd, "default", "127.0.0.1:1", failed).await?;
        ensure!(
            presence.try_lead().await?,
            "native marker owner did not lead"
        );
        let root = presence.authority()?;
        let source = crate::source::Pd::connect(&pd).await?.cluster_id;
        let feed = format!("{source}:managed:native-writer:test");
        let parent = root
            .assign(&feed, b"native-writer".to_vec(), &root.capture_id)
            .await?;
        let (_stop, mut control) = Control::new(String::new());
        control.authority = Some(parent);
        control.downstream = target;
        let native = fixture();
        let mut observations = Vec::new();
        for call in native["records"].as_array().unwrap().iter().filter(|row| {
            row["root"] == "TestMysqlWriter_FlushDDLEvent"
                && row["kind"] == "operation_Writer.FlushDDLEvent"
        }) {
            let value = &call["data"]["arguments"]["items"][1]["value"];
            let input = &value["event"];
            assert!(value["table_info"].is_null());
            let ts = input["finished_ts"].as_u64().unwrap();
            let mut ids = input["blocked_tables"]["TableIDs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|id| id.as_i64().unwrap())
                .collect::<Vec<_>>();
            if let Some(added) = input["need_added_tables"].as_array() {
                ids.extend(added.iter().map(|table| table["TableID"].as_i64().unwrap()));
            }
            ids.sort();
            ids.dedup();
            let first = wire(&trace)?.len();
            let ready_before = control
                .control_pool()
                .await?
                .ddl_ts_ready
                .load(Ordering::Acquire);
            // Native sink tests use the explicit test/test namespace. The normal
            // owner path calls this same implementation after deriving Identity.
            let pending = pre_identified(
                &mut control,
                &feed,
                ts,
                Plan {
                    ids: ids.clone(),
                    dropped: Vec::new(),
                },
                false,
                Identity {
                    cluster: "default".into(),
                    changefeed: "test/test".into(),
                },
            )
            .await?;
            assert!(!pending.as_ref().unwrap().completed);
            let before = markers(&mut down).await?;
            for id in &ids {
                assert!(before.contains(&(*id, ts.to_string(), false, false)));
            }
            crate::redo::execute_mysql_writer_native_event(
                &mut down,
                value,
                &uuid::Uuid::new_v4().to_string(),
            )
            .await?;
            let after_ddl = markers(&mut down).await?;
            assert_eq!(after_ddl, before);
            post(&mut control, &feed, ts, pending).await?;
            let after = markers(&mut down).await?;
            for id in &ids {
                assert!(after.contains(&(*id, ts.to_string(), true, false)));
            }
            let columns = sqlx::query("SHOW COLUMNS FROM test.t")
                .fetch_all(&mut down)
                .await?
                .iter()
                .map(|row| row.try_get::<String, _>("Field"))
                .collect::<sqlx::Result<Vec<_>>>()?;
            assert_eq!(
                columns,
                if ts == 1 {
                    vec!["id", "name"]
                } else {
                    vec!["id", "name", "age"]
                }
            );
            let commands = wire(&trace)?
                .into_iter()
                .skip(first)
                .filter(|row| row["kind"] == "request" && row["command"] == 3)
                .map(|row| row["sql"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            observations.push(json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],"query":input["query"],"type":input["type"],"finished_ts":ts,"ids":ids,"before":before,"after_ddl":after_ddl,"after":after,"columns":columns,"ready_before":ready_before,"ready_after":control.control_pool().await?.ddl_ts_ready.load(Ordering::Acquire),"commands":commands,"source_metadata_missing":true}));
        }
        assert_eq!(observations.len(), 2);
        control.sql_control.take().unwrap().close().await?;
        presence.close().await;
        println!(
            "MYSQL_WRITER_NATIVE_FLUSH_DDL {}",
            json!({"completed":true,"observations":observations,"real_PD_authority_and_control_sessions":true,"original_explicit_identity_preserved":true,"raw_native_queries_not_generated_metadata":true})
        );
        Ok(())
    }

    /// Supply the explicit native writer identity while retaining the production
    /// marker implementation. The sink event may have no table metadata.
    pub(crate) async fn pre_original_mysql_writer_event(
        control: &mut Control,
        feed: &str,
        call: &Value,
    ) -> Result<Option<Pending>> {
        let args = &call["data"]["arguments"]["items"];
        let input = &args[1]["value"]["event"];
        let mut ids = input["blocked_tables"]["TableIDs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_i64().unwrap())
            .collect::<Vec<_>>();
        if let Some(added) = input["need_added_tables"].as_array() {
            ids.extend(added.iter().map(|table| table["TableID"].as_i64().unwrap()));
        }
        ids.sort();
        ids.dedup();
        pre_identified(
            control,
            feed,
            input["finished_ts"].as_u64().unwrap(),
            Plan {
                ids,
                dropped: Vec::new(),
            },
            false,
            Identity {
                cluster: "default".into(),
                changefeed: args[0]["value"]["changefeed"].as_str().unwrap().into(),
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use std::path::PathBuf;

    fn fixture() -> Vec<Value> {
        serde_json::from_str(include_str!("../../../tests/fixtures/ddl-ts-native.json")).unwrap()
    }
    fn identity() -> Identity {
        Identity {
            cluster: "default".into(),
            changefeed: "test/test".into(),
        }
    }
    fn wire_commands(wire: &std::path::Path, start: usize) -> Vec<String> {
        std::fs::read_to_string(wire)
            .unwrap()
            .lines()
            .skip(start)
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|e| e["kind"] == "request" && e["command"] == 3)
            .map(|e| match e["sql"].as_str().unwrap() {
                sql if sql.starts_with("CREATE TABLE IF NOT EXISTS ddl_ts_v1") => {
                    "CREATE TABLE IF NOT EXISTS ddl_ts_v1".to_owned()
                }
                "START TRANSACTION" => "BEGIN".to_owned(),
                sql => sql.to_owned(),
            })
            .collect()
    }
    #[test]
    fn native_query_identity_duplicates_and_boolean_options() {
        for case in fixture() {
            let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
            let query = if case["operation"] == "read" {
                identity().select(&ids)
            } else {
                identity().delete()
            };
            assert_eq!(query, case["query"], "{}", case["name"]);
        }
        for value in ["", "1", "t", "T", "TRUE", "true", "True"] {
            assert!(enabled(&format!("mysql://root@localhost?enable-ddl-ts={value}")).unwrap());
        }
        for value in ["0", "f", "F", "FALSE", "false", "False"] {
            let uri = format!("mysql://root@localhost?enable-ddl-ts={value}");
            assert!(!enabled(&uri).unwrap());
            assert!(!crate::sql_sink::driver_uri(&uri)
                .unwrap()
                .contains("enable-ddl-ts"));
            assert!(!enabled(&crate::sql_sink::connection_uri(&uri).unwrap()).unwrap());
        }
        assert!(enabled("mysql://root@localhost?enable-ddl-ts=yes").is_err());
        assert!(enabled("mysql://root@localhost?enable-ddl-ts=&enable-ddl-ts=false").unwrap());
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL and the owned deadline relay via DDL_TS_TEST_TARGET"]
    async fn real_native_ddl_ts_recovery_and_cleanup() {
        let target = std::env::var("DDL_TS_TEST_TARGET").expect("DDL_TS_TEST_TARGET");
        let admin_uri = std::env::var("DDL_TS_TEST_ADMIN").expect("DDL_TS_TEST_ADMIN");
        let arm = PathBuf::from(std::env::var("DDL_TS_CONTROL").expect("DDL_TS_CONTROL"));
        let proof = PathBuf::from(std::env::var("DDL_TS_PROOF").expect("DDL_TS_PROOF"));
        let wire = PathBuf::from(std::env::var("DDL_TS_WIRE").expect("DDL_TS_WIRE"));
        let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
        let mut findings = Vec::new();
        for case in fixture() {
            let _ = std::fs::remove_file(&arm);
            admin
                .execute("DROP DATABASE IF EXISTS tidb_cdc")
                .await
                .unwrap();
            let fault = case["fault"].as_str().unwrap();
            if fault != "missing_database" {
                admin.execute("CREATE DATABASE tidb_cdc").await.unwrap();
                if !matches!(fault, "missing_table" | "metadata_absent") {
                    create(&mut admin).await.unwrap();
                }
            }
            for row in case["rows"].as_array().unwrap() {
                admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{}',{}, {}, {})",
                row["ddl_ts"],row["table_id"],u8::from(row["finished"].as_bool().unwrap()),u8::from(row["is_syncpoint"].as_bool().unwrap())).as_str()).await.unwrap();
            }
            let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
            let mut connection = pool.take().await.unwrap();
            let mut errors = Vec::new();
            let query = case["query"].as_str().unwrap();
            if fault == "missing_database" {
                errors.push(json!({"match":query,"code":1049}));
            }
            if matches!(
                fault,
                "metadata_absent" | "metadata_present" | "retry" | "create_fail" | "retry_fail"
            ) {
                errors.push(json!({"match":query,"code":9999}));
            }
            if matches!(fault, "retry" | "create_fail" | "retry_fail") {
                errors.push(json!({"match":EXISTS,"code":9997}));
            }
            if fault == "create_fail" {
                errors.push(json!({"match":"CREATE DATABASE IF NOT EXISTS tidb_cdc","code":9996}));
            }
            if fault == "retry_fail" {
                errors.push(json!({"match":query,"code":9998}));
            }
            std::fs::write(
                &arm,
                json!({"mode":"ddl_ts_errors","errors":errors}).to_string(),
            )
            .unwrap();
            let start = std::fs::read_to_string(&wire).unwrap().lines().count();
            let result = if case["operation"] == "read" {
                recovery(&mut connection, &identity(), &ids)
                    .await
                    .map(|rows| serde_json::to_value(rows).unwrap())
            } else {
                remove(&mut connection, &identity())
                    .await
                    .map(|_| Value::Null)
            };
            assert_eq!(
                result.is_err(),
                case["error"].as_bool().unwrap(),
                "{}: {result:?}",
                case["name"]
            );
            if case["operation"] == "read" && !case["error"].as_bool().unwrap() {
                assert_eq!(result.unwrap(), case["recovery"], "{}", case["name"]);
            }
            let remaining: Value = serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
            assert_eq!(remaining["errors"], json!([]), "{}", case["name"]);
            connection.release().await.unwrap();
            let commands = wire_commands(&wire, start);
            assert_eq!(
                serde_json::to_value(&commands).unwrap(),
                case["sequence"],
                "{}/{}",
                case["operation"],
                case["name"]
            );
            let finding = json!({"operation":case["operation"],"name":case["name"],"native_query":case["query"],"expected_error":case["error"],"sql_sequence":commands});
            println!("PASS: DDL-ts native {}/{}", case["operation"], case["name"]);
            findings.push(finding);
        }
        pool.close().await.unwrap();
        admin.execute("DROP DATABASE tidb_cdc").await.unwrap();
        std::fs::write(
            proof,
            json!({"completed":true,"findings":findings}).to_string(),
        )
        .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL and the owned deadline relay via DDL_TS_TEST_TARGET"]
    async fn real_native_ddl_ts_start_merge() {
        let target = std::env::var("DDL_TS_TEST_TARGET").expect("DDL_TS_TEST_TARGET");
        let admin_uri = std::env::var("DDL_TS_TEST_ADMIN").expect("DDL_TS_TEST_ADMIN");
        let arm = PathBuf::from(std::env::var("DDL_TS_CONTROL").expect("DDL_TS_CONTROL"));
        let proof = PathBuf::from(std::env::var("DDL_TS_PROOF").expect("DDL_TS_PROOF"));
        let wire = PathBuf::from(std::env::var("DDL_TS_WIRE").expect("DDL_TS_WIRE"));
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/ddl-ts-start-native.json"
        ))
        .unwrap();
        let mut admin = crate::sql_sink::connect(&admin_uri).await.unwrap();
        let pool = crate::sql_pool::Pool::new(&target, 4, 1).unwrap();
        let mut findings = Vec::new();
        for case in cases {
            let _ = std::fs::remove_file(&arm);
            admin
                .execute("DROP DATABASE IF EXISTS tidb_cdc")
                .await
                .unwrap();
            admin.execute("CREATE DATABASE tidb_cdc").await.unwrap();
            if case["fault"] != "missing_table" {
                create(&mut admin).await.unwrap();
            }
            for row in case["rows"].as_array().unwrap() {
                admin.execute(format!("INSERT INTO tidb_cdc.ddl_ts_v1 VALUES ('default','test/test','{}',{}, {}, {})",
                row["ddl_ts"],row["table_id"],u8::from(row["finished"].as_bool().unwrap()),u8::from(row["is_syncpoint"].as_bool().unwrap())).as_str()).await.unwrap();
            }
            let ids: Vec<i64> = serde_json::from_value(case["ids"].clone()).unwrap();
            let starts: Vec<i64> = serde_json::from_value(case["starts"].clone()).unwrap();
            let mut connection = pool.take().await.unwrap();
            let errors = if case["fault"] == "metadata_present" {
                vec![json!({"match":case["query"],"code":9999})]
            } else {
                Vec::new()
            };
            std::fs::write(
                &arm,
                json!({"mode":"ddl_ts_errors","errors":errors}).to_string(),
            )
            .unwrap();
            let start = std::fs::read_to_string(&wire).unwrap().lines().count();
            let result = table_recovery(
                &mut connection,
                Some(&identity()),
                &ids,
                &starts,
                case["remove"].as_bool().unwrap(),
            )
            .await;
            assert_eq!(
                result.is_err(),
                case["error"].as_bool().unwrap(),
                "{}: {result:?}",
                case["name"]
            );
            if let Ok(recovery) = result {
                assert_eq!(
                    serde_json::to_value(recovery).unwrap(),
                    case["recovery"],
                    "{}",
                    case["name"]
                );
            } else if let Err(error) = result {
                assert!(error.to_string().contains("9999"), "{error:#}");
            }
            let remaining: Value = serde_json::from_slice(&std::fs::read(&arm).unwrap()).unwrap();
            assert_eq!(remaining["errors"], json!([]));
            let commands = wire_commands(&wire, start);
            assert_eq!(
                serde_json::to_value(&commands).unwrap(),
                case["sequence"],
                "{}",
                case["name"]
            );
            connection.release().await.unwrap();
            findings.push(json!({"name":case["name"],"native_test":case["native_test"],"recovery":case["recovery"],"expected_error":case["error"],"sql_sequence":commands}));
            println!("PASS: DDL-ts start merge {}", case["name"]);
        }
        pool.close().await.unwrap();
        admin.execute("DROP DATABASE tidb_cdc").await.unwrap();
        std::fs::write(
            proof,
            json!({"completed":true,"findings":findings}).to_string(),
        )
        .unwrap();
    }
}

#[cfg(test)]
mod startup_tests {
    use super::*;
    use crate::cdcpb::event::{LogType, Row as EventRow};
    use serde_json::{json, Value};

    #[test]
    fn merged_ranges_select_independent_source_positions_without_leaking_them_to_siblings() {
        let span = |start, end| crate::source::Span {
            table_id: 13,
            start: vec![start],
            end: vec![end],
        };
        let left = span(1, 2);
        let right = span(2, 3);
        let mut recovery = Startup::default();
        recovery.positions.insert(
            13,
            Start {
                ts: 30,
                ..Default::default()
            },
        );
        recovery.ranges.insert(
            crate::span_sink::identity(13, "left", &left),
            Start {
                ts: 60,
                skip_syncpoint: true,
                skip_dml: false,
            },
        );
        recovery.ranges.insert(
            crate::span_sink::identity(13, "right", &right),
            Start {
                ts: 80,
                skip_syncpoint: false,
                skip_dml: true,
            },
        );
        let selected = recovery.for_range(13, "left", &left, 10);
        assert_eq!(selected.position(13, 10), 60);
        assert!(selected.positions[&13].skip_syncpoint);
        assert!(selected.ranges.is_empty());
        assert_eq!(
            recovery.for_range(13, "right", &right, 10).position(13, 10),
            80
        );
        assert_eq!(
            recovery
                .for_range(13, "unknown", &left, 10)
                .position(13, 10),
            30
        );
        assert_eq!(
            recovery.for_range(14, "left", &left, 10).position(13, 10),
            30
        );
        let later = recovery.for_range(13, "left", &left, 90);
        assert_eq!(later.position(13, 90), 90);
        assert!(!later.positions[&13].skip_syncpoint);
    }

    #[test]
    fn native_dispatcher_skip_flag_is_separate_from_the_subscription_lower_bound() {
        let start = super::startup::Start {
            ts: 99,
            skip_dml: true,
            skip_syncpoint: false,
        };
        assert_eq!(
            [99, 100, 101]
                .into_iter()
                .filter(|ts| !start.skips_dml(*ts))
                .collect::<Vec<_>>(),
            vec![99, 101]
        );
        let disabled = super::startup::Start {
            skip_dml: false,
            ..start
        };
        assert!(!disabled.skips_dml(100));
    }

    #[tokio::test]
    #[ignore = "requires STARTUP_ROWS_TEST_TARGET and MIXED_TEST_PD"]
    async fn real_native_startup_row_boundaries() {
        let uri = std::env::var("STARTUP_ROWS_TEST_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::configure_session(&mut down).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let endpoint = std::env::var("MIXED_TEST_PD").unwrap();
        let mut pd = crate::source::Pd::connect(&endpoint).await.unwrap();
        let mut findings = Vec::new();
        // Exact event timestamps and skip flags from the two native dispatcher
        // tests. The final case also checks the ordinary lower-bound behavior.
        for (name, skip, offsets, expected) in [
            (
                "subscription_and_native_skip_dml",
                true,
                vec![0, 1, 2],
                vec![3i64],
            ),
            ("native_skip_dml_disabled", false, vec![1], vec![2i64]),
            (
                "ordinary_start_boundary",
                false,
                vec![0, 1, 2],
                vec![2i64, 3],
            ),
        ] {
            let token = uuid::Uuid::new_v4().simple().to_string();
            let db = format!("startup_rows_{token}");
            let feed = format!("{}:startup-rows:{token}", pd.cluster_id);
            let mut info: Value = serde_json::from_str::<Value>(include_str!(
                "../../../tests/fixtures/add-column-job.json"
            ))
            .unwrap()["binlog"]["TableInfo"]
                .clone();
            info["cols"].as_array_mut().unwrap().truncate(2);
            for column in info["cols"].as_array_mut().unwrap() {
                column["type"]["Tp"] = json!(3);
                column["type"]["Flen"] = json!(11);
                column["type"]["Charset"] = json!("binary");
                column["type"]["Collate"] = json!("binary");
            }
            let table = Table::from_value(&info, &db, "items").unwrap();
            info["id"] = json!(123456);
            let jobs = Table::from_value(&info, "mysql", "tidb_ddl_job").unwrap();
            down.execute(format!("CREATE DATABASE {}", crate::codec::quote(&db)).as_str())
                .await
                .unwrap();
            down.execute(table.create_sql(0).unwrap().as_str())
                .await
                .unwrap();
            let (physical, logical) = pd.tso().await.unwrap();
            let start = ((physical as u64) << 18 | logical as u64) - 10;
            pd.protect(&feed, start - 1).await.unwrap();
            sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,?,?)")
                .bind(&feed)
                .bind(start - 1)
                .bind(&table.fingerprint)
                .execute(&mut down)
                .await
                .unwrap();
            let mut config = crate::worker::Config::from_env().unwrap();
            config.downstream = uri.clone();
            config.pd = endpoint.clone();
            config.mq = None;
            let mut progress = crate::worker::Standalone::for_test(&config, &feed)
                .await
                .unwrap();
            let (_stop, mut control) = Control::new(config.upstream.clone());
            control.configure(&config);
            control.safe_mode = true;
            control.recovery.positions.insert(
                table.id,
                super::startup::Start {
                    ts: start,
                    skip_dml: skip,
                    skip_syncpoint: false,
                },
            );
            let temporary = std::env::temp_dir().join(format!("native-startup-{token}"));
            let mut pipeline = crate::pipeline::Pipeline::new(
                [1],
                start - 1,
                &feed,
                &temporary,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
            pipeline.store.begin().await.unwrap();
            for offset in &offsets {
                let id = *offset + 1;
                let mut key = table.prefix.clone();
                key.extend_from_slice(&((id as u64) ^ (1 << 63)).to_be_bytes());
                let value = vec![128, 0, 1, 0, 0, 0, 2, 1, 0, id as u8];
                let row = EventRow {
                    r#type: LogType::Committed as i32,
                    op_type: 1,
                    key,
                    value,
                    start_ts: start - 5,
                    commit_ts: start + *offset as u64,
                    ..Default::default()
                };
                if *offset == 2 {
                    let mut prewrite = row.clone();
                    prewrite.r#type = LogType::Prewrite as i32;
                    prewrite.commit_ts = 0;
                    pipeline.push(1, prewrite).await.unwrap();
                    let mut commit = row;
                    commit.r#type = LogType::Commit as i32;
                    commit.value.clear();
                    pipeline.push(1, commit).await.unwrap();
                } else {
                    pipeline.push(1, row).await.unwrap();
                }
            }
            pipeline
                .push(
                    1,
                    EventRow {
                        r#type: LogType::Initialized as i32,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            pipeline.store.finish().await.unwrap();
            pipeline.resolve(&[1], start + 2);
            let frontier = pipeline.frontier();
            assert_eq!(frontier, start + 2);
            crate::delivery::flush(
                &mut down,
                &table,
                frontier,
                &mut pipeline,
                &mut control,
                &mut pd,
                &jobs,
            )
            .await
            .unwrap();
            let ids: Vec<i64> = sqlx::query_scalar(
                format!("SELECT id FROM {} ORDER BY id", table.qualified).as_str(),
            )
            .fetch_all(&mut down)
            .await
            .unwrap();
            assert_eq!(ids, expected, "{name}");
            // A successful delivery is acknowledged by the source loop, then
            // persisted to the standalone store. Its SQL barrier stays put.
            pipeline.acknowledge(frontier).await.unwrap();
            progress.persist(pipeline.checkpoint, true).await.unwrap();
            assert_eq!(progress.read_saved().await.unwrap(), start + 2);
            let checkpoint: u64 =
                sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
                    .bind(&feed)
                    .fetch_one(&mut down)
                    .await
                    .unwrap();
            assert_eq!(checkpoint, start - 1);
            findings.push(json!({"name":name,"skip_dml":skip,"normalized_start":99,"normalized_events":offsets.iter().map(|t|99+t).collect::<Vec<_>>(),"accepted_ids":ids,"checkpoint_committed":true,"pre_init_commit_matching":offsets.contains(&2)}));
            drop(pipeline);
            drop(control);
            down.execute(format!("DROP DATABASE {}", crate::codec::quote(&db)).as_str())
                .await
                .unwrap();
            sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
                .bind(&feed)
                .execute(&mut down)
                .await
                .unwrap();
            pd.release(&feed).await.unwrap();
        }
        std::fs::write(
            std::env::var("STARTUP_ROWS_PROOF").unwrap(),
            json!({"completed":true,"findings":findings}).to_string(),
        )
        .unwrap();
    }
}
