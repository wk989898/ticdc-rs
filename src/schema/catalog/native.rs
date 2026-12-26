//! Metadata for the native MySQL/TiDB sink. The maintainer holds a connection
//! lock while publishing catalog changes under its etcd assignment. A DDL at
//! T first drains DML, then saves the old schema and intent at T-1. Only the
//! completed DDL replaces that state with the new schema at T.
use super::*;
use crate::presence::{Authority, ManifestStore};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct State {
    pub ts: u64,
    pub catalog: Catalog,
    pub pending: Option<(u64, String)>,
    // The intent covers every range of these physical tables. Other tables
    // must not acquire the DDL's inclusive DML boundary during a merge.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    blocked: Vec<i64>,
    #[serde(default)]
    pub reset: Option<String>,
    #[serde(default)]
    witness: Option<Value>,
}

impl State {
    pub(crate) fn pending_for(&self, physical: i64) -> Option<u64> {
        self.pending
            .as_ref()
            .filter(|_| self.blocked.contains(&physical))
            .map(|(ts, _)| *ts)
    }

    pub(crate) fn check_pending(&self, ts: u64) -> Result<()> {
        ensure!(
            self.ts.checked_add(1) == Some(ts)
                && self
                    .pending
                    .as_ref()
                    .is_some_and(|(pending, _)| *pending == ts),
            "DDL intent changed"
        );
        Ok(())
    }
}

pub(crate) async fn lock(down: &mut MySqlConnection, owner: &Authority, role: &str) -> Result<()> {
    acquire(down, owner, role, 0).await
}

async fn acquire(
    down: &mut MySqlConnection,
    owner: &Authority,
    role: &str,
    mut retries: usize,
) -> Result<()> {
    let key = crate::sql_session::name(role);
    loop {
        owner.check().await?;
        let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?,5)")
            .bind(&key)
            .fetch_one(&mut *down)
            .await?;
        if held == Some(0) && retries > 0 {
            retries -= 1;
            continue;
        }
        ensure!(held == Some(1), "previous SQL writer still owns {role}");
        return owner.check().await;
    }
}

pub(crate) async fn unlock(down: &mut MySqlConnection, role: &str) -> Result<()> {
    let released: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK(?)")
        .bind(crate::sql_session::name(role))
        .fetch_one(down)
        .await?;
    ensure!(released == Some(1), "lost SQL writer lock for {role}");
    Ok(())
}

pub(crate) async fn claim(
    down: &mut MySqlConnection,
    config: &Config,
    feed: &str,
    source: u64,
) -> Result<()> {
    if let Some(source) = config.sql_source(source) {
        crate::resume::check_target(down, source).await?;
    }
    let owner = config.authority.as_ref().context("missing SQL owner")?;
    lock(down, owner, feed).await?;
    // A control connection can outlive the root socket during failover.
    let role = format!("{feed}/control");
    lock(down, owner, &role).await?;
    unlock(down, &role).await
}

fn store(config: &Config, feed: &str) -> Result<ManifestStore> {
    let progress = config
        .sql_progress
        .as_ref()
        .context("missing SQL progress")?;
    Ok(config
        .authority
        .as_ref()
        .context("missing SQL owner")?
        .checkpoint_store(&progress.catalog_key(feed)))
}

fn decode(bytes: &[u8]) -> Result<State> {
    let state: State = serde_json::from_reader(zstd::stream::Decoder::new(bytes)?)?;
    ensure!(
        state.catalog.catalog_version == 1
            && state.ts > 0
            && (state.pending.is_some() || state.blocked.is_empty())
            && state
                .pending
                .as_ref()
                .is_none_or(|(ts, _)| state.ts.checked_add(1) == Some(*ts)),
        "invalid native catalog boundary"
    );
    Ok(state)
}

pub(crate) async fn read(config: &Config, feed: &str) -> Result<Option<State>> {
    store(config, feed)?
        .load()
        .await?
        .as_deref()
        .map(decode)
        .transpose()
}

async fn commit(store: &mut ManifestStore, state: &State) -> Result<()> {
    let bytes = zstd::stream::encode_all(serde_json::to_vec(state)?.as_slice(), 1)?;
    store.commit(bytes).await
}

pub(super) async fn save(
    config: &Config,
    feed: &str,
    catalog: &Catalog,
    ts: u64,
    pending: Option<(u64, String)>,
    blocked: &[i64],
) -> Result<()> {
    let mut store = store(config, feed)?;
    let old = decode(&store.load().await?.context("native catalog disappeared")?)?;
    ensure!(
        ts >= old.ts
            && match old.pending {
                Some((expected, _)) => pending.is_none() && ts == expected,
                None => pending.is_some(),
            },
        "native DDL boundary changed"
    );
    commit(
        &mut store,
        &State {
            ts,
            catalog: catalog.clone(),
            pending,
            blocked: blocked.to_vec(),
            witness: None,
            reset: old.reset,
        },
    )
    .await
}

pub(crate) async fn remove(config: &Config, feed: &str) -> Result<()> {
    let mut store = store(config, feed)?;
    if store.load().await?.is_some() {
        store.clear().await?;
    }
    Ok(())
}

pub(crate) async fn reset(
    config: &Config,
    feed: &str,
    plan: &crate::resume::Plan,
    down: &mut MySqlConnection,
) -> Result<()> {
    let mut store = store(config, feed)?;
    if let Some(bytes) = store.load().await? {
        if decode(&bytes)?.reset.as_ref() == Some(&plan.token) {
            return Ok(());
        }
    }
    clear_markers(config, feed, down).await?;
    commit(
        &mut store,
        &State {
            ts: plan.ts,
            catalog: serde_json::from_value(plan.schema.clone())?,
            pending: None,
            blocked: vec![],
            witness: None,
            reset: Some(plan.token.clone()),
        },
    )
    .await
}

pub(crate) async fn clear_markers(
    config: &Config,
    feed: &str,
    down: &mut MySqlConnection,
) -> Result<()> {
    crate::syncpoint::clear_native(config, feed).await?;
    if let Some(identity) = crate::ddl_ts::Identity::managed_scoped(
        config.authority.as_ref(),
        feed,
        &config.downstream,
        config.keyspace.as_ref(),
    )? {
        crate::ddl_ts::remove(down, &identity).await?;
    }
    Ok(())
}

pub(super) async fn initialize(
    config: &Config,
    feed: &str,
    spec: &Spec,
    pd: &mut Pd,
    down: &mut MySqlConnection,
) -> Result<()> {
    let mut store = store(config, feed)?;
    let mut state = if let Some(bytes) = store.load().await? {
        decode(&bytes)?
    } else {
        let start = config.start_ts.context("missing native start timestamp")?;
        config.check_baseline(start)?;
        let ts = config.recovery_checkpoint(feed, start).await?;
        let selected = snapshot(config, spec, pd, feed, ts).await?;
        let mut catalog = Catalog {
            catalog_version: 1,
            filter: spec.clone(),
            table_route: config.table_route.clone(),
            force_replicate: config.force_replicate,
            next_key: 1,
            tables: vec![],
            views: selected.views,
        };
        let filter = config.event_filter.compile()?;
        for schema in selected.tables {
            let table = Table::from_value(&schema, "", "")?;
            catalog.add(&table)?;
            catalog.tables.last_mut().unwrap().filtered_data =
                config.bdr_mode || filter.divergent(&table);
        }
        catalog.route_tables()?;
        if !(config.keyspace.is_some() && config.checkpoint_override) && ts == start {
            clear_markers(config, feed, down).await?;
        }
        let state = State {
            ts,
            catalog,
            pending: None,
            blocked: vec![],
            witness: None,
            reset: None,
        };
        commit(&mut store, &state).await?;
        state
    };
    let ts = config.recovery_checkpoint(feed, state.ts).await?;
    check_schema_floor(ts, state.ts).await?;
    ensure!(
        state.pending.is_none() || ts == state.ts,
        "checkpoint passed an unfinished DDL"
    );
    ensure!(
        state.catalog.force_replicate == config.force_replicate,
        "catalog replication mode changed"
    );
    pd.protect(feed, ts).await?;
    if state.catalog.filter != *spec || state.catalog.table_route != config.table_route {
        ensure!(
            state.pending.is_none(),
            "selection update has an unfinished DDL intent"
        );
        let selected = snapshot(config, spec, pd, feed, ts).await?;
        state.catalog = state.catalog.reselected(spec, selected, config)?;
        state.ts = ts;
        commit(&mut store, &state).await?;
    }
    Ok(())
}

// EXCHANGE and cyclic RENAME can leave identical schemas after execution.
// Persist the original physical identity before issuing either statement.
pub(crate) async fn witness(config: &Config, feed: &str, ts: u64, current: Value) -> Result<Value> {
    let mut store = store(config, feed)?;
    let mut state = decode(&store.load().await?.context("missing SQL catalog")?)?;
    state.check_pending(ts)?;
    if let Some(saved) = state.witness {
        return Ok(saved);
    }
    state.witness = Some(current.clone());
    commit(&mut store, &state).await?;
    Ok(current)
}

async fn physical_id(down: &mut MySqlConnection, table: &Table) -> Result<u64> {
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut *down)
        .await?;
    if version.contains("TiDB") {
        return Ok(sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS UNSIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?")
            .bind(table.target_db()).bind(table.target_name()).fetch_one(down).await?);
    }
    let lower: u64 = sqlx::query_scalar("SELECT CAST(@@lower_case_table_names AS UNSIGNED)")
        .fetch_one(&mut *down)
        .await?;
    let encode = |name: &str| {
        if lower == 0 {
            crate::exchange::filename(name)
        } else {
            crate::exchange::filename(&name.to_lowercase())
        }
    };
    let name = format!(
        "{}/{}",
        encode(table.target_db())?,
        encode(table.target_name())?
    );
    sqlx::query_scalar("SELECT TABLE_ID FROM information_schema.innodb_tables WHERE BINARY NAME=?")
        .bind(name)
        .fetch_one(down)
        .await
        .context("cyclic RENAME requires access to physical table IDs")
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn rename(
    config: &Config,
    down: &mut MySqlConnection,
    feed: &str,
    before: &Catalog,
    changes: &[&Change],
    views: &[(Table, Table)],
    replay: bool,
    pd: &mut Pd,
    ts: u64,
) -> Result<()> {
    if views.is_empty() && changes.len() == 1 && changes[0].ddl.single_rename() {
        return changes[0].ddl.execute(down, feed, replay).await;
    }
    let mut clauses = Vec::new();
    let mut final_names = Vec::new();
    let mut old_tables = Vec::new();
    for change in changes {
        let old = before
            .tables
            .iter()
            .find(|m| m.key == change.key)
            .context("missing rename member")?
            .table()?;
        let next = &change.ddl.table;
        crate::schema_ddl::bootstrap_table(down, pd.clone(), ts, next, config.authority.as_ref())
            .await?;

        old_tables.push(old);
    }
    // A mixed RENAME is atomic. Keep temporary view names in their own
    // database, and include them in the same replay proof as the tables.
    let moves = old_tables
        .iter()
        .zip(changes)
        .map(|(old, c)| (old, &c.ddl.table))
        .chain(views.iter().map(|(old, new)| (old, new)))
        .collect::<Vec<_>>();
    for (i, (old, next)) in moves.iter().enumerate() {
        if i >= changes.len()
            && !moves
                .iter()
                .any(|(other, _)| other.target_qualified() == next.target_qualified())
        {
            clauses.push(format!(
                "{} TO {}",
                old.target_qualified(),
                next.target_qualified()
            ));
            continue;
        }
        let tmp = format!(
            "{}.{}",
            quote(old.target_db()),
            quote(&format!("_rename_{ts}_{i}"))
        );
        clauses.push(format!("{} TO {tmp}", old.target_qualified()));
        final_names.push(format!("{tmp} TO {}", next.target_qualified()));
    }
    // One disappearing name proves whether the entire atomic RENAME ran.
    // For a closed cycle, follow a moving table by physical ID instead.
    let complete = if let Some((old, _)) = moves.iter().find(|(old, _)| {
        !moves
            .iter()
            .any(|(_, next)| next.target_qualified() == old.target_qualified())
    }) {
        replay && sqlx::query_scalar::<_,i64>("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?")
            .bind(old.target_db()).bind(old.target_name()).fetch_one(&mut *down).await? == 0
    } else if let Some((old, next)) = moves
        .iter()
        .find(|(old, next)| old.target_qualified() != next.target_qualified())
    {
        let id = physical_id(down, old).await?;
        let saved = witness(config, feed, ts, json!(id))
            .await?
            .as_u64()
            .context("invalid rename witness")?;
        if id == saved {
            false
        } else {
            ensure!(
                physical_id(down, next).await? == saved,
                "ambiguous cyclic RENAME result"
            );
            true
        }
    } else {
        true
    };
    if !complete {
        clauses.extend(final_names);
        down.execute(
            worker::ddl_sql(feed, &format!("RENAME TABLE {}", clauses.join(","))).as_str(),
        )
        .await?;
    }
    for change in changes {
        ddl::validate(down, &change.ddl.table).await?;
    }
    for (_, next) in views {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=? AND table_type='VIEW'")
            .bind(next.target_db()).bind(next.target_name()).fetch_one(&mut *down).await?;
        ensure!(
            count == 1,
            "missing renamed view {}",
            next.target_qualified()
        );
    }
    Ok(())
}

// A bounded namespace lets a new maintainer drain *all* previous writers
// without storing physical connection IDs or enumerating historical spans.
// Ordered lanes use distinct slots so a waiting COMMIT cannot block its own
// predecessor. Span hash collisions only serialize unrelated batches.
const LANES: usize = 64;

fn lane(feed: &str, role: &str) -> String {
    use sha2::{Digest, Sha256};
    let index = role
        .rsplit_once("/parallel/")
        .and_then(|(_, id)| id.parse::<usize>().ok())
        .unwrap_or_else(|| Sha256::digest(role.as_bytes())[0] as usize)
        % LANES;
    format!("{feed}/sql-lane/{index}")
}

pub(crate) async fn claim_lane(
    down: &mut MySqlConnection,
    authority: &Authority,
    feed: &str,
    role: &str,
    source: Option<u64>,
) -> Result<u64> {
    if let Some(source) = source {
        crate::resume::check_target(down, source).await?;
    }
    // Unrelated active spans can hash to the same SQL lane. Give a busy
    // lane two more turns without tearing down the whole feed. Each wait
    // is fenced separately. Root ownership and recovery drains never retry.
    acquire(down, authority, &lane(feed, role), 2).await?;
    Ok(sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(down)
        .await?)
}

pub(crate) async fn release_lane(down: &mut MySqlConnection, feed: &str, role: &str) -> Result<()> {
    unlock(down, &lane(feed, role)).await
}

pub(crate) async fn drain(down: &mut MySqlConnection, owner: &Authority, feed: &str) -> Result<()> {
    owner.check().await?;
    for i in 0..LANES {
        let key = crate::sql_session::name(&format!("{feed}/sql-lane/{i}"));
        let ok: Option<i64> = sqlx::query_scalar("SELECT IF(GET_LOCK(?,5)=1,RELEASE_LOCK(?),0)")
            .bind(&key)
            .bind(&key)
            .fetch_one(&mut *down)
            .await?;
        ensure!(
            ok == Some(1),
            "previous SQL writer did not drain for {feed}"
        );
    }
    owner.check().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_ddl_must_directly_follow_the_catalog_checkpoint() {
        let state = json!({
            "ts": 41,
            "catalog": {"catalog_version":1,"filter":{"rules":["*.*"]},"next_key":1,"tables":[]},
            "pending": [42,"job"],
            "witness": 123
        });
        let encode =
            |value: &Value| zstd::stream::encode_all(value.to_string().as_bytes(), 1).unwrap();
        let saved = decode(&encode(&state)).unwrap();
        assert_eq!(saved.pending, Some((42, "job".to_string())));
        assert_eq!(saved.witness, Some(json!(123)));
        saved.check_pending(42).unwrap();
        assert!(saved.check_pending(41).is_err());
        assert!(saved.check_pending(43).is_err());
        let mut done = saved;
        done.ts = 42;
        done.pending = None;
        // Neither a stale PASS nor the next DDL may acknowledge this state.
        assert!(done.check_pending(42).is_err());
        assert!(done.check_pending(43).is_err());
        let mut invalid = state;
        invalid["ts"] = json!(42);
        assert!(decode(&encode(&invalid)).is_err());
    }

    #[test]
    fn restored_pending_ddl_only_blocks_its_physical_tables() {
        let mut value = json!({
            "ts": 41,
            "catalog": {"catalog_version":1,"filter":{"rules":["*.*"]},"next_key":1,"tables":[]},
            "pending": [42, "job"],
            "blocked": [0, 13, 17]
        });
        let encode =
            |value: &Value| zstd::stream::encode_all(value.to_string().as_bytes(), 1).unwrap();
        let saved = decode(&encode(&value)).unwrap();
        assert_eq!(saved.pending_for(13), Some(42));
        assert_eq!(saved.pending_for(17), Some(42));
        assert_eq!(saved.pending_for(14), None);
        value["pending"] = Value::Null;
        assert!(decode(&encode(&value)).is_err());
    }

    #[test]
    fn ordered_writers_do_not_wait_on_the_same_session_lock() {
        for (writers, lanes) in [(1, 16), (4, 4)] {
            let mut roles = std::collections::HashSet::new();
            for writer in 0..writers {
                for slot in 0..lanes {
                    let role = crate::dispatcher::transaction_role("f", writer, slot);
                    assert!(roles.insert(lane("f", &role)));
                }
            }
        }
    }
}
