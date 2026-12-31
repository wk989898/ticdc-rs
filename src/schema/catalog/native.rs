//! Metadata for the native MySQL/TiDB sink. The maintainer holds a connection
//! lock while publishing catalog changes under its etcd assignment. A DDL at
//! T first drains DML, then saves the old schema and intent at T-1. Only the
//! completed DDL replaces that state with the new schema at T.
use super::*;
use crate::presence::{Authority, ManifestStore};

pub(crate) struct State {
    pub ts: u64,
    pub catalog: Catalog,
    pub pending: Option<(u64, String)>,
    // The intent covers every range of these physical tables. Other tables
    // must not acquire the DDL's inclusive DML boundary during a merge.
    blocked: Vec<i64>,
    pub reset: Option<String>,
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

// A suspended process cannot release its advisory locks even after its etcd
// lease expires. Bound only idle time between statements. A running query
// must still finish and the successor must acquire the actual session lock.
pub(crate) const LOCK_IDLE_LIMIT: Duration = Duration::from_secs(60);

pub(crate) async fn lock(down: &mut MySqlConnection, owner: &Authority, role: &str) -> Result<()> {
    owner.check().await?;
    acquire(down, owner, role, 0).await.map(|_| ())
}

async fn acquire(
    down: &mut MySqlConnection,
    owner: &Authority,
    role: &str,
    mut retries: usize,
) -> Result<u64> {
    let key = crate::sql_session::name(role);
    // MySQL 8 may infer a non-integer result for LEAST with a bound
    // parameter. SET SESSION wait_timeout requires an integer expression.
    sqlx::query("SET SESSION wait_timeout=CAST(LEAST(@@SESSION.wait_timeout, ?) AS UNSIGNED)")
        .bind(LOCK_IDLE_LIMIT.as_secs())
        .execute(&mut *down)
        .await?;
    loop {
        let (held, connection): (Option<i64>, u64) =
            sqlx::query_as("SELECT GET_LOCK(?,5), CONNECTION_ID()")
                .bind(&key)
                .fetch_one(&mut *down)
                .await?;
        if held == Some(0) && retries > 0 {
            retries -= 1;
            owner.check().await?;
            continue;
        }
        ensure!(held == Some(1), "previous SQL writer still owns {role}");
        owner.check().await?;
        return Ok(connection);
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

pub(super) mod history;
pub(crate) use history::{
    barrier, current, encode as encode_snapshot, pending_ts, physical_catalog, ready_catalog,
};

pub(crate) async fn read(config: &Config, feed: &str) -> Result<Option<State>> {
    let mut store = store(config, feed)?;
    let Some(raw) = store.load().await? else {
        return Ok(None);
    };
    history::read(config, &store, &raw).await.map(Some)
}

pub(crate) async fn remove(config: &Config, feed: &str) -> Result<()> {
    history::remove(config, feed).await
}

pub(crate) async fn reset(
    config: &Config,
    feed: &str,
    plan: &crate::resume::Plan,
    shared: &ManifestStore,
    down: &mut MySqlConnection,
) -> Result<()> {
    let mut store = store(config, feed)?;
    let previous = store.load().await?;
    if let Some(bytes) = &previous {
        if history::reset_matches(bytes, &plan.token)? {
            return Ok(());
        }
    }
    let catalog = plan.load_schema(shared).await?;
    clear_markers(config, feed, down).await?;
    history::snapshot(
        config,
        &mut store,
        &State {
            ts: plan.ts,
            catalog,
            pending: None,
            blocked: vec![],
            reset: Some(plan.token.clone()),
        },
        previous.as_deref(),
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
    let previous = store.load().await?;
    let mut state = if let Some(bytes) = &previous {
        history::read(config, &store, bytes).await?
    } else {
        let start = config.start_ts.context("missing native start timestamp")?;
        config.check_baseline(start)?;
        let ts = config.recovery_checkpoint(feed, start).await?;
        let selected = snapshot(config, spec, pd, feed, ts).await?;
        let catalog = Catalog::baseline(config, spec, selected.tables, selected.views)?;
        if !(config.keyspace.is_some() && config.checkpoint_override) && ts == start {
            clear_markers(config, feed, down).await?;
        }
        let state = State {
            ts,
            catalog,
            pending: None,
            blocked: vec![],
            reset: None,
        };
        history::snapshot(config, &mut store, &state, previous.as_deref()).await?;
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
    if state.catalog.needs_reselection(spec, config)? {
        ensure!(
            state.pending.is_none(),
            "selection update has an unfinished DDL intent"
        );
        let selected = snapshot(config, spec, pd, feed, ts).await?;
        state.catalog = state.catalog.reselected(spec, selected, config)?;
        state.ts = ts;
        history::snapshot(config, &mut store, &state, previous.as_deref()).await?;
    }
    Ok(())
}

// EXCHANGE and cyclic RENAME can leave identical schemas after execution.
// Persist the original physical identity before issuing either statement.
pub(crate) async fn witness(config: &Config, feed: &str, ts: u64, current: Value) -> Result<Value> {
    history::witness(config, feed, ts, current).await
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

fn lane_index(role: &str) -> usize {
    use sha2::{Digest, Sha256};
    role.rsplit_once("/parallel/")
        .and_then(|(_, id)| id.parse::<usize>().ok())
        .unwrap_or_else(|| Sha256::digest(role.as_bytes())[0] as usize)
        % LANES
}

// Reuse the span's SQL lock for the first writer. Auxiliary locks must
// be distinct from that lock and from each other, including on wraparound.
pub(crate) fn span_writer_role(role: &str, index: usize) -> String {
    if index == 0 {
        return role.to_owned();
    }
    format!("{role}/parallel/{}", (lane_index(role) + index) % LANES)
}

pub(crate) fn lane(feed: &str, role: &str) -> String {
    format!("{feed}/sql-lane/{}", lane_index(role))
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
    // Only the pre-lock check can use the monitored DML proof. acquire
    // verifies ownership again after waiting for the session lock.
    authority.check_dml().await?;
    // Unrelated active spans can hash to the same SQL lane. Give a busy
    // lane two more turns without tearing down the whole feed. Each wait
    // is fenced separately. Root ownership and recovery drains never retry.
    acquire(down, authority, &lane(feed, role), 2).await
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
    fn span_writers_keep_the_primary_and_never_collide() {
        for index in 0..LANES {
            let role = format!("f/dispatcher/span/a/parallel/{index}");
            assert_eq!(span_writer_role(&role, 0), role);
            let locks = (0..4)
                .map(|i| lane("f", &span_writer_role(&role, i)))
                .collect::<std::collections::HashSet<_>>();
            assert_eq!(locks.len(), 4);
        }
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
