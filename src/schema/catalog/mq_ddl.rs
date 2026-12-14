//! MQ uses the same durable intent as SQL DDL. The broker may replay an
//! acknowledged event, but an unfinished PASS must never become a checkpoint.
use super::*;

pub(super) async fn bind_participants(
    config: &Config,
    feed: &str,
    routes: &[crate::span_sink::Route],
) -> Result<Vec<crate::presence::Authority>> {
    let parent = config
        .authority
        .as_ref()
        .context("MQ DDL has no authority")?;
    let barrier = crate::dispatcher::barrier(feed);
    let observed = parent.assignment(&barrier).await?;
    ensure!(
        !observed.as_ref().is_some_and(|(value, _)| value == b"true"),
        "MQ DDL routing is draining"
    );
    let mut bindings = std::collections::BTreeMap::from([(
        barrier,
        observed.as_ref().map_or(0, |(_, revision)| *revision),
    )]);
    for route in routes {
        let mut selected = vec![
            (crate::source::layout::key(feed), route.layout_revision),
            (crate::span_sink::catalog_key(feed), route.catalog_revision),
        ];
        if let Some(revision) = route.hint_revision {
            selected.push((crate::dispatcher::hint(feed, route.table), revision));
        }
        for (key, revision) in selected {
            ensure!(
                bindings
                    .insert(key, revision)
                    .is_none_or(|old| old == revision),
                "mixed MQ DDL routing revisions"
            );
        }
    }
    // Keep each etcd transaction bounded even for a database-wide DDL. Every
    // binding retains the root feed/slot authority and is checked before emit.
    let bindings = bindings.into_iter().collect::<Vec<_>>();
    let mut authorities = Vec::new();
    for chunk in bindings.chunks(32) {
        authorities.push(parent.bind_assignments(chunk).await?);
    }
    Ok(authorities)
}

pub(super) async fn all_passed(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    spans: &[String],
) -> Result<bool> {
    let unique = spans.iter().collect::<std::collections::BTreeSet<_>>();
    ensure!(
        ts > 1
            && unique.len() == spans.len()
            && spans.iter().all(|id| !id.is_empty() && id.len() <= 64),
        "invalid MQ DDL participants"
    );
    let mut passed = true;
    for chunk in spans.chunks(128) {
        let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "SELECT ts FROM tidb_cdc.span_blocks WHERE feed=",
        );
        query.push_bind(feed).push(" AND span IN (");
        let mut ids = query.separated(",");
        for id in chunk {
            ids.push_bind(id);
        }
        ids.push_unseparated(")");
        for at in query
            .build_query_scalar::<u64>()
            .fetch_all(&mut *down)
            .await?
        {
            ensure!(
                at == ts,
                "MQ DDL participant has a conflicting block timestamp"
            );
            passed = false;
        }
    }
    Ok(passed)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn wait_passed(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    pending: &str,
    spans: &[String],
    authorities: &[crate::presence::Authority],
    mut stopped: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
    let wait = async {
        loop {
            for authority in authorities {
                authority.check().await?;
            }
            verify_intent(down, feed, ts, pending).await?;
            if all_passed(down, feed, ts, spans).await? {
                for authority in authorities {
                    authority.check().await?;
                }
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    };
    tokio::select! {
        result = wait => result,
        _ = crate::presence::fenced(&mut stopped) => anyhow::bail!("MQ DDL pass stopped"),
    }
}

pub(super) async fn intent(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    job: &Value,
    replay: bool,
) -> Result<String> {
    ensure!(ts > 1, "invalid MQ DDL timestamp");
    let pending = serde_json::to_string(&Pending {
        native_history: false,
        catalog_job: job.clone(),
        witness: None,
    })?;
    let saved: Option<(u64, String)> =
        sqlx::query_as("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(feed)
            .fetch_optional(&mut *down)
            .await?;
    if let Some(saved) = saved {
        ensure!(
            saved == (ts, pending.clone()),
            "MQ DDL differs from its durable intent"
        );
    } else {
        ensure!(!replay, "MQ DDL recovery intent disappeared");
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES (?,?,?)")
            .bind(feed)
            .bind(ts)
            .bind(&pending)
            .execute(&mut *down)
            .await?;
    }
    Ok(pending)
}

pub(super) async fn verify_intent(
    down: &mut MySqlConnection,
    feed: &str,
    ts: u64,
    pending: &str,
) -> Result<()> {
    let saved: Option<(u64, String)> =
        sqlx::query_as("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(feed)
            .fetch_optional(down)
            .await?;
    ensure!(
        saved
            .as_ref()
            .is_some_and(|(at, value)| *at == ts && value == pending),
        "MQ DDL intent changed before checkpoint commit"
    );
    Ok(())
}

pub(super) async fn finish(down: &mut MySqlConnection, feed: &str, ts: u64) -> Result<()> {
    sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=? AND ts<=?")
        .bind(feed)
        .bind(ts)
        .execute(&mut *down)
        .await?;
    sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=? AND ts=?")
        .bind(feed)
        .bind(ts)
        .execute(down)
        .await?;
    Ok(())
}

#[cfg(test)]
#[path = "mq_ddl/tests.rs"]
mod tests;
