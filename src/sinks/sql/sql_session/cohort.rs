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
#[path = "cohort/admission_tests.rs"]
mod admission_tests;
