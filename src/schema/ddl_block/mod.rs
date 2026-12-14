//! Durable range participation in an in-flight catalog DDL. A pass is not a
//! data checkpoint: its DML at T has already committed with the root intent.
use anyhow::{ensure, Result};
use sqlx::{Connection, MySqlConnection};
use std::time::Duration;
mod coordination;
pub(crate) use coordination::{coordinated, includes_trigger, required};

pub(crate) async fn accept(
    down: &mut MySqlConnection,
    feed: &str,
    span: &str,
    ts: u64,
) -> Result<()> {
    accept_many(down, feed, &[span.to_owned()], ts, None).await
}

pub(crate) async fn accept_many(
    down: &mut MySqlConnection,
    feed: &str,
    spans: &[String],
    ts: u64,
    authority: Option<&crate::presence::Authority>,
) -> Result<()> {
    ensure!(
        ts > 1 && !spans.is_empty() && spans.len() <= 8,
        "invalid DDL participant cohort"
    );
    ensure!(
        spans
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            == spans.len(),
        "duplicate DDL participant"
    );
    let mut tx = down.begin().await?;
    crate::catalog::lock(&mut tx, feed, ts - 1).await?;
    let pending: Option<u64> =
        sqlx::query_scalar("SELECT ts FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(feed)
            .fetch_optional(&mut *tx)
            .await?;
    ensure!(
        pending == Some(ts),
        "range pass has no matching durable DDL intent"
    );
    // The existing root lock serializes participant changes. Read this
    // request's bounded set once, after checking its current durable intent.
    let mut prior =
        sqlx::QueryBuilder::<sqlx::MySql>::new("SELECT ts FROM tidb_cdc.span_blocks WHERE feed=");
    prior.push_bind(feed).push(" AND span IN (");
    let mut list = prior.separated(",");
    for span in spans {
        list.push_bind(span);
    }
    list.push_unseparated(")");
    let previous: Vec<u64> = prior.build_query_scalar().fetch_all(&mut *tx).await?;
    ensure!(
        previous.into_iter().all(|prior| prior == ts),
        "range has a different pending DDL"
    );
    let mut insert = sqlx::QueryBuilder::<sqlx::MySql>::new("INSERT INTO tidb_cdc.span_blocks ");
    insert.push_values(spans, |mut row, span| {
        row.push_bind(feed).push_bind(span).push_bind(ts);
    });
    insert.push(" ON DUPLICATE KEY UPDATE ts=VALUES(ts)");
    insert.build().execute(&mut *tx).await?;
    if let Some(authority) = authority {
        authority.check().await?;
    }
    tx.commit().await?;
    Ok(())
}

fn point_name(action: &str) -> String {
    format!("ticdc-rs/dispatcher/{action}")
}

pub(crate) async fn configured(action: &str) -> bool {
    cfg!(feature = "failpoints") && crate::failpoints::configured(&point_name(action)).await
}

/// Keep GC protection and fencing live while an injected action is paused.
/// A routing change cancels the old action; replay recreates range participants
/// from the retained intent and never acknowledges the unfinished DDL.
pub(crate) async fn wait(
    control: &mut crate::worker::Control,
    pd: &mut crate::source::Pd,
    feed: &str,
    ts: u64,
    action: &str,
) -> Result<()> {
    let revision = if let Some(authority) = &control.authority {
        authority.check().await?;
        authority
            .assignment(&crate::dispatcher::barrier(feed))
            .await?
            .map_or(0, |(_, revision)| revision)
    } else {
        0
    };
    let name = point_name(action);
    let pause = crate::failpoints::value(&name);
    tokio::pin!(pause);
    let mut timer = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! {biased;
            _ = control.cancelled() => return Err(crate::worker::Stopped.into()),
            _ = &mut pause => return Ok(()),
            _ = timer.tick() => {
                if let Some(authority) = &control.authority {
                    authority.check().await?;
                    ensure!(authority.assignment(&crate::dispatcher::barrier(feed)).await?
                        .map_or(0, |(_, revision)| revision) == revision,
                        "pending DDL routing changed; rebuild its participants");
                }
                control.maintain(pd, feed, ts - 1).await?;
            },
        }
    }
}

#[cfg(test)]
mod participant_read_test;
