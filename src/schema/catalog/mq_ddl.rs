//! MQ uses the same durable intent as SQL DDL. The broker may replay an
//! acknowledged event, but an unfinished PASS must never become a checkpoint.
use super::*;
use crate::compat::collections::{BTreeMap, BTreeSet};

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
        observed.as_ref().is_none_or(|(value, _)| value != b"true"),
        "MQ DDL routing is draining"
    );
    let mut bindings = BTreeMap::from([(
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
    let unique = spans.iter().collect::<BTreeSet<_>>();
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
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires an owned disposable TiDB via MQ_DDL_INTENT_TARGET"]
    async fn pass_progress_precedes_final_ack_without_advancing_checkpoint() {
        let uri = std::env::var("MQ_DDL_INTENT_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let feed = format!("mq-pass-{}", uuid::Uuid::new_v4());
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES (?,99,'{}')")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        let job = json!({"type":2,"schema_name":"source_db","binlog":{"FinishedTS":100}});
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 99).await.unwrap();
        let pending = intent(&mut tx, &feed, 100, &job, false).await.unwrap();
        tx.commit().await.unwrap();
        // Cross the query chunk boundary, and retain an unrelated old range.
        let spans = (0..130)
            .map(|n| format!("selected-{n}"))
            .collect::<Vec<_>>();
        let mut blocks = spans.clone();
        blocks.push("unrelated".into());
        for chunk in blocks.chunks(8) {
            crate::ddl_block::accept_many(&mut down, &feed, chunk, 100, None)
                .await
                .unwrap();
        }
        assert!(!all_passed(&mut down, &feed, 100, &spans).await.unwrap());
        sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=? AND span NOT IN ('selected-129','unrelated')")
            .bind(&feed).execute(&mut down).await.unwrap();
        assert!(!all_passed(&mut down, &feed, 100, &spans).await.unwrap());
        sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=? AND span='selected-129'")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        assert!(all_passed(&mut down, &feed, 100, &spans).await.unwrap());
        // This is the BlockAfterPass window: SQL deletion is durable, while
        // the owner's checkpoint and recovery intent still await final DONE.
        lock(&mut down, &feed, 99).await.unwrap();
        verify_intent(&mut down, &feed, 100, &pending)
            .await
            .unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(count, 1);
        sqlx::query("INSERT INTO tidb_cdc.span_blocks VALUES (?,'selected-129',101)")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        assert!(all_passed(&mut down, &feed, 100, &spans).await.is_err());
        assert!(all_passed(
            &mut down,
            &feed,
            100,
            &["duplicate".into(), "duplicate".into()]
        )
        .await
        .is_err());
        assert!(all_passed(&mut down, &feed, 100, &["".into()])
            .await
            .is_err());
        assert!(all_passed(&mut down, &feed, 100, &[]).await.unwrap());
        let mut tx = down.begin().await.unwrap();
        finish(&mut tx, &feed, 101).await.unwrap();
        sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&feed)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        down.close().await.unwrap();
        println!("NATIVE_MQ_PASS_PROGRESS_COMPLETE selected=130 chunk_boundary=true unrelated_block_retained=true conflicting_timestamp_rejected=true pending_intent_retained=true checkpoint=99");
    }

    #[tokio::test]
    #[ignore = "requires an owned disposable TiDB via MQ_DDL_INTENT_TARGET"]
    async fn durable_intent_reopens_without_advancing_an_unfinished_pass() {
        let uri = std::env::var("MQ_DDL_INTENT_TARGET").unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        crate::worker::metadata(&mut down).await.unwrap();
        let feed = format!("mq-intent-{}", uuid::Uuid::new_v4());
        let job = json!({"type":2,"schema_name":"source_db","binlog":{"FinishedTS":100}});
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES (?,99,'{}')")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 99).await.unwrap();
        let saved = intent(&mut tx, &feed, 100, &job, false).await.unwrap();
        tx.commit().await.unwrap();
        down.close().await.unwrap();
        let mut down = crate::sql_sink::connect(&uri).await.unwrap();
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 99).await.unwrap();
        assert_eq!(
            intent(&mut tx, &feed, 100, &job, true).await.unwrap(),
            saved
        );
        assert!(intent(&mut tx, &feed, 101, &job, true).await.is_err());
        assert!(intent(&mut tx, &feed, 100, &json!({"type":4}), true)
            .await
            .is_err());
        tx.rollback().await.unwrap();
        let parsed: Pending = serde_json::from_str(&saved).unwrap();
        assert_eq!(parsed.catalog_job, job);
        assert!(!parsed.native_history && parsed.witness.is_none());
        crate::ddl_block::accept_many(&mut down, &feed, &["a".into(), "b".into()], 100, None)
            .await
            .unwrap();
        // A failed final transaction must keep both recovery intent and blocks.
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 99).await.unwrap();
        verify_intent(&mut tx, &feed, 100, &saved).await.unwrap();
        finish(&mut tx, &feed, 100).await.unwrap();
        tx.rollback().await.unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(count, 2);
        verify_intent(&mut down, &feed, 100, &saved).await.unwrap();
        let mut tx = down.begin().await.unwrap();
        lock(&mut tx, &feed, 99).await.unwrap();
        verify_intent(&mut tx, &feed, 100, &saved).await.unwrap();
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=100 WHERE feed=?")
            .bind(&feed)
            .execute(&mut *tx)
            .await
            .unwrap();
        finish(&mut tx, &feed, 100).await.unwrap();
        tx.commit().await.unwrap();
        lock(&mut down, &feed, 100).await.unwrap();
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut down)
                .await
                .unwrap();
        assert_eq!(count, 0);
        assert!(intent(&mut down, &feed, 100, &job, true).await.is_err());
        sqlx::query("DELETE FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .execute(&mut down)
            .await
            .unwrap();
        down.close().await.unwrap();
        println!("NATIVE_MQ_DDL_INTENT_COMPLETE reopened=true unfinished_checkpoint=99 committed_checkpoint=100 conflicting_replay_rejected=true final_rollback_preserves_blocks=true");
    }
}
