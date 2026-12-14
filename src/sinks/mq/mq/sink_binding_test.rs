use super::*;
use std::collections::BTreeMap;
use std::sync::{LazyLock, Mutex};
use tokio::sync::Barrier;

static MISSING: LazyLock<Mutex<BTreeMap<String, Arc<Barrier>>>> = LazyLock::new(Mutex::default);

pub(super) async fn after_missing(feed: &str) {
    let barrier = MISSING.lock().unwrap().get(feed).cloned();
    if let Some(barrier) = barrier {
        barrier.wait().await;
    }
}

#[tokio::test]
#[ignore = "requires disposable real DML_PREP_TEST_TARGET"]
async fn concurrent_cold_sink_bindings_converge_without_accepting_different_configs() -> Result<()>
{
    use sqlx::Connection;
    let target = std::env::var("DML_PREP_TEST_TARGET")?;
    let mut observer = crate::sql_sink::connect(&target).await?;
    crate::worker::metadata(&mut observer).await?;
    let token = uuid::Uuid::new_v4().simple().to_string();
    let mq = Spec::Blackhole(crate::blackhole::Spec { blackhole: true });
    let mut cases = Vec::new();
    for (label, legacy) in [
        ("same-sql", false),
        ("same-mq", false),
        ("conflict", false),
        ("legacy-sql", true),
    ] {
        let feed = format!("binding-{token}-{label}");
        if legacy {
            sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,100,'{}')")
                .bind(&feed)
                .execute(&mut observer)
                .await?;
        }
        let expected = (0..8)
            .map(|n| {
                if label == "same-mq" || label == "conflict" && n % 2 == 0 {
                    Some(mq.clone())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        assert!(MISSING
            .lock()
            .unwrap()
            .insert(feed.clone(), Arc::new(Barrier::new(8)))
            .is_none());
        let mut tasks = tokio::task::JoinSet::new();
        for (index, spec) in expected.iter().cloned().enumerate() {
            let target = target.clone();
            let feed = feed.clone();
            tasks.spawn(async move {
                let mut down = crate::sql_sink::connect(&target).await?;
                let result = bind(&mut down, &feed, spec.as_ref()).await;
                down.close().await?;
                Ok::<_, anyhow::Error>((index, result.map_err(|e| format!("{e:#}"))))
            });
        }
        let mut results = Vec::new();
        while let Some(result) = tasks.join_next().await {
            results.push(result??);
        }
        MISSING.lock().unwrap().remove(&feed);
        let stored: String =
            sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await?;
        let winner: Value = serde_json::from_str(&stored)?;
        let mut successes = 0;
        for (index, result) in &results {
            let matches = serde_json::to_value(&expected[*index])? == winner;
            ensure!(
                result.is_ok() == matches,
                "{label}: durable identity match={matches}, result={result:?}"
            );
            if matches {
                successes += 1;
            } else {
                ensure!(
                    result
                        .as_ref()
                        .unwrap_err()
                        .contains("sink configuration differs"),
                    "conflicting binding lost semantic error"
                );
            }
        }
        ensure!(
            successes == if label == "conflict" { 4 } else { 8 },
            "wrong binding winner count"
        );
        let other = if winner.is_null() { Some(&mq) } else { None };
        ensure!(
            bind(&mut observer, &feed, other).await.is_err(),
            "changed durable identity admitted"
        );
        let unchanged: String =
            sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await?;
        ensure!(unchanged == stored, "conflict changed durable binding");
        cases.push(serde_json::json!({"case":label,"attempts":8,"successes":successes,"binding_unchanged_after_conflict":true}));
    }
    let feed = format!("binding-{token}-legacy-reject");
    sqlx::query("INSERT INTO tidb_cdc.checkpoints(feed,ts,schema_json) VALUES(?,100,'{}')")
        .bind(&feed)
        .execute(&mut observer)
        .await?;
    let error = bind(&mut observer, &feed, Some(&mq)).await.unwrap_err();
    ensure!(
        error
            .to_string()
            .contains("existing SQL feed cannot switch to MQ"),
        "legacy restriction changed"
    );
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.sink_bindings WHERE feed=?")
        .bind(&feed)
        .fetch_one(&mut observer)
        .await?;
    ensure!(count == 0, "rejected legacy switch persisted a binding");
    let malformed = format!("binding-{token}-malformed");
    sqlx::query("INSERT INTO tidb_cdc.sink_bindings VALUES(?,'invalid-json')")
        .bind(&malformed)
        .execute(&mut observer)
        .await?;
    ensure!(
        bind(&mut observer, &malformed, None).await.is_err(),
        "malformed identity admitted"
    );
    let saved: String =
        sqlx::query_scalar("SELECT config_json FROM tidb_cdc.sink_bindings WHERE feed=?")
            .bind(&malformed)
            .fetch_one(&mut observer)
            .await?;
    ensure!(saved == "invalid-json", "malformed identity overwritten");
    observer.close().await?;
    println!(
        "SINK_BINDING_CONCURRENCY {}",
        serde_json::json!({"completed":true,"cases":cases,
        "actual_bind_entry":true,"synchronized_after_absence_read":true,
        "different_configs_rejected":true,"legacy_sql_to_mq_rejected":true,"malformed_identity_rejected":true})
    );
    Ok(())
}
