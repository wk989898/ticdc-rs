use super::*;

async fn questions(down: &mut MySqlConnection, mysql: bool) -> Result<Option<u64>> {
    if !mysql {
        return Ok(None);
    }
    let (_, n): (String, String) = sqlx::query_as("SHOW SESSION STATUS LIKE 'Questions'")
        .fetch_one(down)
        .await?;
    Ok(Some(n.parse()?))
}

#[tokio::test]
#[ignore = "requires disposable DDL_PARTICIPANT_TEST_TARGET/PD"]
async fn participant_prior_reads_preserve_conflicts_rollback_and_budget() -> Result<()> {
    let target = std::env::var("DDL_PARTICIPANT_TEST_TARGET")?;
    let endpoint = std::env::var("DDL_PARTICIPANT_TEST_PD")?;
    let (failed, _) = tokio::sync::watch::channel(false);
    let token = uuid::Uuid::new_v4().simple().to_string();
    let mut presence = crate::presence::Presence::register(
        &endpoint,
        &format!("participant-{token}"),
        "127.0.0.1:1",
        failed,
    )
    .await?;
    ensure!(presence.try_lead().await?, "test owner did not lead");
    let root = presence.authority()?;
    let mut down = crate::sql_sink::connect(&target).await?;
    let mut observer = crate::sql_sink::connect(&target).await?;
    crate::worker::metadata(&mut observer).await?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut observer)
        .await?;
    let mysql = !version.contains("TiDB");
    let mut budgets = Vec::new();
    for count in [1_usize, 3, 8] {
        let feed = format!("participant-{token}-{count}");
        let authority = root
            .assign(&feed, b"owner".to_vec(), &root.capture_id)
            .await?;
        sqlx::query("INSERT INTO tidb_cdc.checkpoints VALUES(?,100,'{}')")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,101,'{}')")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        let spans = (0..count)
            .map(|n| {
                if n == 1 {
                    "范围".to_owned()
                } else {
                    format!("part-{n}")
                }
            })
            .collect::<Vec<_>>();
        let before = questions(&mut down, mysql).await?;
        accept_many(&mut down, &feed, &spans, 101, Some(&authority)).await?;
        let after = questions(&mut down, mysql).await?;
        let rows: Vec<u64> = sqlx::query_scalar("SELECT ts FROM tidb_cdc.span_blocks WHERE feed=?")
            .bind(&feed)
            .fetch_all(&mut observer)
            .await?;
        ensure!(rows == vec![101; count], "participant set differs");
        accept_many(&mut down, &feed, &spans, 101, Some(&authority)).await?;
        let mut samples = Vec::new();
        if count == 8 {
            for _ in 0..5 {
                let at = std::time::Instant::now();
                for _ in 0..10 {
                    accept_many(&mut down, &feed, &spans, 101, Some(&authority)).await?;
                }
                samples.push(at.elapsed().as_secs_f64());
            }
        }
        // A conflict in the last supplied member must leave every other member absent.
        sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=?")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        sqlx::query("INSERT INTO tidb_cdc.span_blocks VALUES(?,?,103)")
            .bind(&feed)
            .bind(spans.last().unwrap())
            .execute(&mut observer)
            .await?;
        ensure!(
            accept_many(&mut down, &feed, &spans, 101, Some(&authority))
                .await
                .is_err(),
            "conflicting pending span admitted"
        );
        down.ping().await?;
        let rows: Vec<u64> = sqlx::query_scalar("SELECT ts FROM tidb_cdc.span_blocks WHERE feed=?")
            .bind(&feed)
            .fetch_all(&mut observer)
            .await?;
        ensure!(
            rows == vec![103],
            "conflict partially inserted participants"
        );
        sqlx::query("DELETE FROM tidb_cdc.span_blocks WHERE feed=?")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        ensure!(
            accept_many(&mut down, &feed, &spans, 101, Some(&authority))
                .await
                .is_err(),
            "missing intent admitted"
        );
        down.ping().await?;
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES(?,101,'{}')")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=102 WHERE feed=?")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        ensure!(
            accept_many(&mut down, &feed, &spans, 101, Some(&authority))
                .await
                .is_err(),
            "changed SQL root admitted"
        );
        down.ping().await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=100 WHERE feed=?")
            .bind(&feed)
            .execute(&mut observer)
            .await?;
        let key = format!("{feed}/stale");
        let stale = authority
            .assign(&key, b"old".to_vec(), &root.capture_id)
            .await?;
        authority
            .assign(&key, b"new".to_vec(), &root.capture_id)
            .await?;
        ensure!(
            accept_many(&mut down, &feed, &spans, 101, Some(&stale))
                .await
                .is_err(),
            "stale authority committed participants"
        );
        down.ping().await?;
        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM tidb_cdc.span_blocks WHERE feed=?")
                .bind(&feed)
                .fetch_one(&mut observer)
                .await?;
        ensure!(remaining == 0, "failed admission left participants");
        let cp: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
            .bind(&feed)
            .fetch_one(&mut observer)
            .await?;
        ensure!(cp == 100, "participant operation advanced SQL root");
        authority.check().await?;
        budgets.push(serde_json::json!({"members":count,"questions_including_observer":before.zip(after).map(|(a,b)|b-a),"samples":samples,
            "conflict_atomic":true,"missing_intent_rejected":true,"changed_root_rejected":true,"stale_authority_rolled_back":true,"root_unchanged":true}));
    }
    down.close().await?;
    observer.close().await?;
    presence.close().await;
    println!(
        "DDL_PARTICIPANT_RESULT {}",
        serde_json::json!({"completed":true,"mysql":mysql,"budgets":budgets,"calls_per_sample":10})
    );
    Ok(())
}
