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
