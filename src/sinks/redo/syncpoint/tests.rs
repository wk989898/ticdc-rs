    #[test]
    fn a_persisted_reset_keeps_its_new_phase_across_a_cold_replay() {
        let spec = crate::syncpoint::Spec {
            interval_ns: 30_500_000_000,
            retention_ns: 3_600_000_000_000,
        };
        let base = 17_001 << 18;
        let first = 30_500 << 18;
        let dropped = 60_500 << 18;
        let next = 61_000 << 18;
        assert_eq!(
            super::resumed(base, dropped, spec, Some(first), None).unwrap(),
            dropped
        );
        for checkpoint in [dropped, dropped + 1, next] {
            assert_eq!(
                super::resumed(base, checkpoint, spec, Some(first), Some((dropped, next))).unwrap(),
                next
            );
        }
        for reset in [
            (base - 1, next),
            (next + 1, next),
            (dropped, dropped),
            (dropped, next - 1),
        ] {
            assert!(super::resumed(base, next, spec, Some(first), Some(reset)).is_err());
        }
        assert!(super::resumed(base, dropped, spec, Some(next), Some((dropped, next))).is_err());
    }

    #[tokio::test]
    #[ignore = "requires disposable REDO_SYNCPOINT_TEST_TARGET with TiDB or MySQL"]
    async fn real_reset_cursor_survives_reconnect_and_rejects_a_stale_checkpoint(
    ) -> anyhow::Result<()> {
        use sqlx::{Connection, Executor};
        let uri = std::env::var("REDO_SYNCPOINT_TEST_TARGET")?;
        let mut down = sqlx::MySqlConnection::connect(&uri).await?;
        down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .await?;
        down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_checkpoints(id VARBINARY(128) PRIMARY KEY,ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").await?;
        down.execute("CREATE TABLE IF NOT EXISTS tidb_cdc.redo_syncpoint_resets(id VARBINARY(128) PRIMARY KEY,through_ts BIGINT UNSIGNED NOT NULL,next_ts BIGINT UNSIGNED NOT NULL) ENGINE=InnoDB").await?;
        let id = format!("reset-test-{}", std::process::id());
        let point = 470_274_555_248_640_000u64;
        let next = point + (1000 << 18);
        sqlx::query("INSERT INTO tidb_cdc.redo_checkpoints VALUES(?,?)")
            .bind(&id)
            .bind(point)
            .execute(&mut down)
            .await?;
        super::save_reset(&mut down, &id, point, next, None).await?;
        down.close().await?;
        let mut down = sqlx::MySqlConnection::connect(&uri).await?;
        let saved: (u64, u64) = sqlx::query_as(
            "SELECT through_ts,next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?",
        )
        .bind(&id)
        .fetch_one(&mut down)
        .await?;
        assert_eq!(saved, (point, next));
        assert!(super::save_reset(&mut down, &id, point - 1, next + 1, None)
            .await
            .is_err());
        let unchanged: (u64, u64) = sqlx::query_as(
            "SELECT through_ts,next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?",
        )
        .bind(&id)
        .fetch_one(&mut down)
        .await?;
        assert_eq!(unchanged, saved);
        let mut tx = down.begin().await?;
        sqlx::query("DELETE FROM tidb_cdc.redo_syncpoint_resets WHERE id=?")
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        tx.rollback().await?;
        let retained: u64 =
            sqlx::query_scalar("SELECT next_ts FROM tidb_cdc.redo_syncpoint_resets WHERE id=?")
                .bind(&id)
                .fetch_one(&mut down)
                .await?;
        assert_eq!(retained, next);
        sqlx::query("DELETE FROM tidb_cdc.redo_syncpoint_resets WHERE id=?")
            .bind(&id)
            .execute(&mut down)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.redo_checkpoints WHERE id=?")
            .bind(&id)
            .execute(&mut down)
            .await?;
        Ok(())
    }

    #[test]
    fn cold_redo_skips_native_points_rounded_before_the_capture_base() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/syncpoint-sequence-native.json"
        ))
        .unwrap();
        let mut checked = 0;
        let mut filtered = 0;
        for case in cases.as_array().unwrap() {
            if case["operation"] != "register"
                || case["skip"] != false
                || case["start"] != case["cursor"]
            {
                continue;
            }
            let base = case["start"].as_u64().unwrap();
            let point = super::initial(
                base,
                crate::syncpoint::Spec {
                    interval_ns: case["interval_ns"].as_u64().unwrap(),
                    retention_ns: 3_600_000_000_000,
                },
            );
            assert_eq!(Some(point), case["accepted"][0].as_u64(), "{case}");
            assert!(point >= base);
            checked += 1;
            filtered += usize::from(case["first"].as_u64().unwrap() < base);
        }
        assert_eq!(checked, 48);
        assert!(filtered > 0);
    }

    #[test]
    fn a_fractional_redo_barrier_resumes_from_the_reported_point_not_a_new_cold_alignment() {
        let interval = 30_500_000_000;
        let first = crate::syncpoint::boundary((17_001_u64 << 18) | 3, interval, false);
        assert_eq!(first, 30_500_u64 << 18);
        let next = crate::syncpoint::following(first, interval);
        assert_eq!(next, 60_500_u64 << 18);
        assert_ne!(next, crate::syncpoint::boundary(first, interval, true));
    }
