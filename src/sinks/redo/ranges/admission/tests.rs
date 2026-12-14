    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    #[ignore = "requires ADMISSION_TEST_TARGET real MySQL or TiDB"]
    async fn root_witness_rejects_concurrent_late_probes() {
        let url = std::env::var("ADMISSION_TEST_TARGET").unwrap();
        let mut root = crate::sql_sink::connect(&url).await.unwrap();
        crate::worker::metadata(&mut root).await.unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        start(&mut root, &id).await.unwrap();
        let token = token(&mut root, &id).await.unwrap();
        let mut probe = crate::sql_sink::connect(&url).await.unwrap();
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut probe)
            .await
            .unwrap();
        let mut witness = crate::sql_sink::connect_witness(&url).await.unwrap();
        let first: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut witness)
            .await
            .unwrap();
        witness.close().await.unwrap();
        let mut witness = crate::sql_sink::connect_witness(&url).await.unwrap();
        let second: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut witness)
            .await
            .unwrap();
        assert_ne!(first, second, "witness must open a fresh physical session");
        if version.contains("TiDB") {
            let external: String =
                sqlx::query_scalar("SELECT CAST(@@SESSION.tidb_enable_external_ts_read AS CHAR)")
                    .fetch_one(&mut witness)
                    .await
                    .unwrap();
            assert!(matches!(external.as_str(), "0" | "OFF"));
        }
        witness.close().await.unwrap();
        if version.contains("TiDB") {
            assert!(tidb_alive(&url, &token).await.unwrap());
            let marker = format!("probe-{token}");
            sqlx::query("INSERT INTO tidb_cdc.redo_range_roots VALUES(?,?)")
                .bind(&marker)
                .bind(&token)
                .execute(&mut probe)
                .await
                .unwrap();
            assert!(
                format!("{:#}", alive(&mut probe, &token, &url).await.unwrap_err())
                    .contains("previous witness probe did not finish")
            );
            sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=?")
                .bind(marker)
                .execute(&mut probe)
                .await
                .unwrap();
            assert!(tidb_alive(&url, &token).await.unwrap());
        }
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let url = url.clone();
            let token = token.clone();
            tasks.spawn(async move {
                let mut down = crate::sql_sink::connect(&url).await.unwrap();
                alive(&mut down, &token, &url).await
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap().unwrap();
        }
        root.close().await.unwrap();
        // Repeated concurrent probes of a dead root must never treat another
        // probe's temporary row lock as a live witness.
        for _ in 0..4 {
            for _ in 0..16 {
                let url = url.clone();
                let token = token.clone();
                tasks.spawn(async move {
                    let mut down = crate::sql_sink::connect(&url).await.unwrap();
                    alive(&mut down, &token, &url).await
                });
            }
            while let Some(result) = tasks.join_next().await {
                assert!(format!("{:#}", result.unwrap().unwrap_err())
                    .contains("root session has ended"));
            }
        }
        if version.contains("TiDB") {
            let user = format!("arp_{}", &uuid::Uuid::new_v4().simple().to_string()[..16]);
            sqlx::query(&format!(
                "CREATE USER '{user}'@'%' IDENTIFIED BY 'admission-test'"
            ))
            .execute(&mut probe)
            .await
            .unwrap();
            sqlx::query(&format!(
                "GRANT SELECT,INSERT,DELETE ON tidb_cdc.redo_range_roots TO '{user}'@'%'"
            ))
            .execute(&mut probe)
            .await
            .unwrap();
            let mut restricted = reqwest::Url::parse(&url).unwrap();
            restricted.set_username(&user).unwrap();
            restricted.set_password(Some("admission-test")).unwrap();
            let restricted = restricted.to_string();
            let mut replacement = crate::sql_sink::connect(&url).await.unwrap();
            start(&mut replacement, &id).await.unwrap();
            let new_token = super::token(&mut replacement, &id).await.unwrap();
            let mut limited = crate::sql_sink::connect(&restricted).await.unwrap();
            assert!(
                sqlx::query("SELECT lock_name FROM mysql.advisory_locks LIMIT 1")
                    .execute(&mut limited)
                    .await
                    .is_err()
            );
            assert!(tidb_alive(&restricted, &new_token).await.unwrap());
            alive(&mut limited, &new_token, &restricted).await.unwrap();
            assert!(alive(&mut limited, &token, &restricted).await.is_err());
            replacement.close().await.unwrap();
            assert!(alive(&mut limited, &new_token, &restricted).await.is_err());
            limited.close().await.unwrap();
            sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=?")
                .bind(format!("probe-{new_token}"))
                .execute(&mut probe)
                .await
                .unwrap();
            sqlx::query(&format!("DROP USER '{user}'@'%'"))
                .execute(&mut probe)
                .await
                .unwrap();
        }
        sqlx::query("DELETE FROM tidb_cdc.redo_range_roots WHERE id=? OR id=?")
            .bind(format!("probe-{token}"))
            .bind(id)
            .execute(&mut probe)
            .await
            .unwrap();
    }
