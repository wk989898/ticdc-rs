use super::{finish, Spec};
use sqlx::{Connection, Executor};
use std::{path::PathBuf, time::Instant};

#[tokio::test]
#[ignore = "requires owned SQL target and timeout relay via SQL_TIMEOUT_TEST_TARGET/CONTROL/PROOF"]
async fn real_io_and_context_deadlines() {
    let base = std::env::var("SQL_TIMEOUT_TEST_TARGET").expect("SQL_TIMEOUT_TEST_TARGET");
    let control = PathBuf::from(std::env::var("SQL_TIMEOUT_CONTROL").expect("SQL_TIMEOUT_CONTROL"));
    let proof_path = PathBuf::from(std::env::var("SQL_TIMEOUT_PROOF").expect("SQL_TIMEOUT_PROOF"));
    let cases: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../../../../tests/fixtures/sql-timeout-wire.json")).unwrap();
    let mut proofs = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let op = case["operation"].as_str().unwrap();
        let mut uri = reqwest::Url::parse(&base).unwrap();
        uri.query_pairs_mut()
            .append_pair("read-timeout", case["read"].as_str().unwrap())
            .append_pair("write-timeout", case["write"].as_str().unwrap())
            .append_pair("timeout", case["dial"].as_str().unwrap());
        let uri = crate::sql_sink::connection_uri(uri.as_str()).unwrap();
        let mut settings = serde_json::json!({"match":"timeout-","mode":case["mode"],"once":true});
        for key in ["delay_ms", "chunk", "interval_ms"] {
            if let Some(value) = case.get(key) {
                settings[key] = value.clone();
            }
        }
        let arm = || std::fs::write(&control, serde_json::to_vec(&settings).unwrap()).unwrap();
        if op == "connect" {
            arm();
        } else {
            let _ = std::fs::remove_file(&control);
        }
        let mut started = Instant::now();
        let opened = crate::sql_sink::connect(&uri).await;
        let mut connection = None;
        let mut error = None;
        let mut actual = None;
        match opened {
            Ok(mut down) => {
                if op != "connect" {
                    arm();
                    started = Instant::now();
                    let query = format!("SELECT /*timeout-{name}*/ REPEAT('x',80)");
                    let result = match op {
                        "context" => {
                            down.set_execution_deadline(
                                Instant::now() + Spec::parse(&uri).unwrap().dml(),
                            );
                            let result = (&mut down).fetch_one(query.as_str()).await;
                            finish(&mut down, result)
                                .map(|row| sqlx::Row::get::<String, _>(&row, 0))
                        }
                        "prepare" => {
                            // Like native Conn.PrepareContext(parent), and the
                            // production DML binder: Prepare uses the parent;
                            // the child execution budget starts beforehand.
                            let deadline = Instant::now() + Spec::parse(&uri).unwrap().dml();
                            async {
                                let statement = down
                                    .prepare_owned(&format!("SELECT /*timeout-{name}*/ ?"))
                                    .await?;
                                let mut arguments = sqlx::mysql::MySqlArguments::default();
                                sqlx::Arguments::add(&mut arguments, 1_i64).unwrap();
                                down.set_execution_deadline(deadline);
                                let result = down.execute_owned(&statement, arguments).await;
                                let result = finish(&mut down, result);
                                drop(statement);
                                down.flush_owned_statement_closes().await?;
                                result.map(|_| String::new())
                            }
                            .await
                        }
                        "write" => {
                            let query = format!(
                                "SELECT /*timeout-{name}*/ LENGTH('{}')",
                                "x".repeat(8 << 20)
                            );
                            (&mut down)
                                .fetch_one(query.as_str())
                                .await
                                .map(|_| String::new())
                        }
                        _ => (&mut down)
                            .fetch_one(query.as_str())
                            .await
                            .map(|row| sqlx::Row::get::<String, _>(&row, 0)),
                    };
                    match result {
                        Ok(value) => actual = Some(value),
                        Err(value) => error = Some(value),
                    }
                }
                connection = Some(down);
            }
            Err(value) => error = Some(value),
        }
        let elapsed = started.elapsed();
        assert_eq!(
            error.is_some(),
            case["error"].as_bool().unwrap(),
            "{name}: {error:?}"
        );
        assert!(
            elapsed.as_millis() >= u128::from(case["minimum_ms"].as_u64().unwrap())
                && elapsed.as_millis() <= u128::from(case["maximum_ms"].as_u64().unwrap()),
            "{name}: {elapsed:?} {error:?}"
        );
        if let Some(error) = &error {
            assert!(matches!(error, sqlx::Error::Io(_)), "{name}: {error:?}");
            assert_eq!(
                super::context_expired(error),
                matches!(op, "context" | "prepare"),
                "{name}: socket and execution deadline classification: {error:?}"
            );
        }
        if error.is_none() && op != "connect" {
            assert_eq!(actual, Some("x".repeat(80)), "{name}");
        }
        let _ = std::fs::remove_file(&control);
        let mut reuse_rejected = false;
        if let Some(mut down) = connection {
            let result = (&mut down).fetch_one("SELECT 1").await;
            reuse_rejected = result.is_err();
            if op == "prepare" {
                assert!(
                    result.is_ok(),
                    "unexecuted expired context poisoned socket: {result:?}"
                );
            } else if error.is_some() {
                assert!(reuse_rejected, "timed-out socket was reused: {name}");
            }
            down.close_hard().await.unwrap();
        }
        proofs.push(serde_json::json!({"name":name,"elapsed_ns":elapsed.as_nanos(),"error":error.is_some(),"error_text":format!("{error:?}"),"connection_reuse_rejected":reuse_rejected,"actual":actual}));
        println!("PASS: Rust timeout TCP {name}");
    }
    std::fs::write(
        proof_path,
        serde_json::to_vec_pretty(&serde_json::json!({"completed":true,"proofs":proofs})).unwrap(),
    )
    .unwrap();
}
