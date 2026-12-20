use super::*;
use sqlx::{sqlite::SqliteConnectOptions, ConnectOptions, Connection};
use std::time::Duration;

fn exercise(case: &str, name: &str) {
    if std::env::var("TICDC_SQL_LOG_BUDGET_CHILD").ok().as_deref() != Some(case) {
        let dir = std::env::temp_dir().join(format!("sql-log-budget-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("logging::large_budget_test::{name}"),
                "--nocapture",
                "--test-threads=1",
            ])
            .env("TICDC_SQL_LOG_BUDGET_CHILD", case)
            .env("TICDC_SQL_LOG_BUDGET_FILE", dir.join("query.log"))
            .output()
            .unwrap();
        print!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(
            output.status.success(),
            "SQL_LOG_CHILD {case}: {}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let path = std::env::var("TICDC_SQL_LOG_BUDGET_FILE").unwrap();
    init(Some(Path::new(&path)), LevelFilter::Debug).unwrap();
    let slow = case == "slow";
    let payload = if case == "utf8" {
        "界🙂".repeat(100_000)
    } else {
        "a".repeat(256 << 10)
    } + "SQL_LITERAL_END_MUST_NOT_BE_LOGGED";
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let query_bytes = runtime.block_on(async {
        let options = SqliteConnectOptions::new()
            .in_memory(true)
            .log_statements(LevelFilter::Debug)
            .log_slow_statements(
                LevelFilter::Warn,
                if slow {
                    Duration::ZERO
                } else {
                    Duration::from_secs(60)
                },
            );
        let mut down = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        let bytes;
        if case == "utf8" {
            let query = format!("SELECT '{payload}' AS value");
            bytes = query.len();
            let actual: String = sqlx::query_scalar(&query)
                .fetch_one(&mut down)
                .await
                .unwrap();
            assert_eq!(actual, payload);
        } else {
            sqlx::query("CREATE TABLE items(id INTEGER PRIMARY KEY,v BLOB)")
                .execute(&mut down)
                .await
                .unwrap();
            let query = format!(
                "INSERT INTO items (id,v) VALUES (1,{})",
                crate::codec::hex_literal(payload.as_bytes())
            );
            bytes = query.len();
            sqlx::query(&query).execute(&mut down).await.unwrap();
            let actual: Vec<u8> = sqlx::query_scalar("SELECT v FROM items WHERE id=1")
                .fetch_one(&mut down)
                .await
                .unwrap();
            assert_eq!(actual, payload.as_bytes());
        }
        down.close().await.unwrap();
        bytes
    });
    log::logger().flush();
    let text = fs::read_to_string(&path).unwrap();
    println!(
        "SQL_LOG_BUDGET {}",
        serde_json::json!({"case":case,"query_bytes":query_bytes,"log_bytes":text.len(),"payload_bytes":payload.len(),"driver_values_unchanged":true})
    );
    assert!(
        text.len() <= 16 << 10,
        "unbounded SQL log: {} bytes",
        text.len()
    );
    assert!(!text.contains("SQL_LITERAL_END_MUST_NOT_BE_LOGGED"));
    assert!(text.contains(&format!("statement_bytes={query_bytes}")));
    assert!(text.contains("statement_truncated=true"));
    assert!(text.contains("rows_affected=") && text.contains("elapsed_secs="));
    assert!(text.contains(if slow {
        " WARN sqlx::query:"
    } else {
        " DEBUG sqlx::query:"
    }));
    if slow {
        assert!(text.contains("slow_threshold=0ns"));
    }
}
#[test]
fn normal_sql_logs_bound_literal_previews_without_changing_driver_values() {
    exercise(
        "normal",
        "normal_sql_logs_bound_literal_previews_without_changing_driver_values",
    );
}
#[test]
fn slow_sql_logs_keep_latency_diagnostics_without_copying_full_literals() {
    exercise(
        "slow",
        "slow_sql_logs_keep_latency_diagnostics_without_copying_full_literals",
    );
}
#[test]
fn multibyte_sql_summaries_are_bounded_on_character_boundaries() {
    exercise(
        "utf8",
        "multibyte_sql_summaries_are_bounded_on_character_boundaries",
    );
}
