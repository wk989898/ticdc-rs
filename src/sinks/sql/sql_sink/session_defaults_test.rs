use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use sqlx::{Connection, Executor, MySqlConnection, Row};

const SCHEMA: &str = "sql_session_defaults_live";

async fn variable(connection: &mut MySqlConnection, name: &str) -> Result<Option<String>> {
    let query = format!("SHOW SESSION VARIABLES LIKE '{name}'");
    connection
        .fetch_optional(query.as_str())
        .await?
        .map(|row| row.try_get(1))
        .transpose()
        .map_err(Into::into)
}

async fn exercise(connection: &mut MySqlConnection, index: i64, tidb: bool) -> Result<Value> {
    let identity = connection.fetch_one("SELECT CONNECTION_ID()").await?;
    let id: u64 = identity.try_get(0)?;
    let foreign_keys = variable(connection, "foreign_key_checks").await?;
    ensure!(matches!(foreign_keys.as_deref(), Some("OFF" | "0")));
    let insert = format!("INSERT INTO {SCHEMA}.child VALUES({index},99)");
    connection.execute(insert.as_str()).await?;
    let auto_random = variable(connection, "allow_auto_random_explicit_insert").await?;
    let placement = variable(connection, "tidb_placement_mode").await?;
    if tidb {
        ensure!(matches!(auto_random.as_deref(), Some("ON" | "1")));
        ensure!(placement
            .as_deref()
            .is_some_and(|value| value.eq_ignore_ascii_case("ignore")));
        let insert = format!("INSERT INTO {SCHEMA}.auto_ids VALUES({index},{index})");
        connection.execute(insert.as_str()).await?;
        let ddl = format!("CREATE TABLE {SCHEMA}.policy_{index}(id INT PRIMARY KEY) PLACEMENT POLICY=codex_missing_policy");
        connection.execute(ddl.as_str()).await?;
    } else {
        ensure!(auto_random.is_none() && placement.is_none());
    }
    Ok(
        json!({"index":index,"connection_id":id,"foreign_key_checks":foreign_keys,
        "allow_auto_random_explicit_insert":auto_random,"tidb_placement_mode":placement}),
    )
}

#[tokio::test]
#[ignore = "requires disposable SQL_SESSION_DEFAULTS_LIVE_TARGET (TiDB or MySQL)"]
async fn native_connections_disable_foreign_keys_allow_auto_random_and_ignore_placement(
) -> Result<()> {
    let target = std::env::var("SQL_SESSION_DEFAULTS_LIVE_TARGET")?;
    let mut control = MySqlConnection::connect(&super::driver_uri(&target)?).await?;
    control.enable_parameter_interpolation(true);
    let row = control.fetch_one("SELECT VERSION()").await?;
    let version: String = row.try_get(0)?;
    let tidb = version.contains("TiDB");
    ensure!(
        tidb || version.starts_with("8.0."),
        "unexpected private SQL backend"
    );
    for query in [
        format!("DROP DATABASE IF EXISTS {SCHEMA}"),
        format!("CREATE DATABASE {SCHEMA}"),
        format!("CREATE TABLE {SCHEMA}.parent(id BIGINT PRIMARY KEY)"),
        format!("CREATE TABLE {SCHEMA}.child(id BIGINT PRIMARY KEY,parent_id BIGINT,FOREIGN KEY(parent_id) REFERENCES {SCHEMA}.parent(id))"),
    ] {
        control.execute(query.as_str()).await?;
    }
    control.execute("SET SESSION foreign_key_checks=1").await?;
    let rejected = control
        .execute(format!("INSERT INTO {SCHEMA}.child VALUES(-1,99)").as_str())
        .await
        .expect_err("foreign-key negative control accepted an orphan");
    ensure!(
        rejected
            .as_database_error()
            .and_then(|error| error.code())
            .as_deref()
            == Some("23000"),
        "foreign-key control did not return a constraint violation"
    );
    let mut negatives = vec![json!({"name":"foreign_key","error":rejected.to_string()})];
    if tidb {
        control.execute(format!("CREATE TABLE {SCHEMA}.auto_ids(id BIGINT PRIMARY KEY AUTO_RANDOM,marker BIGINT)").as_str()).await?;
        control
            .execute("SET SESSION allow_auto_random_explicit_insert=0")
            .await?;
        let rejected = control
            .execute(format!("INSERT INTO {SCHEMA}.auto_ids VALUES(99,0)").as_str())
            .await
            .expect_err("AUTO_RANDOM negative control accepted an explicit id");
        let error = rejected
            .as_database_error()
            .context("AUTO_RANDOM control did not reach database")?;
        ensure!(error.message().to_ascii_lowercase().contains("auto_random"));
        negatives.push(json!({"name":"auto_random","error":error.message()}));
        control
            .execute("SET SESSION tidb_placement_mode='strict'")
            .await?;
        let rejected = control.execute(format!("CREATE TABLE {SCHEMA}.policy_negative(id INT PRIMARY KEY) PLACEMENT POLICY=codex_missing_policy").as_str()).await
            .expect_err("placement negative control accepted an unknown policy");
        let error = rejected
            .as_database_error()
            .context("placement control did not reach database")?;
        ensure!(error.message().to_ascii_lowercase().contains("policy"));
        negatives.push(json!({"name":"placement","error":error.message()}));
    }
    let mut observations = Vec::new();
    let mut sink = super::connect(&target).await?;
    observations.push(exercise(&mut sink, 1, tidb).await?);
    sink.close().await?;
    let mut witness = super::connect_witness(&target).await?;
    observations.push(exercise(&mut witness, 2, tidb).await?);
    witness.close().await?;
    let pool = crate::sql_session::registry_pool(&target, "session-defaults-live", None).await?;
    let mut registry = pool.acquire().await?;
    observations.push(exercise(&mut registry, 3, tidb).await?);
    registry.detach().close().await?;
    let mut replacement = pool.acquire().await?;
    observations.push(exercise(&mut replacement, 4, tidb).await?);
    drop(replacement);
    pool.close().await;
    let identities: std::collections::HashSet<_> = observations
        .iter()
        .map(|row| row["connection_id"].as_u64().unwrap())
        .collect();
    ensure!(
        identities.len() == 4,
        "registry did not replace the physical connection"
    );
    let rows = control
        .fetch_all(format!("SELECT id,parent_id FROM {SCHEMA}.child ORDER BY id").as_str())
        .await?;
    let actual: Vec<(i64, i64)> = rows
        .iter()
        .map(|row| Ok((row.try_get(0)?, row.try_get(1)?)))
        .collect::<sqlx::Result<_>>()?;
    ensure!(actual == vec![(1, 99), (2, 99), (3, 99), (4, 99)]);
    let mut auto_rows = Vec::new();
    if tidb {
        for row in control
            .fetch_all(format!("SELECT id,marker FROM {SCHEMA}.auto_ids ORDER BY id").as_str())
            .await?
        {
            auto_rows.push((row.try_get::<i64, _>(0)?, row.try_get::<i64, _>(1)?));
        }
        ensure!(auto_rows == vec![(1, 1), (2, 2), (3, 3), (4, 4)]);
    }
    println!(
        "SQL_SESSION_DEFAULTS_LIVE {}",
        json!({"completed":true,"server_version":version,
        "tidb":tidb,"observations":observations,"child_rows":actual,"auto_random_rows":auto_rows,
        "negative_controls":negatives,"full_goal_complete":false})
    );
    control.close().await?;
    Ok(())
}
