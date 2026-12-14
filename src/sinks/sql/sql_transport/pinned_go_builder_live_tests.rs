//! Compare real literal and prepared production transports with the original Go effects.
use super::pinned_go_builder_tests::command;
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use sqlx::{Connection, Executor, Row as _};

async fn snapshot(down: &mut MySqlConnection, sql: &str) -> Result<Vec<Vec<String>>> {
    let rows = sqlx::query(sql).fetch_all(down).await?;
    let mut result = Vec::new();
    for row in rows {
        let mut values = Vec::new();
        for index in 0..row.len() {
            values.push(match row.try_get::<Option<String>, _>(index)? {
                Some(value) => format!("X{value}"),
                None => "N".to_owned(),
            });
        }
        result.push(values);
    }
    result.sort();
    Ok(result)
}

fn seed_arguments(values: &[Value], indexes: &[Value]) -> Result<sqlx::mysql::MySqlArguments> {
    let mut arguments = sqlx::mysql::MySqlArguments::default();
    for index in indexes {
        let value = &values[index.as_u64().context("seed column index")? as usize];
        let raw = &value["value"];
        let result = if raw.is_null() {
            arguments.add(Option::<String>::None)
        } else {
            match value["type"].as_str().context("typed seed value")? {
                "int64" => arguments.add(raw.as_i64().context("signed seed value")?),
                "uint64" => arguments.add(raw.as_u64().context("unsigned seed value")?),
                "float32" => arguments.add(raw.as_f64().context("float seed value")? as f32),
                "float64" => arguments.add(raw.as_f64().context("double seed value")?),
                "string" => arguments.add(raw.as_str().context("text seed value")?.to_owned()),
                "[]uint8" => {
                    arguments.add(STANDARD.decode(raw.as_str().context("binary seed value")?)?)
                }
                kind => anyhow::bail!("unsupported original seed operand {kind}"),
            }
        };
        result.map_err(|error| anyhow::anyhow!("encoding original seed operand: {error}"))?;
    }
    Ok(arguments)
}

async fn reset(down: &mut MySqlConnection, plan: &Value) -> Result<()> {
    let schema = plan["target_schema"].as_str().context("target schema")?;
    let table = plan["target_table"].as_str().context("target table")?;
    down.execute(
        format!(
            "CREATE DATABASE IF NOT EXISTS {}",
            crate::codec::quote(schema)
        )
        .as_str(),
    )
    .await?;
    down.execute(
        format!(
            "DROP TABLE IF EXISTS {}.{}",
            crate::codec::quote(schema),
            crate::codec::quote(table)
        )
        .as_str(),
    )
    .await?;
    down.execute(plan["create_sql"].as_str().context("original CREATE")?)
        .await?;
    let indexes = plan["writable_column_indexes"]
        .as_array()
        .context("writable seed columns")?;
    for row in plan["seed_rows"]
        .as_array()
        .context("original and isolation rows")?
    {
        let arguments = seed_arguments(row.as_array().context("seed row")?, indexes)?;
        sqlx::query_with(
            plan["seed_sql"].as_str().context("seed statement")?,
            arguments,
        )
        .execute(&mut *down)
        .await?;
    }
    let actual = snapshot(down, plan["select_sql"].as_str().context("row snapshot")?).await?;
    ensure!(
        json!(actual) == plan["go_before"],
        "Go/Rust starting rows differ for {}:{}",
        plan["root"],
        plan["sequence"]
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable SQL_BUILDER_LIVE_TARGET and SQL_BUILDER_LIVE_PLAN"]
async fn original_sql_builders_match_go_effects_in_both_transports() -> Result<()> {
    let plan_path = std::env::var("SQL_BUILDER_LIVE_PLAN")?;
    let plan: Value = serde_json::from_slice(&std::fs::read(plan_path)?)?;
    ensure!(
        plan["completed"] == true,
        "Go execution reference is incomplete"
    );
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/original-sql-builder-cases.json"
    ))?;
    let cases = fixture["operations"]
        .as_array()
        .context("original operations")?;
    let plans = plan["cases"].as_array().context("Go execution cases")?;
    ensure!(
        cases.len() == 12 && plans.len() == 12,
        "incomplete original scope"
    );
    let mut down = crate::sql_sink::connect(&std::env::var("SQL_BUILDER_LIVE_TARGET")?).await?;
    down.execute("SET SESSION time_zone='+00:00'").await?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut down)
        .await?;
    let cluster: String = sqlx::query_scalar(
        "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
    )
    .fetch_one(&mut down)
    .await?;
    ensure!(
        plan["server_version"] == version && plan["cluster_id"] == cluster,
        "Go/Rust SQL backend differs"
    );
    let mut observations = Vec::new();
    for cached in [false, true] {
        for (case, expected) in cases.iter().zip(plans) {
            ensure!(
                case["root"] == expected["root"] && case["sequence"] == expected["sequence"],
                "case identity differs"
            );
            ensure!(
                case["sql"] == expected["go_sql"] && case["arguments"] == expected["go_arguments"],
                "original Go command changed"
            );
            reset(&mut down, expected).await?;
            let (_, cmd) = command(case);
            let affected = cmd
                .sequence(
                    &mut down,
                    cached,
                    std::time::Duration::from_secs(10),
                    None,
                    &mut Vec::new(),
                )
                .await?;
            ensure!(
                json!(affected) == expected["go_affected_rows"],
                "affected-row count differs for {}:{} cached={cached}",
                case["root"],
                case["sequence"]
            );
            let rows = snapshot(
                &mut down,
                expected["select_sql"].as_str().context("snapshot SQL")?,
            )
            .await?;
            ensure!(
                json!(rows) == expected["go_after"],
                "actual SQL results differ for {}:{} cached={cached}",
                case["root"],
                case["sequence"]
            );
            ensure!(
                rows.iter()
                    .any(|row| json!(row) == expected["isolation_row"]),
                "command changed an unrelated row"
            );
            observations.push(json!({"root":case["root"],"sequence":case["sequence"],"cached":cached,
                "before":expected["go_before"],"after":rows,"isolation_row":expected["isolation_row"],
                "go_affected_rows":expected["go_affected_rows"],"rust_affected_rows":affected}));
        }
    }
    // The additive driver option must preserve SQLx's own matched-row default.
    // The routed no-op UPDATE distinguishes matched rows from changed rows.
    let no_op_case = &cases[4];
    let no_op_plan = &plans[4];
    ensure!(
        no_op_case["root"] == "TestBuildDMLUsesRoutedTargetTable" && no_op_case["sequence"] == 3,
        "no-op UPDATE fixture differs"
    );
    ensure!(
        no_op_plan["go_affected_rows"] == 0,
        "Go no-op UPDATE changed rows"
    );
    let mut default_driver =
        MySqlConnection::connect(&std::env::var("SQL_BUILDER_LIVE_TARGET")?).await?;
    let mut driver_defaults = Vec::new();
    for cached in [false, true] {
        reset(&mut default_driver, no_op_plan).await?;
        let (_, command) = command(no_op_case);
        let affected = command
            .sequence(
                &mut default_driver,
                cached,
                std::time::Duration::from_secs(10),
                None,
                &mut Vec::new(),
            )
            .await?;
        ensure!(affected == 1, "SQLx's matched-row default changed");
        let rows = snapshot(
            &mut default_driver,
            no_op_plan["select_sql"].as_str().unwrap(),
        )
        .await?;
        ensure!(
            json!(rows) == no_op_plan["go_after"],
            "driver-default control changed rows"
        );
        driver_defaults.push(
            json!({"cached":cached,"default_sqlx_affected_rows":affected,
            "go_and_ticdc_affected_rows":0}),
        );
    }
    default_driver.close().await?;
    let case = &cases[10];
    let expected = &plans[10];
    ensure!(
        case["root"] == "TestBuildUpdate" && case["sequence"] == 1,
        "negative-control fixture differs"
    );
    let mut controls = Vec::new();
    reset(&mut down, expected).await?;
    let (table, mut cmd) = command(case);
    ensure!(
        cmd.literal.contains(&table.target_qualified()),
        "control target absent"
    );
    cmd.literal = cmd
        .literal
        .replace(&table.target_qualified(), "`sql_builder_missing`.`missing`");
    let error = cmd
        .sequence(
            &mut down,
            false,
            std::time::Duration::from_secs(10),
            None,
            &mut Vec::new(),
        )
        .await
        .unwrap_err();
    let rows = snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
    ensure!(
        json!(rows) == expected["go_before"],
        "rejected target changed source table"
    );
    controls.push(json!({"name":"wrong_target","rejected":true,"error":format!("{error:#}")}));
    reset(&mut down, expected).await?;
    let (_, mut cmd) = command(case);
    ensure!(
        matches!(cmd.args.last(), Some(Arg::Signed(1))),
        "control predicate differs"
    );
    *cmd.args.last_mut().unwrap() = Arg::Signed(9999);
    cmd.sequence(
        &mut down,
        true,
        std::time::Duration::from_secs(10),
        None,
        &mut Vec::new(),
    )
    .await?;
    let rows = snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
    ensure!(
        json!(rows) != expected["go_after"] && json!(rows) == expected["go_before"],
        "wrong predicate escaped row comparison"
    );
    controls.push(json!({"name":"wrong_prepared_predicate","mismatch_detected":true}));
    reset(&mut down, expected).await?;
    let (_, mut cmd) = command(case);
    ensure!(
        cmd.literal.matches("X'7465737432'").count() == 1,
        "control updated value differs"
    );
    cmd.literal = cmd.literal.replace("X'7465737432'", "X'77726f6e67'");
    cmd.sequence(
        &mut down,
        false,
        std::time::Duration::from_secs(10),
        None,
        &mut Vec::new(),
    )
    .await?;
    let rows = snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
    ensure!(
        json!(rows) != expected["go_after"],
        "wrong literal value escaped row comparison"
    );
    controls.push(json!({"name":"wrong_literal_value","mismatch_detected":true}));
    down.close().await?;
    println!(
        "SQL_BUILDER_LIVE {}",
        json!({"completed":true,"server_version":version,"cluster_id":cluster,
        "observations":observations,"negative_controls":controls,"driver_found_rows_defaults":driver_defaults,
        "all_affected_row_counts_match_go":true,"actual_production_sequence_executed":true,
        "direct_prepared_connection":true,"original_case_credit":0,"full_goal_complete":false})
    );
    Ok(())
}
