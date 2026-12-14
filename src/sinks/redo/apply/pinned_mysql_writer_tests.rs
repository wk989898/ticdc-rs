//! Original sink inputs through the native redo DDL executor and real routing.
use super::*;
use serde_json::json;
use sqlx::Row;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}
fn rules() -> crate::table_route::Spec {
    crate::table_route::Spec::from_replica(&json!({"case_sensitive":true,"sink":{"dispatchers":[{"matcher":["source_db.*"],"target-schema":"target_db","target-table":"{table}_routed"}]}})).unwrap()
}
fn calls(native: &Value) -> Vec<&Value> {
    native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| {
            row["root"] == "TestMysqlWriterExecDDLUsesRoutedSchemaName"
                && row["kind"] == "operation_Writer.execDDL"
        })
        .collect()
}
fn event(call: &Value) -> &Value {
    &call["data"]["arguments"]["items"][1]["value"]
}

#[test]
fn original_routed_schema_and_table_queries_keep_native_targets() {
    let native = fixture();
    let calls = calls(&native);
    assert_eq!(calls.len(), 2);
    let router = rules().compile().unwrap();
    // These are the two source SQL literals in the pinned original Go test.
    for (call, source) in calls.iter().zip([
        "CREATE DATABASE `source_db`",
        "CREATE TABLE `source_db`.`source_table` (`id` INT PRIMARY KEY)",
    ]) {
        let value = event(call);
        let input = &value["event"];
        let target = router
            .route(
                input["schema_name"].as_str().unwrap(),
                input["table_name"].as_str().unwrap(),
            )
            .unwrap();
        assert_eq!(target.schema, value["target_schema"].as_str().unwrap());
        assert_eq!(target.table, value["target_table"].as_str().unwrap());
        assert_eq!(
            router
                .rewrite_ddl(
                    source,
                    input["schema_name"].as_str().unwrap(),
                    input["type"].as_u64().unwrap()
                )
                .unwrap(),
            input["query"].as_str().unwrap()
        );
    }
}

/// The Go sink input already contains its routed query and target getters.
/// Preserve optional source metadata when present; do not synthesize missing metadata.
/// The native redo executor is also the production raw-DDL replay path.
pub(crate) async fn execute_mysql_writer_native_event(
    down: &mut MySqlConnection,
    value: &Value,
    id: &str,
) -> Result<()> {
    let input = &value["event"];
    let mut ext = Extension::default();
    let mut table_id = 0;
    if !value["table_info"].is_null() {
        let info = &value["table_info"]["table_info"];
        let mut table = Table::from_value(
            info,
            input["schema_name"].as_str().unwrap(),
            input["table_name"].as_str().unwrap(),
        )?;
        table_id = table.id;
        table.set_target(crate::table_route::Name::new(
            value["target_schema"].as_str().unwrap(),
            value["target_table"].as_str().unwrap(),
        ))?;
        ext.after.push(serde_json::from_str(&table.fingerprint)?);
    }
    let record = Record::ddl(
        value["target_schema"].as_str().unwrap(),
        value["target_table"].as_str().unwrap(),
        table_id,
        input["finished_ts"].as_u64().unwrap(),
        input["type"].as_u64().unwrap(),
        input["query"].as_str().unwrap(),
        ext,
    )?;
    let record = Record::decode(&record.encode()?)?;
    assert_eq!(
        record
            .value
            .get("ddl")
            .get("table-name")
            .get("db-name")
            .text()?,
        value["target_schema"].as_str().unwrap()
    );
    execute_ddl(down, id, 0, &record, false).await
}
fn wire(path: &std::path::Path) -> Result<Vec<Value>> {
    std::fs::read(path)?
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| Ok(serde_json::from_slice(line)?))
        .collect()
}

#[tokio::test]
#[ignore = "requires owned MYSQL_WRITER_DDL_TARGET and WIRE"]
async fn original_routed_ddl_selects_actual_target_database_and_creates_only_target_objects(
) -> Result<()> {
    let uri = std::env::var("MYSQL_WRITER_DDL_TARGET")?;
    let trace = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_DDL_WIRE")?);
    let mut down = crate::sql_sink::connect(&uri).await?;
    crate::worker::metadata(&mut down).await?;
    down.execute("DROP DATABASE IF EXISTS target_db").await?;
    let absent: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='source_db'",
    )
    .fetch_one(&mut down)
    .await?;
    assert_eq!(absent, 0);
    let native = fixture();
    let calls = calls(&native);
    assert_eq!(calls.len(), 2);
    let mut observations = Vec::new();
    for call in calls {
        let value = event(call);
        let input = &value["event"];
        let first = wire(&trace)?.len();
        execute_mysql_writer_native_event(&mut down, value, &uuid::Uuid::new_v4().to_string())
            .await?;
        let selected: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&mut down)
            .await?;
        let commands = wire(&trace)?
            .into_iter()
            .skip(first)
            .filter(|row| row["kind"] == "request" && row["command"] == 3)
            .map(|row| row["sql"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        let query = input["query"].as_str().unwrap();
        // Production may add its provenance comment; compare the executable SQL.
        let executable = commands
            .iter()
            .map(|sql| {
                sql.strip_prefix("/*")
                    .and_then(|body| body.split_once("*/"))
                    .map_or(sql.as_str(), |(_, body)| body.trim_start())
            })
            .collect::<Vec<_>>();
        assert_eq!(executable.iter().filter(|sql| **sql == query).count(), 1);
        let use_target = commands
            .iter()
            .filter(|sql| sql.as_str() == "USE `target_db`")
            .count();
        if input["type"] == 3 {
            assert_eq!(selected.as_deref(), Some("target_db"));
            assert_eq!(use_target, 1);
            let columns = sqlx::query("SHOW COLUMNS FROM target_db.source_table_routed")
                .fetch_all(&mut down)
                .await?;
            assert_eq!(columns.len(), 1);
            assert_eq!(columns[0].try_get::<String, _>("Field")?, "id");
            assert_eq!(
                String::from_utf8(columns[0].try_get::<Vec<u8>, _>("Key")?)?,
                "PRI"
            );
        } else {
            assert_eq!(use_target, 0);
        }
        let source_objects: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='source_db'",
        )
        .fetch_one(&mut down)
        .await?;
        assert_eq!(source_objects, 0);
        observations.push(json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],"query":query,"target_schema":value["target_schema"],"target_table":value["target_table"],"selected_database":selected,"use_target":use_target,"source_objects":source_objects,"commands":commands,"source_metadata_present":!value["table_info"].is_null()}));
    }
    println!(
        "MYSQL_WRITER_NATIVE_ROUTED_DDL {}",
        json!({"completed":true,"observations":observations,"missing_metadata_not_invented":true,"real_target_objects_verified":true})
    );
    Ok(())
}
