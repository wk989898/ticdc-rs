//! Exercise native writer inputs through the production DDL constructor.
use super::*;
use serde_json::json;
use sqlparser::ast::{AlterTableOperation, TableConstraint};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/mysql-writer-original-native.json"
    ))
    .unwrap()
}

fn index_job(row: &Value) -> (Value, Value, Value) {
    let args = &row["data"]["arguments"]["items"];
    let query = args[0]["value"].as_str().unwrap();
    let after = args[1]["value"]["table_info"].clone();
    let ids = args[2]["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|id| id["value"].as_i64().unwrap())
        .collect::<Vec<_>>();
    let mut before = after.clone();
    before["index_info"]
        .as_array_mut()
        .unwrap()
        .retain(|index| !ids.contains(&index["id"].as_i64().unwrap()));
    let statement = crate::sql_timestamp::parse(query).unwrap();
    let sqlparser::ast::Statement::AlterTable(alter) = statement else {
        panic!("native index input is not ALTER TABLE");
    };
    // The Go helper captures post metadata and index IDs, rather than its job.
    // This adapter constructs a valid pre-schema and job frame for the Rust
    // constructor; the SQL and all post-column/index definitions stay native.
    let mut jobs = Vec::new();
    for operation in alter.operations {
        let kind = match operation {
            AlterTableOperation::AddConstraint { constraint, .. } => {
                if matches!(constraint, TableConstraint::PrimaryKey(_)) {
                    before["index_info"]
                        .as_array_mut()
                        .unwrap()
                        .retain(|index| index["is_primary"] != true);
                    before["pk_is_handle"] = json!(false);
                    for column in before["cols"].as_array_mut().unwrap() {
                        let flag = column["type"]["Flag"].as_u64().unwrap();
                        column["type"]["Flag"] = json!(flag & !2);
                    }
                    32
                } else {
                    7
                }
            }
            AlterTableOperation::AddColumn { column_def, .. } => {
                before["cols"].as_array_mut().unwrap().retain(|column| {
                    column["name"]["O"].as_str().unwrap() != column_def.name.value
                });
                5
            }
            AlterTableOperation::DropIndex { name } => {
                // Supply a disposable existing secondary index for DROP. Its
                // historical column is outside the captured helper inputs.
                let mut index = after["index_info"].as_array().unwrap()[0].clone();
                index["id"] = json!(1_000_000);
                index["idx_name"] = json!({"O":name.value,"L":name.value.to_lowercase()});
                index["is_primary"] = json!(false);
                index["is_unique"] = json!(false);
                before["index_info"].as_array_mut().unwrap().push(index);
                8
            }
            other => panic!("unexpected native operation: {other}"),
        };
        jobs.push(json!({"type":kind}));
    }
    let kind = if jobs.len() == 1 { 7 } else { 61 };
    let job = json!({"type":kind,"query":query,"schema_name":"test",
        "table_id":after["id"],"binlog":{"TableInfo":after},
        "multi_schema_info":{"sub_jobs":jobs}});
    (before, after, job)
}

#[test]
fn native_anonymous_index_sql_is_used_by_the_full_ddl_job_constructor() {
    let native = fixture();
    let mut changed = 0;
    let mut source = 0;
    for row in native["records"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
    {
        let (before, after, job) = index_job(row);
        let name = after["name"]["O"].as_str().unwrap();
        let mut table = Table::from_value_mode(&before, "test", name, true).unwrap();
        table
            .set_target(crate::table_route::Name::new("old_target", "old_table"))
            .unwrap();
        let native_source = Ddl::from_source_job(job.clone(), 100, &table).unwrap();
        assert_eq!(native_source.query, job["query"].as_str().unwrap());
        source += 1;
        if row["data"]["returns"]["items"][1]["value"] != true {
            continue;
        }
        let ddl = Ddl::from_job(job, 100, &table).unwrap();
        let expected = row["data"]["returns"]["items"][0]["value"]
            .as_str()
            .unwrap();
        assert_eq!(ddl.query, expected, "{}", row["test"]);
        assert_eq!(ddl.table.id, after["id"].as_i64().unwrap());
        assert_eq!(ddl.table.target_db(), "test");
        assert_eq!(ddl.table.target_name(), name);
        changed += 1;
    }
    assert_eq!(changed, 22);
    assert_eq!(source, 25);
}

#[test]
fn native_current_timestamp_defaults_match_the_go_writer_session_value() {
    let native = fixture();
    let mut count = 0;
    for row in native["records"].as_array().unwrap().iter().filter(|row| {
        row["kind"] == "operation_Writer.execDDL"
            && row["root"].as_str().unwrap().starts_with("TestExecDDL_")
            && row["root"].as_str().unwrap().contains("Timestamp")
    }) {
        let event = &row["data"]["arguments"]["items"][1]["value"];
        let raw = &event["event"];
        let table = Table::from_value_mode(
            &event["table_info"]["table_info"],
            raw["schema_name"].as_str().unwrap(),
            raw["table_name"].as_str().unwrap(),
            true,
        )
        .unwrap();
        let ddl = Ddl {
            ts: raw["finished_ts"].as_u64().unwrap(),
            job: json!({"type":raw["type"],"_ticdc_rs_ddl_timezone":"UTC"}),
            target_job: None,
            table,
            query: raw["query"].as_str().unwrap().to_owned(),
            sql_mode: 0,
            renamed_from: None,
        };
        let expected = native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|record| {
                record["root"] == row["root"]
                    && record["kind"] == "sqlmock_driver_begin"
                    && record["data"]["operation"] == "ExecContext"
            })
            .filter_map(|record| record["data"]["arguments"]["items"][1]["value"].as_str())
            .find_map(|query| {
                query
                    .strip_prefix("SET TIMESTAMP = ")
                    .filter(|v| *v != "DEFAULT")
            });
        assert_eq!(
            crate::sql_timestamp::origin(&ddl, chrono_tz::UTC).as_deref(),
            expected
        );
        assert_eq!(
            expected.is_some(),
            row["root"].as_str().unwrap().contains("UsesOrigin")
        );
        count += 1;
    }
    assert_eq!(count, 2);
}

fn secondary_names(info: &Value) -> Vec<String> {
    let mut names = info["index_info"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|index| index["is_primary"] != true)
        .map(|index| index["idx_name"]["O"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    names.sort();
    names
}

async fn actual_secondary_names(down: &mut MySqlConnection, table: &str) -> Result<Vec<String>> {
    let names: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(INDEX_NAME AS BINARY) FROM information_schema.statistics \
         WHERE TABLE_SCHEMA='test' AND TABLE_NAME=? AND INDEX_NAME<>'PRIMARY' \
         ORDER BY 1",
    )
    .bind(table)
    .fetch_all(down)
    .await?;
    Ok(names
        .into_iter()
        .map(String::from_utf8)
        .collect::<std::result::Result<_, _>>()?)
}

fn native_wire_commands(path: &std::path::Path, skip: usize) -> Result<Vec<String>> {
    let rows = std::fs::read(path)?;
    rows.split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .skip(skip)
        .map(serde_json::from_slice::<Value>)
        .filter_map(|row| match row {
            Ok(row) if row["kind"] == "request" && row["command"] == 3 => {
                let sql = row["sql"].as_str().unwrap();
                Some(Ok(sql
                    .strip_prefix("/*")
                    .and_then(|body| body.split_once("*/"))
                    .map_or(sql, |(_, body)| body.trim_start())
                    .to_owned()))
            }
            Ok(_) => None,
            Err(error) => Some(Err(error.into())),
        })
        .collect()
}

#[tokio::test]
#[ignore = "requires owned MYSQL_WRITER_INDEX_TARGET and WIRE"]
async fn original_index_and_timestamp_ddl_execute_native_sql_and_preserve_like_names() -> Result<()>
{
    let uri = std::env::var("MYSQL_WRITER_INDEX_TARGET")?;
    let wire = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_INDEX_WIRE")?);
    let native = fixture();
    let records = native["records"].as_array().unwrap();
    let resume_first = std::env::var("MYSQL_WRITER_INDEX_RESUME_FIRST").as_deref() == Ok("1");
    let mut down = crate::sql_sink::connect(&uri).await?;
    down.execute("CREATE DATABASE IF NOT EXISTS test").await?;
    down.execute("USE test").await?;
    let mut indexes = Vec::new();
    for (position, call) in records
        .iter()
        .filter(|row| {
            row["kind"] == "operation_restoreAnonymousIndexToNamedIndex"
                && row["data"]["returns"]["items"][1]["value"] == true
        })
        .enumerate()
    {
        let (before, after, job) = index_job(call);
        let name = after["name"]["O"].as_str().unwrap();
        let table = Table::from_value_mode(&before, "test", name, true)?;
        let ddl = Ddl::from_job(job, 100, &table)?;
        let query = call["data"]["returns"]["items"][0]["value"]
            .as_str()
            .unwrap();
        assert_eq!(ddl.query, query);
        let resumed = position == 0 && resume_first;
        if resumed {
            // The predecessor completed this DDL and its full schema check.
            // Re-read the retained database; do not submit that event twice.
            validate(&mut down, &ddl.table).await?;
        } else {
            down.execute(format!("DROP TABLE IF EXISTS {}", table.qualified).as_str())
                .await?;
            down.execute(table.create_sql(0)?.as_str()).await?;
            ddl.execute(&mut down, "native-index", false).await?;
        }
        let names = actual_secondary_names(&mut down, name).await?;
        assert_eq!(names, secondary_names(&after));
        let observation = json!({"root":call["root"],"test":call["test"],"site":call["site"],
            "sequence":call["sequence"],"query":ddl.query,"secondary_names":names,
            "resumed_from_retained_postcondition":resumed});
        if resumed {
            println!("MYSQL_WRITER_NATIVE_INDEX_RESUMED_FIRST {observation}");
        }
        indexes.push(observation);
    }
    assert_eq!(indexes.len(), 22);
    // Both metadata objects are the unchanged native arguments to the original
    // final assertions, after the original nine-call index sequence.
    let metadata = |site: &str| -> &Value {
        &records
            .iter()
            .find(|row| {
                row["root"] == "TestCreateTableLikeKeepsAnonymousIndexNamesAfterDDLWaitCases"
                    && row["kind"] == "assertion"
                    && row["site"] == site
            })
            .unwrap()["data"]["arguments"]["items"][0]["value"]["table_info"]
    };
    let source_info = metadata("mysql_writer_ddl_index_rewrite_test.go:506:10");
    let like_info = metadata("mysql_writer_ddl_index_rewrite_test.go:507:10");
    let source = Table::from_value(source_info, "test", "t_anon_idx")?;
    down.execute("DROP TABLE IF EXISTS test.t_anon_idx_like")
        .await?;
    // The preceding loop also executes another root after this table's final
    // operation; validate the retained source independently before CREATE LIKE.
    let source_names = actual_secondary_names(&mut down, "t_anon_idx").await?;
    assert_eq!(source_names, secondary_names(source_info));
    let query = "create table t_anon_idx_like like t_anon_idx";
    let job =
        json!({"type":3,"query":query,"schema_name":"test", "binlog":{"TableInfo":like_info}});
    let ddl = Ddl::from_source_job(job, 101, &Table::absent("test", "t_anon_idx_like"))?;
    ddl.execute(&mut down, "native-like", false).await?;
    let like_names = actual_secondary_names(&mut down, "t_anon_idx_like").await?;
    assert_eq!(like_names, secondary_names(like_info));
    assert_eq!(like_names, source_names);
    assert_eq!(source.id, source_info["id"].as_i64().unwrap());
    let mut timestamps = Vec::new();
    for call in records.iter().filter(|row| {
        row["kind"] == "operation_Writer.execDDL"
            && row["root"].as_str().unwrap().contains("Timestamp")
    }) {
        let value = &call["data"]["arguments"]["items"][1]["value"];
        let event = &value["event"];
        down.execute("DROP TABLE IF EXISTS test.t").await?;
        down.execute("create table test.t (id int primary key)")
            .await?;
        down.execute("INSERT INTO test.t VALUES (1)").await?;
        let table = Table::from_value(&value["table_info"]["table_info"], "test", "t")?;
        let ddl = Ddl {
            ts: event["finished_ts"].as_u64().unwrap(),
            job: json!({"type":event["type"],"_ticdc_rs_ddl_timezone":"UTC"}),
            target_job: None,
            table,
            query: event["query"].as_str().unwrap().to_owned(),
            sql_mode: 0,
            renamed_from: None,
        };
        let start = std::fs::read(&wire)?
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count();
        ddl.execute(&mut down, "native-timestamp", false).await?;
        let commands = native_wire_commands(&wire, start)?;
        let expected = records
            .iter()
            .filter(|row| {
                row["root"] == call["root"]
                    && row["kind"] == "sqlmock_driver_begin"
                    && row["data"]["operation"] == "ExecContext"
            })
            .filter_map(|row| row["data"]["arguments"]["items"][1]["value"].as_str())
            .filter(|sql| sql.starts_with("SET TIMESTAMP") || *sql == ddl.query)
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let actual = commands
            .iter()
            .filter(|sql| sql.starts_with("SET TIMESTAMP") || **sql == ddl.query)
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let current = call["root"].as_str().unwrap().contains("UsesOrigin");
        let row_value: Vec<u8> = sqlx::query_scalar(if current {
            "SELECT CAST(updatetime AS BINARY) FROM test.t WHERE id=1"
        } else {
            "SELECT CAST(age AS BINARY) FROM test.t WHERE id=1"
        })
        .fetch_one(&mut down)
        .await?;
        let row_value = String::from_utf8(row_value)?;
        let expected_value = if current {
            "2024-07-03 09:46:40.123456"
        } else {
            "1"
        };
        assert_eq!(row_value, expected_value);
        timestamps.push(
            json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],
            "commands":actual,"existing_row_value":row_value,"source_input_unchanged":true}),
        );
    }
    assert_eq!(timestamps.len(), 2);
    println!(
        "MYSQL_WRITER_NATIVE_INDEX_SESSION {}",
        json!({"completed":true,
        "indexes":indexes,"timestamps":timestamps,"source_secondary_names":source_names,
        "like_secondary_names":like_names,"create_like_query":query,
        "source_inputs_are_native_metadata_not_KV":true})
    );
    Ok(())
}
