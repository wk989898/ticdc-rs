//! Compare production predicate selection and KV decoding with the actual pinned Go builders.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/generated-sql-builder-go-cases.json"
    ))
    .unwrap()
}

fn table(case: &Value) -> Table {
    let mut table = Table::from_value_mode(
        &case["table_info"],
        "test",
        case["source_table"].as_str().unwrap(),
        true,
    )
    .unwrap();
    table
        .set_target(crate::table_route::Name::new(
            case["target_schema"].as_str().unwrap(),
            case["target_table"].as_str().unwrap(),
        ))
        .unwrap();
    table
}

fn row_values(value: &Value) -> Vec<String> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            if value.is_null() {
                "NULL".into()
            } else {
                value.as_i64().unwrap().to_string()
            }
        })
        .collect()
}

fn preimage(table: &Table, name: &str) -> (Vec<u8>, Vec<u8>) {
    // These are actual TiDB KV fixtures. Only the physical table ID is remapped.
    let source: Value =
        serde_json::from_str(include_str!("../../../../tests/fixtures/generated-tables.json")).unwrap();
    let kind = if matches!(name, "virtual_key" | "mixed_handle") {
        "generated_virtual_key"
    } else {
        "generated_key"
    };
    let fixture = source["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == kind)
        .unwrap();
    let sample = &fixture["rows"][0];
    let encoded = sample["key"].as_str().unwrap();
    let mut key = encoded
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    key[1..9].copy_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
    let row = match name {
        // V2 header: no non-NULL columns, two NULL column IDs (v=1, g=2).
        "keyless_null" => vec![0x80, 0, 0, 0, 2, 0, 1, 2],
        "zero_columns" => vec![0x80, 0, 0, 0, 0, 0],
        _ => STANDARD.decode(sample["row"].as_str().unwrap()).unwrap(),
    };
    (key, row)
}

fn arguments(command: &Command) -> Value {
    json!(command
        .args
        .iter()
        .map(|arg| match arg {
            Arg::Null => json!({"type":"<nil>","value":null}),
            Arg::Signed(value) => json!({"type":"int64","value":value}),
            _ => panic!("integer witness selected a different argument type"),
        })
        .collect::<Vec<_>>())
}

#[test]
fn generated_sql_predicates_match_actual_go_builders_and_kv_preimages() {
    let fixture = fixture();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 28);
    let mut observed = Vec::new();
    for case in cases {
        let table = table(case);
        let kind = match case["kind"].as_str().unwrap() {
            "insert" => Kind::Insert,
            "delete" => Kind::Delete,
            "update" => Kind::Update,
            _ => unreachable!(),
        };
        let values = row_values(&case["current"]);
        let (key, raw) = preimage(&table, case["name"].as_str().unwrap());
        let keys = if kind == Kind::Insert {
            Vec::new()
        } else {
            table.dml_key_values(&key, &raw).unwrap()
        };
        let command = Command::single(
            &table,
            &values,
            &keys,
            kind,
            case["safe_mode"].as_bool().unwrap(),
            true,
        )
        .unwrap();
        assert_eq!(command.template, case["sql"].as_str().unwrap(), "{case}");
        assert_eq!(arguments(&command), case["arguments"], "{case}");
        assert_eq!(
            command.is_empty(),
            case["command_empty"].as_bool().unwrap(),
            "{case}"
        );
        assert_eq!(command.template.matches('?').count(), command.args.len());
        observed.push(
            json!({"name":case["name"],"kind":case["kind"],"safe_mode":case["safe_mode"],
            "go_sql":case["sql"],"rust_sql":command.template,
            "go_arguments":case["arguments"],"rust_arguments":arguments(&command),
            "go_empty":case["command_empty"],"rust_empty":command.is_empty()}),
        );
    }
    let null_delete = observed
        .iter()
        .find(|row| row["name"] == "keyless_null" && row["kind"] == "delete")
        .unwrap();
    assert_eq!(null_delete["rust_empty"], false);
    assert_eq!(null_delete["rust_arguments"], json!([]));
    println!(
        "GENERATED_SQL_DIFFERENTIAL {}",
        json!({"completed":true,"observations":observed})
    );
}

#[test]
fn virtual_snapshot_identity_stays_separate_from_native_dml_predicates() {
    let fixture = fixture();
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == "virtual_key" && case["kind"] == "delete")
        .unwrap();
    let table = table(case);
    assert!(table.virtual_key() && table.needs_old_value());
    assert_eq!(table.key_names(), "`g`");
    let previous = row_values(&case["previous"]);
    assert_eq!(table.key_literals(&previous).unwrap(), ["20"]);
    assert_eq!(
        table
            .cursor(&table.cursor_text(&previous).unwrap())
            .unwrap(),
        ["20"]
    );
    let (key, raw) = preimage(&table, "virtual_key");
    assert_eq!(table.dml_key_values(&key, &raw).unwrap(), ["10"]);
    assert_eq!(table.dml_key_columns(), [0]);
}

#[tokio::test]
#[ignore = "requires SQL_PREDICATE_TEST_SOCKET pointing to an isolated MySQL"]
async fn exact_row_predicates_preserve_bystanders() -> Result<()> {
    use sqlx::{Connection, Executor};
    use std::time::Duration;

    let options = sqlx::mysql::MySqlConnectOptions::new()
        .username("root")
        .socket(std::env::var("SQL_PREDICATE_TEST_SOCKET")?);
    let mut down = MySqlConnection::connect_with(&options).await?;
    let fixture = fixture();
    let case = fixture["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "mixed_handle")
        .unwrap();
    let mut raw = case["table_info"].clone();
    let mut col = raw["cols"][0].clone();
    col["name"] = json!({"O":"b","L":"b"});
    col["id"] = json!(3);
    col["offset"] = json!(2);
    raw["cols"].as_array_mut().unwrap().push(col);
    raw["cols"][1]["generated_expr_string"] = json!("b + 10");
    raw["cols"][1]["dependences"] = json!({"b":{}});
    let db = format!("predicate_{}", uuid::Uuid::new_v4().simple());
    down.execute(format!("CREATE DATABASE `{db}`").as_str())
        .await?;
    let result = async {
        let mixed = Table::from_value(&raw, &db, "mixed")?;
        let mut key = mixed.prefix.clone();
        key.extend_from_slice(&(1u64 << 63).to_be_bytes());
        let before = [0x80,0,2,0,0,0,1,3,1,0,2,0,7,2];
        let old = mixed.dml_key_values(&key, &before)?;
        assert_eq!(old, ["7", "2"]);
        down.execute(format!("CREATE TABLE {}(v INT NOT NULL,g INT AS (b+10) VIRTUAL NOT NULL,b INT NOT NULL,UNIQUE KEY(g,v))", mixed.qualified).as_str()).await?;
        raw["cols"].as_array_mut().unwrap().truncate(1);
        raw["index_info"] = json!([]);
        raw["cols"][0]["type"] = json!({"Tp":15,"Flen":20,"Flag":1,"Charset":"utf8mb4","Collate":"utf8mb4_general_ci"});
        let weak = Table::from_value_mode(&raw, &db, "weak", true)?;
        down.execute(format!("CREATE TABLE {}(v VARCHAR(20) COLLATE utf8mb4_general_ci NOT NULL)", weak.qualified).as_str()).await?;

        for cached in [false, true] {
            for kind in [Kind::Delete, Kind::Update] {
                down.execute(format!("INSERT INTO {} (v,b) VALUES (7,1),(7,2)", mixed.qualified).as_str()).await?;
                let values = vec!["8".into(), "NULL".into(), "2".into()];
                let affected = Command::single(&mixed, &values, &old, kind, false, cached)?
                    .sequence(&mut down, cached, Duration::from_secs(10), None, &mut Vec::new()).await?;
                assert_eq!(affected, 1);
                let actual: Vec<(i32,i32)> = sqlx::query_as(&format!("SELECT v,b FROM {} ORDER BY b", mixed.qualified)).fetch_all(&mut down).await?;
                assert_eq!(actual, if kind == Kind::Delete { vec![(7,1)] } else { vec![(7,1),(8,2)] });
                down.execute(format!("TRUNCATE TABLE {}", mixed.qualified).as_str()).await?;

                down.execute(format!("INSERT INTO {} VALUES ('A'),('a')", weak.qualified).as_str()).await?;
                let affected = Command::single(&weak, &["X'62'".into()], &["X'61'".into()], kind, false, cached)?
                    .sequence(&mut down, cached, Duration::from_secs(10), None, &mut Vec::new()).await?;
                assert_eq!(affected, 1);
                let actual: Vec<String> = sqlx::query_scalar(&format!("SELECT v FROM {} ORDER BY BINARY v", weak.qualified)).fetch_all(&mut down).await?;
                assert_eq!(actual, if kind == Kind::Delete { vec!["A"] } else { vec!["A","b"] });
                down.execute(format!("TRUNCATE TABLE {}", weak.qualified).as_str()).await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    }.await;
    down.execute(format!("DROP DATABASE `{db}`").as_str())
        .await?;
    result
}
// A protocol peer checks the transport boundary without starting a database.
// Its OK packets witness execution only; they do not establish database effects.
#[tokio::test]
async fn empty_commands_preserve_pending_rows_but_null_delete_reaches_both_transports() {
    use sqlx::Connection;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn packet(stream: &mut tokio::net::TcpStream, sequence: u8, data: &[u8]) {
        assert!(data.len() < 65536);
        let mut wire = (data.len() as u32).to_le_bytes().to_vec();
        wire[3] = sequence;
        wire.extend_from_slice(data);
        stream.write_all(&wire).await.unwrap();
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
        let trace = requests.clone();
        let peer = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut greeting = vec![10];
            greeting.extend_from_slice(b"8.0.0-codex\0");
            greeting.extend_from_slice(&7u32.to_le_bytes());
            greeting.extend_from_slice(b"12345678\0");
            // MYSQL, PROTOCOL_41 and SECURE_CONNECTION; TLS is disabled locally.
            greeting.extend_from_slice(&0x8201u16.to_le_bytes());
            greeting.extend_from_slice(&[45, 2, 0, 0, 0, 0]);
            greeting.extend_from_slice(&[0; 10]);
            greeting.extend_from_slice(b"abcdefghijkl\0");
            packet(&mut stream, 0, &greeting).await;
            let mut authenticated = false;
            loop {
                let mut header = [0; 4];
                if stream.read_exact(&mut header).await.is_err() {
                    break;
                }
                let size = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
                assert!(size > 0 && size < 65536);
                let mut body = vec![0; size];
                stream.read_exact(&mut body).await.unwrap();
                if !authenticated {
                    authenticated = true;
                    packet(&mut stream, 2, &[0, 0, 0, 2, 0, 0, 0]).await;
                    continue;
                }
                let command = body[0];
                if command == 1 {
                    break;
                }
                trace.lock().unwrap().push(json!({"command":command,
                    "sql":if matches!(command, 3 | 22) {
                        Some(std::str::from_utf8(&body[1..]).unwrap().to_owned())
                    } else { None }}));
                match command {
                    3 | 23 => packet(&mut stream, 1, &[0, 1, 0, 2, 0, 0, 0]).await,
                    22 => packet(&mut stream, 1, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).await,
                    25 => {} // COM_STMT_CLOSE has no response.
                    _ => panic!("unexpected command {command}"),
                }
            }
        });
        let options = sqlx::mysql::MySqlConnectOptions::new()
            .host("127.0.0.1")
            .port(port)
            .username("root")
            .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
        let mut down = MySqlConnection::connect_with(&options).await.unwrap();
        requests.lock().unwrap().clear(); // Connection initialization completed.
        let fixture = fixture();
        let cases = fixture["cases"].as_array().unwrap();
        let mut observations = Vec::new();
        let mut expected_wire = Vec::new();
        for cached in [false, true] {
            let pending = Command {
                literal: "DO 101 /* preserved queue */".into(),
                template: "DO 101 /* preserved queue */".into(),
                args: Vec::new(),
            };
            let pending_bytes = pending.bytes();
            let mut state = State {
                active: true,
                budget: 1,
                bytes: pending_bytes,
                queue: vec![pending],
                settings: Some(Settings {
                    max_packet: 64 << 20,
                    cache: cached,
                }),
                ..Default::default()
            };
            for case in cases.iter().filter(|case| case["name"] == "zero_columns") {
                let table = table(case);
                let kind = match case["kind"].as_str().unwrap() {
                    "insert" => Kind::Insert,
                    "delete" => Kind::Delete,
                    "update" => Kind::Update,
                    _ => unreachable!(),
                };
                let build = || {
                    Command::single(
                        &table,
                        &[],
                        &[],
                        kind,
                        case["safe_mode"].as_bool().unwrap(),
                        cached,
                    )
                    .unwrap()
                };
                assert!(build().is_empty());
                assert_eq!(
                    build()
                        .sequence(
                            &mut down,
                            cached,
                            Duration::from_secs(1),
                            None,
                            &mut Vec::new()
                        )
                        .await
                        .unwrap(),
                    0
                );
                state.enqueue(&mut down, build()).await.unwrap();
                assert_eq!(state.execute(&mut down, build()).await.unwrap(), 0);
                assert_eq!(state.queue.len(), 1);
                assert_eq!(state.bytes, pending_bytes);
                assert!(!state.fallback);
                observations.push(json!({"cached":cached,"kind":case["kind"],
                    "safe_mode":case["safe_mode"],"paths_checked":3,
                    "pending_commands":state.queue.len(),"pending_bytes":state.bytes}));
            }
            state.flush(&mut down).await.unwrap();
            assert!(state.queue.is_empty() && state.bytes == 0);
            expected_wire.push(json!({"command":3,"sql":"DO 101 /* preserved queue */"}));
            let case = cases
                .iter()
                .find(|case| case["name"] == "keyless_null" && case["kind"] == "delete")
                .unwrap();
            let table = table(case);
            let (key, raw) = preimage(&table, "keyless_null");
            let keys = table.dml_key_values(&key, &raw).unwrap();
            let command = Command::single(&table, &[], &keys, Kind::Delete, false, true).unwrap();
            assert!(!command.is_empty() && command.args.is_empty());
            assert_eq!(
                command
                    .sequence(
                        &mut down,
                        cached,
                        Duration::from_secs(1),
                        None,
                        &mut Vec::new()
                    )
                    .await
                    .unwrap(),
                1
            );
            expected_wire.push(json!({"command":if cached {22} else {3},"sql":case["sql"]}));
            if cached {
                expected_wire.push(json!({"command":23,"sql":null}));
            }
        }
        let actual = requests.lock().unwrap().clone();
        assert_eq!(actual, expected_wire);
        assert_eq!(observations.len(), 8);
        println!(
            "GENERATED_SQL_NOOP_WIRE {}",
            json!({"completed":true,
            "no_command_path_calls":24,"observations":observations,"wire_requests":actual,
            "null_delete_executions":2,"database_effects_verified":false})
        );
        down.close().await.unwrap();
        peer.await.unwrap();
    })
    .await
    .expect("local SQL protocol witness exceeded five seconds");
}
async fn generated_live_snapshot(
    down: &mut MySqlConnection,
    query: &str,
) -> Result<Vec<Vec<String>>> {
    let rows = sqlx::query(query).fetch_all(down).await?;
    let mut result = Vec::new();
    for row in rows {
        let mut values = Vec::new();
        for index in 0..row.len() {
            values.push(
                row.try_get::<Option<String>, _>(index)?
                    .map_or("N".into(), |value| format!("X{value}")),
            );
        }
        result.push(values);
    }
    result.sort();
    Ok(result)
}

async fn generated_live_reset(down: &mut MySqlConnection, plan: &Value) -> Result<()> {
    let create = plan["create_sql"].as_str().context("generated CREATE")?;
    let qualified = create
        .strip_prefix("CREATE TABLE ")
        .context("generated CREATE prefix")?
        .split_once(" (")
        .context("generated CREATE columns")?
        .0;
    sqlx::Executor::execute(&mut *down, "CREATE DATABASE IF NOT EXISTS `target_db`").await?;
    sqlx::Executor::execute(
        &mut *down,
        format!("DROP TABLE IF EXISTS {qualified}").as_str(),
    )
    .await?;
    sqlx::Executor::execute(&mut *down, create).await?;
    for value in plan["seed_values"].as_array().context("seed values")? {
        sqlx::query(plan["seed_sql"].as_str().context("seed SQL")?)
            .bind(value.as_i64())
            .execute(&mut *down)
            .await?;
    }
    ensure!(
        json!(
            generated_live_snapshot(down, plan["select_sql"].as_str().context("select SQL")?)
                .await?
        ) == plan["go_before"],
        "Go/Rust generated starting rows differ"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires disposable GENERATED_SQL_LIVE_TARGET and actual Go GENERATED_SQL_LIVE_PLAN"]
async fn generated_sql_builders_match_go_database_effects_in_both_transports() -> Result<()> {
    let plan: Value =
        serde_json::from_slice(&std::fs::read(std::env::var("GENERATED_SQL_LIVE_PLAN")?)?)?;
    ensure!(
        plan["completed"] == true
            && plan["cases"]
                .as_array()
                .is_some_and(|rows| rows.len() == 24),
        "incomplete generated Go plan"
    );
    let mut down = crate::sql_sink::connect(&std::env::var("GENERATED_SQL_LIVE_TARGET")?).await?;
    sqlx::Executor::execute(&mut down, "SET SESSION time_zone='+00:00'").await?;
    let version: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(&mut down)
        .await?;
    let backend = plan["backend"].as_str().unwrap_or("tidb");
    let identity_query = match backend {
        "tidb" if version.contains("TiDB-v8.5.8") => {
            "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'"
        }
        "mysql" if version == "8.0.36" => "SELECT @@server_uuid",
        _ => anyhow::bail!("unsupported generated SQL backend: {backend} {version}"),
    };
    let cluster: String = sqlx::query_scalar(identity_query)
        .fetch_one(&mut down)
        .await?;
    ensure!(
        plan["server_version"] == version && plan["cluster_id"] == cluster,
        "generated Go/Rust backend differs"
    );
    let fixture = fixture();
    let cases = fixture["cases"].as_array().unwrap();
    let mut observations = Vec::new();
    for cached in [false, true] {
        for expected in plan["cases"].as_array().unwrap() {
            let case = cases
                .iter()
                .find(|case| {
                    case["name"] == expected["name"]
                        && case["kind"] == expected["kind"]
                        && case["safe_mode"] == expected["safe_mode"]
                })
                .context("actual Go builder case")?;
            ensure!(
                case["sql"] == expected["go_sql"] && case["arguments"] == expected["go_arguments"],
                "original generated command differs"
            );
            generated_live_reset(&mut down, expected).await?;
            let table = table(case);
            let kind = match case["kind"].as_str().unwrap() {
                "insert" => Kind::Insert,
                "delete" => Kind::Delete,
                "update" => Kind::Update,
                _ => unreachable!(),
            };
            let (key, raw) = preimage(&table, case["name"].as_str().unwrap());
            let keys = if kind == Kind::Insert {
                Vec::new()
            } else {
                table.dml_key_values(&key, &raw)?
            };
            let command = Command::single(
                &table,
                &row_values(&case["current"]),
                &keys,
                kind,
                case["safe_mode"].as_bool().unwrap(),
                true,
            )?;
            let affected = command
                .sequence(
                    &mut down,
                    cached,
                    std::time::Duration::from_secs(10),
                    None,
                    &mut Vec::new(),
                )
                .await?;
            let rows = generated_live_snapshot(&mut down, expected["select_sql"].as_str().unwrap())
                .await?;
            ensure!(
                json!(affected) == expected["go_affected_rows"]
                    && json!(rows) == expected["go_after"],
                "generated database effects differ: {expected} cached={cached}"
            );
            ensure!(
                rows.iter().any(|row| json!(row) == expected["bystander"]),
                "generated command changed bystander"
            );
            observations.push(json!({"name":case["name"],"kind":case["kind"],"safe_mode":case["safe_mode"],"cached":cached,
                "go_affected_rows":expected["go_affected_rows"],"rust_affected_rows":affected,"before":expected["go_before"],"after":rows,"bystander":expected["bystander"]}));
        }
    }
    let mut controls = Vec::new();
    for (name, kind, cached, mutation) in [
        ("keyless_stored", "delete", false, "missing_limit"),
        ("virtual_key", "delete", true, "wrong_prepared_key"),
        ("stored_key", "insert", false, "wrong_literal_value"),
    ] {
        let expected = plan["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name && row["kind"] == kind && row["safe_mode"] == false)
            .unwrap();
        let case = cases
            .iter()
            .find(|row| row["name"] == name && row["kind"] == kind && row["safe_mode"] == false)
            .unwrap();
        generated_live_reset(&mut down, expected).await?;
        let table = table(case);
        let (key, raw) = preimage(&table, name);
        let mut keys = if kind == "insert" {
            Vec::new()
        } else {
            table.dml_key_values(&key, &raw)?
        };
        let mut values = row_values(&case["current"]);
        if mutation == "wrong_prepared_key" {
            keys = vec!["90".into()];
        }
        if mutation == "wrong_literal_value" {
            values[0] = "12".into();
        }
        let mut command = Command::single(
            &table,
            &values,
            &keys,
            if kind == "insert" {
                Kind::Insert
            } else {
                Kind::Delete
            },
            false,
            true,
        )?;
        if mutation == "missing_limit" {
            command.literal = command.literal.replace(" LIMIT 1", "");
        }
        let affected = command
            .sequence(
                &mut down,
                cached,
                std::time::Duration::from_secs(10),
                None,
                &mut Vec::new(),
            )
            .await?;
        let rows =
            generated_live_snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
        ensure!(
            json!(affected) != expected["go_affected_rows"] || json!(rows) != expected["go_after"],
            "corrupted generated command escaped detection"
        );
        controls.push(json!({"case":mutation,"detected":true,"go_affected_rows":expected["go_affected_rows"],"rust_affected_rows":affected,
            "rows_differ":json!(rows) != expected["go_after"],"bystander_retained":rows.iter().any(|row| json!(row) == expected["bystander"])}));
    }
    println!(
        "GENERATED_SQL_LIVE {}",
        json!({"completed":true,"server_version":version,"cluster_id":cluster,"backend":backend,
        "observations":observations,"negative_controls":controls,"original_Go_root_credit":0})
    );
    Ok(())
}
