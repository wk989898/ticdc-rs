use super::*;
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

pub(crate) fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/canal-snapshot-native.json"
    ))
    .unwrap()
}
fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}
async fn write(stream: &mut TcpStream, seq: u8, bytes: &[u8]) {
    assert!(bytes.len() < 65536);
    let n = bytes.len() as u32;
    let mut wire = n.to_le_bytes().to_vec();
    wire[3] = seq;
    wire.extend_from_slice(bytes);
    stream.write_all(&wire).await.unwrap();
}
async fn read(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut h = [0; 4];
    if stream.read_exact(&mut h).await.is_err() {
        return None;
    }
    let n = usize::from(h[0]) | (usize::from(h[1]) << 8) | (usize::from(h[2]) << 16);
    assert!(n > 0 && n < 1 << 20);
    let mut bytes = vec![0; n];
    stream.read_exact(&mut bytes).await.unwrap();
    Some(bytes)
}
fn string(out: &mut Vec<u8>, bytes: &[u8]) {
    assert!(bytes.len() < 251);
    out.push(bytes.len() as u8);
    out.extend_from_slice(bytes)
}
pub(crate) async fn setup(input: &Value) -> (MySqlPool, JoinHandle<()>, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let trace = Arc::new(Mutex::new(Vec::new()));
    let commands = Arc::clone(&trace);
    let input = input.clone();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut hello = vec![10];
            hello.extend_from_slice(b"8.0.0-snapshot-peer\0");
            hello.extend_from_slice(&7u32.to_le_bytes());
            hello.extend_from_slice(b"12345678\0");
            hello.extend_from_slice(&0x8201u16.to_le_bytes());
            hello.extend_from_slice(&[45, 2, 0, 0, 0, 0]);
            hello.extend_from_slice(&[0; 10]);
            hello.extend_from_slice(b"abcdefghijkl\0");
            write(&mut stream, 0, &hello).await;
            if read(&mut stream).await.is_none() {
                return;
            };
            write(&mut stream, 2, &[0, 0, 0, 2, 0, 0, 0]).await;
            let mut index = 0;
            while let Some(body) = read(&mut stream).await {
                if body[0] == 1 {
                    return;
                }
                if body[0] == 14 {
                    write(&mut stream, 1, &[0, 0, 0, 2, 0, 0, 0]).await;
                    continue;
                }
                assert_eq!(body[0], 3, "snapshot queries must use MySQL text protocol");
                let query = String::from_utf8(body[1..].to_vec()).unwrap();
                if !query.starts_with("set @@tidb_snapshot=")
                    && !query.starts_with("select * from ")
                {
                    write(&mut stream, 1, &[0, 0, 0, 2, 0, 0, 0]).await;
                    continue;
                }
                commands.lock().unwrap().push(query.clone());
                let snap = &input["snapshots"][index];
                assert!(!snap.is_null(), "extra query {query}");
                if query.starts_with("set @@tidb_snapshot=") {
                    if snap["set_error"] == true {
                        write(&mut stream, 1, b"\xff\x77\x1f#HY000snapshot peer failure").await;
                    } else {
                        write(&mut stream, 1, &[0, 0, 0, 2, 0, 0, 0]).await;
                    }
                    continue;
                }
                if snap["query_error"] == true {
                    write(&mut stream, 1, b"\xff\x51\x04#HY000snapshot peer failure").await;
                    index += 1;
                    continue;
                }
                let columns = snap["columns"].as_array().unwrap();
                let mut seq = 1;
                write(&mut stream, seq, &[columns.len() as u8]).await;
                seq += 1;
                for column in columns {
                    let mut data = Vec::new();
                    let name = column["name"].as_str().unwrap();
                    for name in ["def", "test", "t", "t", name, name] {
                        string(&mut data, name.as_bytes());
                    }
                    data.push(12);
                    data.extend_from_slice(
                        &(column["charset"].as_u64().unwrap() as u16).to_le_bytes(),
                    );
                    data.extend_from_slice(
                        &(column["length"].as_u64().unwrap() as u32).to_le_bytes(),
                    );
                    data.push(column["type"].as_u64().unwrap() as u8);
                    data.extend_from_slice(
                        &(column["flags"].as_u64().unwrap() as u16).to_le_bytes(),
                    );
                    data.extend_from_slice(&[0, 0, 0]);
                    write(&mut stream, seq, &data).await;
                    seq += 1;
                }
                write(&mut stream, seq, &[254, 0, 0, 2, 0]).await;
                seq += 1;
                for row in snap["rows"].as_array().unwrap() {
                    let mut data = Vec::new();
                    for value in row.as_array().unwrap() {
                        if value.is_null() {
                            data.push(251)
                        } else {
                            string(&mut data, &unhex(value.as_str().unwrap()));
                        }
                    }
                    write(&mut stream, seq, &data).await;
                    seq += 1;
                }
                if snap["row_error"] == true {
                    write(&mut stream, seq, b"\xff\x51\x04#HY000row peer failure").await;
                } else {
                    write(&mut stream, seq, &[254, 0, 0, 2, 0]).await;
                }
                index += 1;
            }
        })
        .await
        .unwrap();
    });
    let options = sqlx::mysql::MySqlConnectOptions::new()
        .host("127.0.0.1")
        .port(port)
        .username("root")
        .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(3))
        .connect_lazy_with(options);
    (pool, task, trace)
}
pub(crate) async fn finish(pool: MySqlPool, task: JoinHandle<()>, has_queries: bool) {
    pool.close().await;
    if has_queries {
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    } else {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
}
pub(crate) fn packet(case: &Value) -> Vec<u8> {
    unhex(case["native"]["packet_hex"].as_str().unwrap())
}

#[tokio::test]
async fn actual_SQLx_snapshot_source_matches_native_driver_and_build_data() {
    let fixture = fixture();
    let (mut accepted, mut rejected, mut fields) = (0, 0, 0);
    for case in fixture["cases"].as_array().unwrap() {
        if case["input"]["only_handle_key"] == false {
            continue;
        }
        let (pool, task, trace) = setup(&case["input"]).await;
        let source = Source::new(pool.clone(), 1 << 20).unwrap();
        let message: wire::Message = serde_json::from_slice(&packet(case)).unwrap();
        let result = source.assemble(&message).await.and_then(|mut resolved| {
            let keys = resolved
                .message
                .primary_keys
                .as_ref()
                .unwrap()
                .iter()
                .cloned()
                .collect();
            let metadata = super::super::schema::build(
                1,
                &resolved.message.schema,
                &resolved.message.table,
                resolved.message.mysql_types.as_ref().unwrap(),
                &keys,
            )?;
            let expected = &case["native"]["event"];
            if !expected.is_null() {
                assert_eq!(
                    &metadata.native, &expected["table_info"],
                    "{}",
                    case["input"]["label"]
                );
            }
            let mut compared = 0;
            if message.event_type == "UPDATE" {
                for (name, value) in &resolved.data {
                    resolved
                        .old
                        .entry(name.clone())
                        .or_insert_with(|| value.clone());
                }
            }
            for (side, data) in match message.event_type.as_str() {
                "DELETE" => vec![("before", &resolved.data)],
                "UPDATE" => vec![("after", &resolved.data), ("before", &resolved.old)],
                _ => vec![("after", &resolved.data)],
            } {
                let expected = expected["rows"][0][side].as_array();
                if let Some(expected) = expected {
                    assert_eq!(expected.len(), metadata.fields.len());
                }
                for (index, field) in metadata.fields.iter().enumerate() {
                    let scalar = super::super::data::parse(field, data.get(&field.name))?;
                    if let Some(expected) = expected {
                        assert_eq!(
                            super::super::stream_tests::scalar(&scalar, field.length),
                            expected[index]["value"],
                            "{} {}",
                            case["input"]["label"],
                            field.name
                        );
                    }
                    compared += 1;
                }
            }
            Ok(compared)
        });
        assert_eq!(
            result.is_ok(),
            case["native"]["accepted"].as_bool().unwrap(),
            "{}: {:?}",
            case["input"]["label"],
            result.as_ref().err()
        );
        if let Ok(compared) = result {
            fields += compared;
        }
        assert_eq!(
            serde_json::to_value(trace.lock().unwrap().clone()).unwrap(),
            case["native"]["commands"]
        );
        if case["native"]["accepted"] == true {
            accepted += 1
        } else {
            rejected += 1
        }
        finish(pool, task, true).await;
    }
    assert_eq!((accepted, rejected, fields), (206, 30, 2042));
    println!("CANAL_NATIVE_SNAPSHOT_SOURCE 236 cases;206 accepted;30 rejected;2042 fields;actual SQLx text protocol");
}

#[tokio::test]
async fn snapshot_value_budget_is_enforced_on_actual_driver_reads() {
    let fixture = fixture();
    let input = &fixture["cases"][41]["input"];
    let (pool, task, _) = setup(input).await;
    assert!(Source::new(pool.clone(), 0).is_err());
    let source = Source::new(pool.clone(), 1).unwrap();
    let message = serde_json::from_slice(&packet(&fixture["cases"][41])).unwrap();
    let error = source.assemble(&message).await.err().unwrap();
    assert!(error.to_string().contains("read limit"));
    finish(pool, task, true).await;
}
