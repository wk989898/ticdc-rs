//! Snapshot reads follow the pinned common.MustSnapshotQuery and buildData paths.
use super::{
    data::{Cell, Data},
    wire,
};
use crate::compat::collections::BTreeMap;
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::{Column as _, Executor, MySqlPool, Row as _};
use tokio_stream::StreamExt;

pub struct Source {
    pool: MySqlPool,
    limit: usize,
}
pub(super) struct Resolved {
    pub message: wire::Message,
    pub data: Data,
    pub old: Data,
}

impl Source {
    /// The pool is used for upstream snapshot reads and retains the native
    /// tidb_snapshot session behavior when its connection returns to the pool.
    /// `limit` bounds total value bytes scanned in each snapshot query.
    pub fn new(pool: MySqlPool, limit: usize) -> Result<Self> {
        ensure!(limit > 0, "invalid Canal snapshot read limit");
        Ok(Self { pool, limit })
    }

    pub(super) async fn assemble(&self, message: &wire::Message) -> Result<Resolved> {
        ensure!(message.base_initialized, "Canal JSON base message is null");
        let ts = message.commit_ts()?;
        let keys = message.primary_keys.as_deref().unwrap_or_default();
        let mut conditions = BTreeMap::new();
        // TiCDC only evaluates getData inside the primary-key loop. In particular,
        // an empty row array is unused when no condition keys exist.
        if !keys.is_empty() {
            let current = wire::first(&message.data)?;
            for name in keys {
                conditions.insert(
                    name.clone(),
                    current.get(name).cloned().unwrap_or(wire::InputValue::Null),
                );
            }
        }
        let mut result = Resolved {
            message: wire::Message {
                base_initialized: true,
                schema: message.schema.clone(),
                table: message.table.clone(),
                primary_keys: message.primary_keys.clone(),
                event_type: message.event_type.clone(),
                extension: Some(wire::Extension {
                    commit_ts: ts,
                    ..Default::default()
                }),
                ..Default::default()
            },
            data: Data::new(),
            old: Data::new(),
        };
        // Unknown inner kinds do not issue a query. They still reach normal
        // schema construction, whose state survives the later kind rejection.
        if !matches!(message.event_type.as_str(), "INSERT" | "UPDATE" | "DELETE") {
            return Ok(result);
        }
        let query = condition_query(&message.schema, &message.table, &conditions)?;
        let (data, mysql_types) = self
            .read(
                if message.event_type == "DELETE" {
                    ts.wrapping_sub(1)
                } else {
                    ts
                },
                &query,
            )
            .await?;
        result.data = data;
        result.message.mysql_types = Some(mysql_types);
        if message.event_type == "UPDATE" {
            result.old = self.read(ts.wrapping_sub(1), &query).await?.0;
        }
        Ok(result)
    }

    async fn read(&self, ts: u64, query: &str) -> Result<(Data, BTreeMap<String, String>)> {
        let mut connection = self.pool.acquire().await?;
        if let Err(error) = (&mut *connection)
            .execute(format!("set @@tidb_snapshot={ts}").as_str())
            .await
        {
            connection.abort();
            return Err(error.into());
        }
        let mut capture = connection.capture_result_metadata();
        let mut stream = (&mut *capture).fetch(query);
        let mut last = None;
        let mut error = None;
        let mut stopped = false;
        let mut consumed = 0usize;
        while let Some(row) = stream.next().await {
            let row = match row {
                Ok(row) => row,
                Err(e) => {
                    error = Some(e);
                    break;
                }
            };
            let mut values = Vec::with_capacity(row.len());
            for (index, column) in row.columns().iter().enumerate() {
                let bytes = row.try_get_unchecked::<Option<&[u8]>, _>(index)?;
                let value = if let Some(bytes) = bytes {
                    consumed = consumed
                        .checked_add(bytes.len())
                        .context("Canal snapshot size overflow")?;
                    ensure!(consumed <= self.limit, "Canal snapshot read limit exceeded");
                    if stopped {
                        None
                    } else {
                        match normalize_driver(
                            column
                                .protocol_type()
                                .context("missing MySQL protocol metadata")?,
                            bytes,
                        ) {
                            Ok(value) => Some(value),
                            Err(_) => {
                                stopped = true;
                                None
                            }
                        }
                    }
                } else {
                    None
                };
                if !stopped {
                    values.push(value);
                }
            }
            if !stopped {
                last = Some(values);
            }
        }
        drop(stream);
        let columns = capture.result_columns().map(<[_]>::to_vec);
        if error.is_some() {
            capture.abort();
        }
        let Some(columns) = columns else {
            if let Some(error) = error {
                return Err(error.into());
            }
            anyhow::bail!("Canal snapshot query returned no column metadata")
        };
        // The reference helper does not check Rows.Err after Next stops. A
        // driver conversion error therefore leaves the previous whole row.
        let values = last.unwrap_or_else(|| vec![None; columns.len()]);
        let mut data = Data::new();
        let mut types = BTreeMap::new();
        for (column, bytes) in columns.iter().zip(values) {
            let mut mysql_type = database_type(
                column
                    .protocol_type()
                    .context("missing MySQL protocol metadata")?,
            )
            .to_ascii_lowercase();
            if mysql_type.starts_with("enum") || mysql_type.starts_with("set") {
                mysql_type = "varchar".into();
            }
            let value = match bytes {
                None => Cell::Json(Value::Null),
                Some(bytes) if mysql_type.contains("binary") || mysql_type.contains("blob") => {
                    Cell::Latin1(bytes)
                }
                Some(bytes)
                    if mysql_type.contains("bit")
                        && !mysql_type.contains("binary")
                        && !mysql_type.contains("blob") =>
                {
                    let bytes = bytes
                        .iter()
                        .position(|b| *b != 0)
                        .map(|at| &bytes[at..])
                        .unwrap_or(&[]);
                    ensure!(bytes.len() <= 8, "invalid snapshot bit value");
                    let value = bytes
                        .iter()
                        .fold(0u64, |value, b| value << 8 | u64::from(*b));
                    Cell::Json(Value::String(value.to_string()))
                }
                Some(bytes) => Cell::Text(bytes),
            };
            data.insert(column.name().to_owned(), value);
            types.insert(column.name().to_owned(), mysql_type);
        }
        Ok((data, types))
    }
}

fn normalize_driver((tp, flags, _): (u8, u16, u16), bytes: &[u8]) -> Result<Vec<u8>> {
    let text = || std::str::from_utf8(bytes);
    let text = match tp {
        1 | 2 | 3 | 9 | 13 => text()?.parse::<i64>()?.to_string(),
        8 if flags & 32 != 0 => crate::storage::csv::decoder::value::commit(text()?)?.to_string(),
        8 => text()?.parse::<i64>()?.to_string(),
        4 | 5 => {
            let bits = crate::storage::csv::decoder::value::parse_float(text()?, tp == 4)?;
            let text = if tp == 4 {
                f32::from_bits(bits as u32).to_string()
            } else {
                f64::from_bits(bits).to_string()
            };
            general_float(&text)
        }
        _ => return Ok(bytes.to_vec()),
    };
    Ok(text.into_bytes())
}

// fmt's shortest %v uses FormatFloat('g', -1, width): scientific notation
// below exponent -4 or from exponent 6, with a signed two-digit exponent.
fn general_float(text: &str) -> String {
    match text {
        "inf" => return "+Inf".into(),
        "-inf" => return "-Inf".into(),
        "NaN" => return "NaN".into(),
        _ => {}
    }
    let (sign, body) = text
        .strip_prefix('-')
        .map_or(("", text), |body| ("-", body));
    let dot = body.find('.').unwrap_or(body.len());
    let digits: Vec<_> = body.bytes().filter(|b| *b != b'.').collect();
    let Some(first) = digits.iter().position(|b| *b != b'0') else {
        return text.into();
    };
    let exponent = dot as i32 - first as i32 - 1;
    if (-4..6).contains(&exponent) {
        return text.into();
    }
    let mut significant = digits[first..].to_vec();
    while significant.last() == Some(&b'0') {
        significant.pop();
    }
    let mut out = String::from(sign);
    out.push(char::from(significant[0]));
    if significant.len() > 1 {
        out.push('.');
        out.push_str(std::str::from_utf8(&significant[1..]).unwrap());
    }
    out.push('e');
    out.push(if exponent < 0 { '-' } else { '+' });
    out.push_str(&format!("{:02}", exponent.abs()));
    out
}

fn database_type((tp, flags, charset): (u8, u16, u16)) -> String {
    // The upstream MySQL driver retains only the low byte of the wire collation.
    let binary = (charset as u8) == 63;
    let text = match tp {
        0 | 246 => "DECIMAL",
        1 => "TINYINT",
        2 => "SMALLINT",
        3 => "INT",
        4 => "FLOAT",
        5 => "DOUBLE",
        6 => "NULL",
        7 => "TIMESTAMP",
        8 => "BIGINT",
        9 => "MEDIUMINT",
        10 | 14 => "DATE",
        11 => "TIME",
        12 => "DATETIME",
        13 => "YEAR",
        16 => "BIT",
        242 => "VECTOR",
        245 => "JSON",
        247 => "ENUM",
        248 => "SET",
        255 => "GEOMETRY",
        254 if flags & 256 != 0 => "ENUM",
        254 if flags & 2048 != 0 => "SET",
        254 if binary => "BINARY",
        254 => "CHAR",
        15 | 253 if binary => "VARBINARY",
        15 | 253 => "VARCHAR",
        249 if binary => "TINYBLOB",
        249 => "TINYTEXT",
        250 if binary => "MEDIUMBLOB",
        250 => "MEDIUMTEXT",
        251 if binary => "LONGBLOB",
        251 => "LONGTEXT",
        252 if binary => "BLOB",
        252 => "TEXT",
        _ => "",
    };
    if flags & 32 != 0 && matches!(tp, 1 | 2 | 3 | 8 | 9) {
        format!("UNSIGNED {text}")
    } else {
        text.into()
    }
}

pub(super) fn condition_query(
    schema: &str,
    table: &str,
    conditions: &BTreeMap<String, wire::InputValue>,
) -> Result<String> {
    let values = conditions
        .iter()
        .map(|(key, value)| {
            Ok(format!(
                "{key} = {}",
                value.display(|v| general_float(&v.to_string()))?
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(format!(
        "select * from {schema}.{table} where {}",
        values.join(" and ")
    ))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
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
            "../../../../tests/fixtures/canal-snapshot-native.json"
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
    pub(crate) async fn setup(
        input: &Value,
    ) -> (MySqlPool, JoinHandle<()>, Arc<Mutex<Vec<String>>>) {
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
    async fn actual_sqlx_snapshot_source_matches_native_driver_and_build_data() {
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
}
