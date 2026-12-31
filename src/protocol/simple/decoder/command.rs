use super::*;
use crate::compat::collections::BTreeMap;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use std::{
    io::{self, BufRead, Read, Write},
    time::Duration,
};

const DEFAULT_LIMIT: usize = 64 * 1024 * 1024;
const USAGE: &str = "Decode Simple JSONL records from stdin\n\nUsage:\n  ticdc-rs decode-simple [--encoding-format json|avro] [--compression none|snappy|lz4]\n    [--checksum true|false] [--claim-storage URI] [--claim-raw-value true|false]\n    [--upstream MYSQL_URI] [--max-message-bytes N]\n\nInput: one JSON object per line with base64 value and optional key fields.\nOutput: typed DDL, row, or resolved events, one JSON object per line.\nRows received before their exact schema version are released after the matching DDL.\nThe default record, decompressed, external, and snapshot value limit is 64 MiB.\n";

struct Options {
    config: Config,
    upstream: Option<String>,
    limit: usize,
}
fn line_limit(limit: usize) -> Result<usize> {
    ensure!(limit > 0, "Simple message limit must be positive");
    limit
        .checked_mul(2)
        .and_then(|n| n.checked_add(1025))
        .context("Simple message limit is too large")
}
fn boolean(value: Option<&str>, default: bool) -> Result<bool> {
    match value {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => bail!("Simple boolean option requires true or false"),
    }
}
impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let mut options = BTreeMap::new();
        for pair in args.chunks(2) {
            ensure!(pair.len() == 2, "Simple option requires a value");
            ensure!(
                matches!(
                    pair[0].as_str(),
                    "--encoding-format"
                        | "--compression"
                        | "--checksum"
                        | "--claim-storage"
                        | "--claim-raw-value"
                        | "--upstream"
                        | "--max-message-bytes"
                ),
                "unknown Simple option {}",
                pair[0]
            );
            ensure!(
                options.insert(pair[0].as_str(), pair[1].as_str()).is_none(),
                "duplicate Simple option {}",
                pair[0]
            );
        }
        let mut config = Config {
            encoding_format: options
                .get("--encoding-format")
                .unwrap_or(&"json")
                .to_string(),
            checksum: boolean(options.get("--checksum").copied(), false)?,
            ..Default::default()
        };
        let compression = match options.get("--compression").copied().unwrap_or("none") {
            "none" => crate::large_message::Compression::None,
            "snappy" => crate::large_message::Compression::Snappy,
            "lz4" => crate::large_message::Compression::Lz4,
            other => bail!("unknown Simple compression {other}"),
        };
        ensure!(
            options.contains_key("--claim-storage") || !options.contains_key("--claim-raw-value"),
            "--claim-raw-value requires --claim-storage"
        );
        let raw_value = boolean(options.get("--claim-raw-value").copied(), false)?;
        let claim_check = options
            .get("--claim-storage")
            .map(|uri| crate::claim_check::Spec {
                storage_uri: (*uri).into(),
                raw_value,
            });
        config.large_message = Some(crate::large_message::Spec {
            compression,
            handle_key_only: false,
            claim_check,
        });
        config.validate()?;
        let limit = options
            .get("--max-message-bytes")
            .map(|v| v.parse())
            .transpose()?
            .unwrap_or(DEFAULT_LIMIT);
        line_limit(limit)?;
        Ok(Self {
            config,
            upstream: options.get("--upstream").map(|v| (*v).into()),
            limit,
        })
    }
}
pub(crate) async fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        print!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(args)?;
    let claims = match options
        .config
        .large_message
        .as_ref()
        .and_then(|p| p.claim_check.clone())
    {
        Some(spec) => Some(Arc::new(
            crate::claim_check::Reader::open(spec, options.limit).await?,
        )),
        None => None,
    };
    let pool = options
        .upstream
        .as_deref()
        .map(|uri| {
            sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_secs(10))
                .connect_lazy(uri)
                .map_err(|_| anyhow::anyhow!("invalid upstream MySQL URI"))
        })
        .transpose()?;
    let upstream = pool
        .as_ref()
        .map(|p| SnapshotSource::new(p.clone(), options.limit).map(Arc::new))
        .transpose()?;
    let decoder = Decoder::with_sources(
        options.config,
        options.limit,
        SharedTables::default(),
        claims,
        upstream,
    )?;
    let result = decode(
        &mut io::BufReader::new(io::stdin()),
        &mut io::BufWriter::new(io::stdout()),
        decoder,
        options.limit,
    )
    .await;
    if let Some(pool) = pool {
        pool.close().await;
    }
    result
}
fn scalar(value: &Scalar) -> Result<Value> {
    fn float(value: f64) -> Value {
        if value.is_finite() {
            json!(value)
        } else if value.is_nan() {
            json!("NaN")
        } else if value.is_sign_negative() {
            json!("-Inf")
        } else {
            json!("+Inf")
        }
    }
    Ok(match value {
        Scalar::Float32(n) => {
            json!({"kind":"float32","value":float(f64::from(*n)),"bits":n.to_bits()})
        }
        Scalar::Float64(n) => json!({"kind":"float64","value":float(*n),"bits":n.to_bits()}),
        value => serde_json::to_value(value)?,
    })
}
fn columns(values: &Option<Vec<Column>>) -> Result<Value> {
    values.as_ref().map(|values| values.iter().map(|col| Ok(json!({"name":col.name,"mysql_type":col.mysql_type,"flags":col.flags,"handle_key":col.handle_key,"value":scalar(&col.value)?}))).collect::<Result<Vec<_>>>()).transpose().map(|v| json!(v))
}
async fn emit_message(output: &mut impl Write, message: DmlMessage) -> Result<()> {
    if let Some(event) = message.materialize().await? {
        let value = json!({"type":"row","table_id":event.table_id,"schema":event.schema,"table":event.table,"start_ts":event.start_ts,"commit_ts":event.commit_ts,"kind":event.kind,"columns":columns(&event.columns)?,"before":columns(&event.before)?,"checksum":event.checksum,"table_info":event.table_info()});
        serde_json::to_writer(&mut *output, &value)?;
        output.write_all(b"\n")?;
    }
    Ok(())
}
pub(super) async fn decode(
    input: &mut impl BufRead,
    output: &mut impl Write,
    mut decoder: Decoder,
    limit: usize,
) -> Result<()> {
    let line_limit = line_limit(limit)?;
    let mut line = Vec::new();
    let mut number = 0;
    loop {
        line.clear();
        let size = Read::by_ref(input)
            .take(line_limit as u64)
            .read_until(b'\n', &mut line)?;
        if size == 0 {
            return Ok(());
        }
        number += 1;
        ensure!(
            size < line_limit,
            "Simple JSONL line {number} exceeds input limit"
        );
        let result: Result<()> = async {
            #[derive(Deserialize)]
            struct Record {
                #[serde(default)]
                key: String,
                value: String,
            }
            let record: Record =
                serde_json::from_slice(&line).context("invalid Simple JSONL envelope")?;
            decoder.add_key_value(
                &STANDARD.decode(record.key).context("invalid base64 key")?,
                &STANDARD
                    .decode(record.value)
                    .context("invalid base64 value")?,
            )?;
            if let Some(kind) = decoder.has_next()? {
                match kind {
                    MessageType::Row => {
                        if let Some(message) = decoder.next_dml_message()? {
                            emit_message(output, message).await?;
                        }
                    }
                    MessageType::Ddl => {
                        let event = decoder.next_ddl_event()?;
                        let mut value = serde_json::to_value(event)?;
                        value["type"] = json!("ddl");
                        serde_json::to_writer(&mut *output, &value)?;
                        output.write_all(b"\n")?;
                        for message in decoder.get_cached_messages() {
                            emit_message(output, message).await?;
                        }
                    }
                    MessageType::Resolved => {
                        serde_json::to_writer(
                            &mut *output,
                            &json!({"type":"resolved","ts":decoder.next_resolved_event()?}),
                        )?;
                        output.write_all(b"\n")?;
                    }
                }
            }
            output.flush()?;
            Ok(())
        }
        .await;
        result.with_context(|| format!("Simple JSONL line {number}"))?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn reject_invalid_options_before_opening_sources() {
        for args in [
            vec!["--encoding-format", "xml"],
            vec!["--compression", "gzip"],
            vec!["--checksum", "yes"],
            vec!["--claim-raw-value", "true"],
            vec!["--upstream"],
            vec!["--max-message-bytes", "0"],
            vec!["--compression", "none", "--compression", "lz4"],
        ] {
            assert!(
                Options::parse(&args.into_iter().map(str::to_owned).collect::<Vec<_>>()).is_err()
            );
        }
    }
    #[tokio::test]
    async fn preserve_completed_prefix_and_release_rows_after_ddl() {
        let messages = [
            json!({"type":"INSERT","database":"test","table":"t","tableID":1,"commitTs":90,"schemaVersion":100,"data":{"id":"1"}}),
            json!({"type":"CREATE","tableSchema":{"schema":"test","table":"t","tableID":1,"version":100,"columns":[{"name":"id","dataType":{"mysqlType":"bigint"}}]}}),
            json!({"type":"WATERMARK","commitTs":101}),
        ];
        let mut input = Vec::new();
        for message in messages {
            serde_json::to_writer(
                &mut input,
                &json!({"value":STANDARD.encode(serde_json::to_vec(&message).unwrap())}),
            )
            .unwrap();
            input.push(b'\n');
        }
        input.extend_from_slice(b"{bad json}\n");
        let mut output = Vec::new();
        let error = decode(
            &mut &input[..],
            &mut output,
            Decoder::new(Config::default(), 2048).unwrap(),
            2048,
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("Simple JSONL line 4"));
        let events = output
            .split(|b| *b == b'\n')
            .filter(|v| !v.is_empty())
            .map(|v| serde_json::from_slice::<Value>(v).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["type"], "ddl");
        assert_eq!(events[1]["type"], "row");
        assert_eq!(events[1]["commit_ts"], 90);
        assert_eq!(events[2], json!({"type":"resolved","ts":101}));
    }
}
