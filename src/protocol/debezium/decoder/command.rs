use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_json::json;
use std::io::{self, BufRead, Read, Write};
const DEFAULT_LIMIT: usize = 64 * 1024 * 1024;
const USAGE:&str="Decode Debezium JSONL records from stdin\n\nUsage:\n  ticdc-rs decode-debezium [--extension true|false] [--disable-schema true|false]\n    [--time-zone ZONE] [--partition-index N] [--max-message-bytes N]\n\nInput: one JSON object per line with base64 key and value fields.\nOutput: one typed row, DDL, or resolved event per line.\nDML requires schema and the TiDB extension. The default time zone is UTC.\nThe default record limit is 64 MiB; the JSONL line limit is twice that plus 1024 bytes.\n";

pub(crate) fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        print!("{USAGE}");
        return Ok(());
    }
    let mut config = Config {
        extension: true,
        ..Default::default()
    };
    let mut zone = chrono_tz::UTC;
    let mut index = 0;
    let mut limit = DEFAULT_LIMIT;
    let mut seen = crate::compat::collections::BTreeSet::new();
    for pair in args.chunks(2) {
        ensure!(pair.len() == 2, "Debezium option requires a value");
        ensure!(
            seen.insert(&pair[0]),
            "duplicate Debezium option {}",
            pair[0]
        );
        match pair[0].as_str() {
            "--extension" => config.extension = boolean(&pair[1])?,
            "--disable-schema" => config.disable_schema = boolean(&pair[1])?,
            "--time-zone" => {
                zone = pair[1]
                    .parse()
                    .map_err(|_| anyhow::anyhow!("unknown Debezium time zone"))?
            }
            "--partition-index" => index = pair[1].parse()?,
            "--max-message-bytes" => limit = pair[1].parse()?,
            other => bail!("unknown Debezium option {other}"),
        }
    }
    let decoder = Decoder::with_tables(config, zone, limit, index, SharedTables::default())?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    decode(&mut stdin.lock(), &mut stdout.lock(), decoder, limit)
}
fn boolean(value: &str) -> Result<bool> {
    match value {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => bail!("Debezium boolean option requires true or false"),
    }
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
    values.as_ref().map(|columns|columns.iter().map(|column|Ok(json!({"name":column.name,"mysql_type":column.mysql_type,"flags":column.flags,"handle_key":column.handle_key,"value":scalar(&column.value)?,"bit_literal":column.bit_literal,"time_fsp":column.time_fsp,"duration_nanos":column.duration_nanos}))).collect::<Result<Vec<_>>>()).transpose().map(|v|json!(v))
}
pub(super) fn decode(
    input: &mut impl BufRead,
    output: &mut impl Write,
    mut decoder: Decoder,
    limit: usize,
) -> Result<()> {
    let line_limit = limit
        .checked_mul(2)
        .and_then(|n| n.checked_add(1025))
        .context("Debezium message limit is too large")?;
    let mut line = Vec::new();
    let mut number = 0u64;
    loop {
        line.clear();
        let size = Read::by_ref(input)
            .take(line_limit as u64)
            .read_until(b'\n', &mut line)?;
        if size == 0 {
            break;
        }
        number += 1;
        ensure!(
            size < line_limit,
            "Debezium JSONL line {number} exceeds input limit"
        );
        let result: Result<()> = (|| {
            #[derive(Deserialize)]
            struct Record {
                key: String,
                value: String,
            }
            let record: Record = serde_json::from_slice(&line).context("invalid JSONL envelope")?;
            decoder.add_key_value(
                &STANDARD.decode(record.key).context("invalid base64 key")?,
                &STANDARD
                    .decode(record.value)
                    .context("invalid base64 value")?,
            )?;
            while let Some(kind) = decoder.has_next()? {
                let event = match kind {
                    MessageType::Row => {
                        let event = decoder.next_dml_message()?.materialize()?;
                        json!({"type":"row","table_id":event.table_id,"schema":event.schema,"table":event.table,"start_ts":event.start_ts,"commit_ts":event.commit_ts,"kind":event.kind,"columns":columns(&event.columns)?,"before":columns(&event.before)?,"table_info":event.table_info()})
                    }
                    MessageType::Ddl => {
                        let event = decoder.next_ddl_event()?;
                        let mut value = serde_json::to_value(event)?;
                        value["type"] = json!("ddl");
                        value
                    }
                    MessageType::Resolved => {
                        json!({"type":"resolved","ts":decoder.next_resolved_event()?})
                    }
                };
                serde_json::to_writer(&mut *output, &event)?;
                output.write_all(b"\n")?;
            }
            output.flush()?;
            Ok(())
        })();
        result.with_context(|| format!("Debezium JSONL line {number}"))?;
    }
    output.flush()?;
    Ok(())
}
