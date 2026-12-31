use super::*;
use crate::compat::collections::BTreeMap;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use std::io::{self, BufRead, Read, Write};

const USAGE:&str="Decode Avro JSONL records from stdin\n\nUsage:\n  ticdc-rs decode-avro [--schema-registry URL] [--config AVRO.json]\n    [--extension true|false] [--watermark true|false] [--index N] [--max-message-bytes N]\n\nInput: one JSON object per line containing base64 key and value; omit a field or use null for a nil key/value.\nOutput: typed DDL, row, or resolved events, one JSON object per line.\nThe optional config uses the Avro codec settings, including a Glue registry.\nSchema Registry is required for rows. DDL and resolved markers can be decoded without a registry.\nThe default record limit is 64 MiB.\n";
struct Options {
    config: Config,
    index: usize,
    limit: usize,
}
fn line_limit(limit: usize) -> Result<usize> {
    ensure!(limit > 0, "Avro message limit must be positive");
    limit
        .checked_mul(2)
        .and_then(|v| v.checked_add(1025))
        .context("Avro message limit is too large")
}
fn boolean(value: Option<&&str>, default: bool) -> Result<bool> {
    match value.copied() {
        None => Ok(default),
        Some("true") => Ok(true),
        Some("false") => Ok(false),
        _ => bail!("Avro boolean option requires true or false"),
    }
}
impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let mut values = BTreeMap::new();
        for pair in args.chunks(2) {
            ensure!(pair.len() == 2, "Avro option requires a value");
            ensure!(
                matches!(
                    pair[0].as_str(),
                    "--schema-registry"
                        | "--config"
                        | "--extension"
                        | "--watermark"
                        | "--index"
                        | "--max-message-bytes"
                ),
                "unknown Avro option {}",
                pair[0]
            );
            ensure!(
                values.insert(pair[0].as_str(), pair[1].as_str()).is_none(),
                "duplicate Avro option {}",
                pair[0]
            );
        }
        let mut config = if let Some(path) = values.get("--config") {
            serde_json::from_slice::<Config>(&std::fs::read(path)?)?
        } else {
            Config::default()
        };
        if let Some(registry) = values.get("--schema-registry") {
            config.registry = (*registry).into();
        }
        config.extension = boolean(values.get("--extension"), config.extension)?;
        config.watermark = boolean(values.get("--watermark"), config.watermark)?;
        let index = values.get("--index").unwrap_or(&"0").parse()?;
        let limit = values
            .get("--max-message-bytes")
            .unwrap_or(&"67108864")
            .parse()?;
        line_limit(limit)?;
        config.validate()?;
        Ok(Self {
            config,
            index,
            limit,
        })
    }
}
fn scalar(value: &Scalar) -> Result<Value> {
    let floating = |n: f64| {
        if n.is_finite() {
            json!(n)
        } else if n.is_nan() {
            json!("NaN")
        } else if n.is_sign_negative() {
            json!("-Inf")
        } else {
            json!("+Inf")
        }
    };
    Ok(match value {
        Scalar::Float32(n) => {
            json!({"kind":"float32","value":floating(f64::from(*n)),"bits":n.to_bits()})
        }
        Scalar::Float64(n) => json!({"kind":"float64","value":floating(*n),"bits":n.to_bits()}),
        other => serde_json::to_value(other)?,
    })
}
fn columns(values: &Option<Vec<Column>>) -> Result<Value> {
    Ok(match values{None=>Value::Null,Some(values)=>json!(values.iter().map(|col|Ok(json!({"name":col.name,"mysql_type":col.mysql_type,"flags":col.flags,"handle_key":col.handle_key,"value":scalar(&col.value)?}))).collect::<Result<Vec<_>>>()?)})
}
pub(crate) async fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        print!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(args)?;
    let registry = if options.config.registry.is_empty() && options.config.glue.is_none() {
        None
    } else {
        Some(Arc::new(Registry::from_config(&options.config).await?))
    };
    let decoder = Decoder::new(
        options.config,
        options.index,
        registry,
        String::new(),
        options.limit,
    )?;
    decode(
        &mut io::BufReader::new(io::stdin()),
        &mut io::BufWriter::new(io::stdout()),
        decoder,
        options.limit,
    )
    .await
}
pub(super) async fn decode(
    input: &mut impl BufRead,
    output: &mut impl Write,
    mut decoder: Decoder,
    limit: usize,
) -> Result<()> {
    let bound = line_limit(limit)?;
    let mut line = Vec::new();
    let mut number = 0;
    loop {
        line.clear();
        let count = Read::by_ref(input)
            .take(bound as u64)
            .read_until(b'\n', &mut line)?;
        if count == 0 {
            return Ok(());
        }
        number += 1;
        ensure!(
            count < bound,
            "Avro JSONL line {number} exceeds input limit"
        );
        let result:Result<()>=async{
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Record{key:Option<String>,value:Option<String>}
            let record:Record=serde_json::from_slice(&line).context("invalid Avro JSONL envelope")?;
            let key=record.key.map(|s|STANDARD.decode(s).context("invalid base64 key")).transpose()?;
            let value=record.value.map(|s|STANDARD.decode(s).context("invalid base64 value")).transpose()?;
            decoder.add_key_value(key.as_deref(),value.as_deref())?;
            let event=match decoder.has_next()?{
                None=>None,
                Some(MessageType::Resolved)=>Some(json!({"type":"resolved","ts":decoder.next_resolved()?})),
                Some(MessageType::Ddl)=>{let mut event=serde_json::to_value(decoder.next_ddl()?)?;event["type"]=json!("ddl");Some(event)},
                Some(MessageType::Row)=>{
                    decoder.next_dml().await?.materialize()?.map(|event|->Result<Value>{Ok(json!({"type":"row","table_id":event.table_id,"schema":event.schema,"table":event.table,"start_ts":event.start_ts,"commit_ts":event.commit_ts,"kind":event.kind,"columns":columns(&event.columns)?,"before":columns(&event.before)?,"checksum":event.checksum,"table_info":event.table_info()}))}).transpose()?
                }
            };
            if let Some(event)=event{serde_json::to_writer(&mut *output,&event)?;output.write_all(b"\n")?;}
            output.flush()?;Ok(())
        }.await;
        result.with_context(|| format!("Avro JSONL line {number}"))?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalid_options_are_rejected_before_registry_access() {
        for args in [
            vec!["--unknown", "1"],
            vec!["--extension", "yes"],
            vec!["--watermark"],
            vec!["--max-message-bytes", "0"],
            vec!["--index", "-1"],
            vec!["--extension", "true", "--extension", "false"],
        ] {
            assert!(
                Options::parse(&args.into_iter().map(str::to_owned).collect::<Vec<_>>()).is_err()
            );
        }
    }
    #[tokio::test]
    async fn completed_lines_remain_available_after_invalid_third_record() {
        let decoder = Decoder::new(Config::default(), 0, None, String::new(), 4096).unwrap();
        let marker = |ts: u64| {
            let mut bytes = vec![2];
            bytes.extend(ts.to_be_bytes());
            serde_json::to_string(&json!({"value":STANDARD.encode(bytes)})).unwrap()
        };
        let input = format!("{}\n{}\n{{bad\n", marker(91), marker(u64::MAX));
        let mut output = Vec::new();
        let error = decode(&mut io::Cursor::new(input), &mut output, decoder, 4096)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("line 3"));
        let events = output
            .split(|b| *b == b'\n')
            .filter(|b| !b.is_empty())
            .map(|b| serde_json::from_slice::<Value>(b).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            events,
            vec![
                json!({"type":"resolved","ts":91}),
                json!({"type":"resolved","ts":u64::MAX})
            ]
        );
    }
}
