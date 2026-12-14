use super::*;
use anyhow::bail;
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use sqlx::mysql::MySqlPoolOptions;
use std::io::{self, BufRead, Read, Write};
use std::time::Duration;

const DEFAULT_LIMIT: usize = 64 * 1024 * 1024;
const USAGE: &str = "Decode Canal JSONL records from stdin\n\nUsage:\n  ticdc-rs decode-canal [--compression none|snappy|lz4] [--extension true|false]\n    [--claim-storage STORAGE_URI] [--claim-raw-value true|false]\n    [--upstream MYSQL_URI] [--max-message-bytes N]\n\nInput: one JSON object per line with a base64 value and optional base64 key.\nOutput: one typed row, DDL, or resolved event per line.\nFloats include their IEEE bits; NaN and infinities use NaN, +Inf, or -Inf.\nThe default message/decompressed/external/snapshot value limit is 64 MiB.\nThe JSONL line limit is twice that limit plus 1024 bytes.\nHandle-key-only rows are partial unless an upstream snapshot is configured.\nClaim references are read from the configured storage root.\n";

struct Options {
    compression: Compression,
    extension: bool,
    claim: Option<crate::claim_check::Spec>,
    upstream: Option<String>,
    limit: usize,
}
impl Options {
    fn parse(args: &[String]) -> Result<Self> {
        let mut compression = None;
        let mut extension = None;
        let mut storage = None;
        let mut raw = None;
        let mut upstream = None;
        let mut limit = None;
        for pair in args.chunks(2) {
            ensure!(pair.len() == 2, "Canal option requires a value");
            let slot = match pair[0].as_str() {
                "--compression" => &mut compression,
                "--extension" => &mut extension,
                "--claim-storage" => &mut storage,
                "--claim-raw-value" => &mut raw,
                "--upstream" => &mut upstream,
                "--max-message-bytes" => &mut limit,
                other => bail!("unknown Canal option {other}"),
            };
            ensure!(
                slot.replace(pair[1].clone()).is_none(),
                "duplicate Canal option {}",
                pair[0]
            );
        }
        let compression = match compression.as_deref().unwrap_or("none") {
            "none" => Compression::None,
            "snappy" => Compression::Snappy,
            "lz4" => Compression::Lz4,
            other => bail!("unknown Canal compression {other}"),
        };
        let boolean = |value: Option<String>, default| -> Result<bool> {
            match value.as_deref() {
                None => Ok(default),
                Some("true") => Ok(true),
                Some("false") => Ok(false),
                _ => bail!("Canal boolean option requires true or false"),
            }
        };
        let extension = boolean(extension, true)?;
        ensure!(
            storage.is_some() || raw.is_none(),
            "--claim-raw-value requires --claim-storage"
        );
        let raw_value = boolean(raw, false)?;
        let claim = storage.map(|storage_uri| crate::claim_check::Spec {
            storage_uri,
            raw_value,
        });
        if let Some(spec) = &claim {
            spec.validate()?;
        }
        let limit = limit
            .map(|value| value.parse::<usize>())
            .transpose()?
            .unwrap_or(DEFAULT_LIMIT);
        line_limit(limit)?;
        Ok(Self {
            compression,
            extension,
            claim,
            upstream,
            limit,
        })
    }
}
fn line_limit(limit: usize) -> Result<usize> {
    ensure!(limit > 0, "Canal message limit must be positive");
    limit
        .checked_mul(2)
        .and_then(|n| n.checked_add(1025))
        .context("Canal message limit is too large")
}

pub(crate) async fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        print!("{USAGE}");
        return Ok(());
    }
    let options = Options::parse(args)?;
    let claims = match options.claim {
        Some(spec) => Some(Arc::new(
            crate::claim_check::Reader::open(spec, options.limit).await?,
        )),
        None => None,
    };
    let pool = options
        .upstream
        .as_deref()
        .map(|uri| {
            MySqlPoolOptions::new()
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
        options.extension,
        options.compression,
        options.limit,
        SharedTables::default(),
        claims,
        upstream,
    )?;
    let mut input = io::BufReader::new(io::stdin());
    let mut output = io::BufWriter::new(io::stdout());
    let result = decode(&mut input, &mut output, decoder, options.limit).await;
    if let Some(pool) = pool {
        pool.close().await;
    }
    result
}

pub(super) async fn decode(
    input: &mut impl BufRead,
    output: &mut impl Write,
    mut decoder: Decoder,
    limit: usize,
) -> Result<()> {
    let line_limit = line_limit(limit)?;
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
            "Canal JSONL line {number} exceeds input limit"
        );
        let result: Result<()> = async {
            #[derive(Deserialize)]
            struct Record {
                key: Option<String>,
                value: String,
            }
            let record: Record = serde_json::from_slice(&line).context("invalid JSONL envelope")?;
            let key = STANDARD
                .decode(record.key.unwrap_or_default())
                .context("invalid base64 key")?;
            let value = STANDARD
                .decode(record.value)
                .context("invalid base64 value")?;
            ensure!(
                key.len()
                    .checked_add(value.len())
                    .is_some_and(|n| n <= limit),
                "Canal record exceeds message limit"
            );
            decoder.add_key_value(&key, &value)?;
            while let Some(kind) = decoder.has_next()? {
                match kind {
                    MessageType::Row => output::row(
                        output,
                        &decoder.next_dml_message()?.materialize_async().await?,
                    )?,
                    MessageType::Ddl => output::ddl(output, &decoder.next_ddl_event()?)?,
                    MessageType::Resolved => {
                        output::resolved(output, decoder.next_resolved_event()?)?
                    }
                }
            }
            // Publish each input record before waiting for the next stdin line.
            output.flush()?;
            Ok(())
        }
        .await;
        result.with_context(|| format!("Canal JSONL line {number}"))?;
    }
    output.flush()?;
    Ok(())
}
