use super::*;
use std::io::{self, BufRead, Write};

/// Read the JSONL key/value base64 records emitted by kafka-dump and
/// pulsar-dump, and print one typed event per line in record order.
pub(crate) fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        println!("Decode Open Protocol JSONL records from stdin\n\nUsage:\n  ticdc-rs decode-open [--compression none|snappy|lz4]\n\nInput: one JSON object per line with base64 key and value fields.\nOutput: typed row, DDL, or resolved event per line.\nLimit: 64 MiB per record and decompressed value.\nHandle-key-only rows are marked partial. Claim-check records require external reconstruction.");
        return Ok(());
    }
    let compression = match args {
        [] => Compression::None,
        [flag, value] if flag == "--compression" => match value.as_str() {
            "none" => Compression::None,
            "snappy" => Compression::Snappy,
            "lz4" => Compression::Lz4,
            _ => bail!("unknown Open compression {value}"),
        },
        _ => bail!("usage: ticdc-rs decode-open [--compression none|snappy|lz4]"),
    };
    const LIMIT: usize = 64 * 1024 * 1024;
    let stdin = io::stdin();
    let mut input = stdin.lock();
    let stdout = io::stdout();
    let mut output = stdout.lock();
    decode(&mut input, &mut output, compression, LIMIT)
}
pub(super) fn decode(
    input: &mut impl BufRead,
    output: &mut impl Write,
    compression: Compression,
    limit: usize,
) -> Result<()> {
    let mut decoder = Decoder::new(compression, limit)?;
    let mut line = Vec::new();
    let mut number = 0;
    loop {
        line.clear();
        let size = Read::by_ref(input)
            .take((limit * 2 + 1) as u64)
            .read_until(b'\n', &mut line)?;
        if size == 0 {
            break;
        }
        number += 1;
        ensure!(
            size <= limit * 2,
            "Open JSONL input line {number} exceeds limit"
        );
        #[derive(Deserialize)]
        struct Record {
            key: String,
            value: String,
        }
        let record: Record = serde_json::from_slice(&line)
            .with_context(|| format!("invalid Open JSONL line {number}"))?;
        let key = STANDARD.decode(record.key)?;
        let value = STANDARD.decode(record.value)?;
        decoder
            .add_key_value(&key, &value)
            .with_context(|| format!("Open JSONL line {number}"))?;
        while decoder.has_next()?.is_some() {
            serde_json::to_writer(&mut *output, &decoder.next_event()?)?;
            output.write_all(b"\n")?;
        }
    }
    output.flush()?;
    Ok(())
}
