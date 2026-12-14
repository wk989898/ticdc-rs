use super::*;
use std::io::{self, Read, Write};
const LIMIT: usize = 64 * 1024 * 1024;

pub(crate) fn command(args: &[String]) -> Result<()> {
    if args == ["--help"] || args == ["-h"] {
        println!("Decode TiCDC CSV from stdin\n\nUsage:\n  ticdc-rs decode-csv --table-info TABLE.json --schema DATABASE [--config CSV.json]\n\nTABLE.json contains the source TiDB TableInfo. CSV.json accepts CSV options\nwith defaults: delimiter, quote, null, include_commit_ts, output_old_value,\nbinary_encoding_method, output_field_header, and terminator.\nThe default terminator is CRLF. Output is one typed row per JSON line.\nNon-finite floats keep their type and use string values NaN, +Inf, or -Inf.\nEach record and metadata/config file is limited to 64 MiB.");
        return Ok(());
    }
    let mut metadata = None;
    let mut schema = None;
    let mut config = None;
    for pair in args.chunks(2) {
        ensure!(pair.len() == 2, "CSV option requires a value");
        let slot = match pair[0].as_str() {
            "--table-info" => &mut metadata,
            "--schema" => &mut schema,
            "--config" => &mut config,
            other => bail!("unknown CSV option {other}"),
        };
        ensure!(
            slot.replace(pair[1].clone()).is_none(),
            "duplicate CSV option {}",
            pair[0]
        );
    }
    let info: Value =
        serde_json::from_slice(&read_file(&metadata.context("--table-info is required")?)?)?;
    let schema = schema.context("--schema is required")?;
    let (config, terminator) = options(config.as_deref())?;
    decode(
        io::stdin().lock(),
        &mut io::stdout().lock(),
        config,
        info,
        &schema,
        &terminator,
        LIMIT,
    )
}
fn read_file(path: &str) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    std::fs::File::open(path)?
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut raw)?;
    ensure!(
        raw.len() <= LIMIT,
        "CSV configuration/metadata exceeds limit"
    );
    Ok(raw)
}
pub(super) fn options(path: Option<&str>) -> Result<(Config, String)> {
    let mut base = serde_json::to_value(Config::default())?;
    let mut terminator = "\r\n".to_owned();
    if let Some(path) = path {
        let mut raw: Value = serde_json::from_slice(&read_file(path)?)?;
        let map = raw
            .as_object_mut()
            .context("CSV configuration must be an object")?;
        if let Some(value) = map.remove("terminator") {
            terminator = value
                .as_str()
                .context("CSV terminator must be a string")?
                .to_owned();
        }
        for (key, value) in map {
            base[key.as_str()] = value.clone();
        }
    }
    Ok((serde_json::from_value(base)?, terminator))
}
pub(super) fn decode(
    input: impl BufRead,
    output: &mut impl Write,
    config: Config,
    table_info: Value,
    schema: &str,
    terminator: &str,
    limit: usize,
) -> Result<()> {
    let mut decoder = Decoder::new(config, table_info, schema, input, terminator, limit)?;
    while decoder.has_next()? {
        serde_json::to_writer(&mut *output, &decoder.next_message()?.materialize()?)?;
        output.write_all(b"\n")?;
    }
    output.flush()?;
    Ok(())
}
