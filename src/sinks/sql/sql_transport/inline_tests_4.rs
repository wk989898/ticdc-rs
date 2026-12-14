#[cfg(test)]
pub(crate) fn observe_original_mounter_parameter(
    column: &Column,
    literal: &str,
) -> Result<serde_json::Value> {
    use serde_json::json;
    let mut parameters = Parameters::default();
    let template = parameters.value(column, literal)?;
    let [argument] = parameters.args.as_slice() else {
        anyhow::bail!("original scalar default must bind exactly one argument");
    };
    Ok(match argument {
        Arg::Null => json!({"kind":"nil","value":null}),
        Arg::Signed(value) => json!({"kind":"int64","value":value}),
        Arg::Unsigned(value) => json!({"kind":"uint64","value":value}),
        Arg::Float(value) => json!({"kind":"float32","value":value}),
        Arg::Double(value) => json!({"kind":"float64","value":value}),
        Arg::Text(value) => json!({"kind":"string","value":value}),
        Arg::Bytes(value) if column.tp == 245 => {
            ensure!(
                template == "CAST(CONVERT(? USING utf8mb4) AS JSON)",
                "JSON default must retain its UTF-8 JSON cast"
            );
            json!({"kind":"string","value":std::str::from_utf8(value)?})
        }
        Arg::Bytes(value) | Arg::TextBytes(value) => json!({"kind":"[]uint8", "hex":
            value.iter().map(|byte| format!("{byte:02x}")).collect::<String>()}),
    })
}
