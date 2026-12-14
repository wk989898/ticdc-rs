//! Native CSV header bytes are raw field names, independent of row quoting.
pub(super) fn encode<'a>(
    enabled: bool,
    include_commit_ts: bool,
    output_old_value: bool,
    delimiter: &str,
    terminator: &str,
    columns: impl IntoIterator<Item = &'a str>,
) -> Vec<u8> {
    if !enabled {
        return Vec::new();
    }
    let mut fields = vec![
        "ticdc-meta$operation",
        "ticdc-meta$table",
        "ticdc-meta$schema",
    ];
    if include_commit_ts {
        fields.push("ticdc-meta$commit-ts");
    }
    if output_old_value {
        fields.push("ticdc-meta$is-update");
    }
    fields.extend(columns);
    let mut bytes = fields.join(delimiter).into_bytes();
    bytes.extend_from_slice(terminator.as_bytes());
    bytes
}

#[cfg(test)]
#[path = "header/tests.rs"]
mod tests;
