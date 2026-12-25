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
mod tests {
    use super::*;

    #[test]
    fn original_encode_header_preserves_all_six_go_assertions() {
        let columns = ["col1", "col2"];
        for (commit, old, delimiter, terminator, expected) in [
            (true, true, " ", "", "ticdc-meta$operation ticdc-meta$table ticdc-meta$schema ticdc-meta$commit-ts ticdc-meta$is-update col1 col2"),
            (true, false, " ", "", "ticdc-meta$operation ticdc-meta$table ticdc-meta$schema ticdc-meta$commit-ts col1 col2"),
            (false, false, " ", "", "ticdc-meta$operation ticdc-meta$table ticdc-meta$schema col1 col2"),
            (false, false, ",", "", "ticdc-meta$operation,ticdc-meta$table,ticdc-meta$schema,col1,col2"),
            (false, false, ",", "\n", "ticdc-meta$operation,ticdc-meta$table,ticdc-meta$schema,col1,col2\n"),
        ] {
            assert_eq!(encode(true, commit, old, delimiter, terminator, columns), expected.as_bytes());
        }
        assert!(encode(false, false, false, ",", "\n", columns).is_empty());
    }
}
