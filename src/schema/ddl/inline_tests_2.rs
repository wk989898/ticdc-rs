#[cfg(test)]
pub(crate) async fn validate_indexes_with_version(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &std::collections::HashSet<String>,
) -> (Option<String>, Result<()>) {
    let (observed, result) = validate_indexes_with_jobs(down, table, ignored, false).await;
    (observed.version, result)
}
