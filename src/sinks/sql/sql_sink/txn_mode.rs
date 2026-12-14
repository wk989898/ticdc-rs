//! Native URI overrides apply only to the two recognized transaction modes.
use anyhow::{Context, Result};

const PROJECTED: &str = "__ticdc_rs_mysql_tidb-txn-mode";

pub(crate) fn mode(uri: &str) -> Result<String> {
    let uri = crate::go_uri::Uri::parse(uri)?;
    let raw = uri.get("tidb-txn-mode");
    if matches!(raw, b"optimistic" | b"pessimistic") {
        return Ok(std::str::from_utf8(raw)?.to_owned());
    }
    // Unlike an empty URI option, an explicit empty replica pointer disables
    // the DSN override and preserves the server's inherited transaction mode.
    match uri
        .query
        .get(PROJECTED.as_bytes())
        .and_then(|values| values.first())
    {
        Some(value) => Ok(std::str::from_utf8(value)?.to_owned()),
        None => Ok("optimistic".to_owned()),
    }
}

pub(crate) fn project(
    url: &mut reqwest::Url,
    raw: &crate::go_uri::Uri,
    replica: &serde_json::Value,
) -> Result<()> {
    let nested = &replica["sink"]["mysql_config"]["tidb_txn_mode"];
    if !nested.is_null() {
        let value = nested
            .as_str()
            .context("configured SQL transaction mode must be a string")?;
        if !matches!(raw.get("tidb-txn-mode"), b"optimistic" | b"pessimistic") {
            url.query_pairs_mut().append_pair(PROJECTED, value);
        }
    }
    Ok(())
}

pub(super) async fn apply(connection: &mut sqlx::MySqlConnection, mode: &str) -> sqlx::Result<()> {
    // write_session passes only a mode returned by the native variable probe.
    if !mode.is_empty() {
        // Session initialization must also work when the downstream permits
        // zero prepared statements. Preserve the driver's typed interpolation
        // and restore the initial connection policy before returning.
        connection.enable_parameter_interpolation(true);
        let result = sqlx::query("SET SESSION tidb_txn_mode=?")
            .bind(mode)
            .execute(&mut *connection)
            .await;
        connection.enable_parameter_interpolation(false);
        result?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "txn_mode/tests.rs"]
mod tests;
