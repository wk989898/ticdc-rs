//! Native BDR excludes replicated DML while still observing every schema job.
use crate::codec::Table;
use anyhow::{ensure, Result};
use serde_json::Value;

pub(crate) fn skip_ddl(enabled: bool, job: &Value) -> bool {
    enabled && job["bdr_role"].as_str() != Some("primary")
}

pub(crate) fn filter_loop(enabled: bool, tables: &[&Table]) -> Result<bool> {
    if !enabled {
        return Ok(false);
    }
    let jobs = tables
        .iter()
        .filter(|table| table.db == "mysql" && table.name == "tidb_ddl_job")
        .count();
    // Managed log-service subscriptions have one table per path. Mixing a
    // filtered data range with the unfiltered job range would lose schema jobs.
    ensure!(
        jobs == 0 || jobs == tables.len(),
        "BDR data and DDL jobs require separate source subscriptions"
    );
    Ok(jobs == 0)
}

// A checkpoint catalog may lag DDL that the primary has already executed.
// This is a retry signal, never evidence that target validation succeeded.
#[derive(Debug)]
pub(crate) struct Catchup(String);
impl std::fmt::Display for Catchup {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(&self.0)
    }
}
impl std::error::Error for Catchup {}

fn same_table(before: &Table, mut current: Table) -> Result<Table> {
    ensure!(
        before.present()
            && current.id == before.id
            && current.db == before.db
            && current.name == before.name,
        "BDR source table identity changed during schema catchup"
    );
    current.set_target(crate::table_route::Name::new(
        before.target_db(),
        before.target_name(),
    ))?;
    Ok(current)
}

pub(crate) async fn validate_schema(
    down: &mut sqlx::MySqlConnection,
    feed: &str,
    table: &Table,
    control: &crate::worker::Control,
) -> Result<()> {
    if control.native_sql() {
        crate::ddl::validate(down, table).await
    } else {
        crate::ddl_job::validate(down, feed, table).await
    }
}

pub(crate) async fn validate_target(
    down: &mut sqlx::MySqlConnection,
    feed: &str,
    table: &Table,
    control: &crate::worker::Control,
) -> Result<()> {
    match validate_schema(down, feed, table, control).await {
        Ok(()) => Ok(()),
        Err(error) if control.bdr_mode => {
            validate_later_target(down, feed, table, control, error).await
        }
        Err(error) => Err(error),
    }
}

pub(crate) async fn validate_later_target(
    down: &mut sqlx::MySqlConnection,
    feed: &str,
    before: &Table,
    control: &crate::worker::Control,
    original: anyhow::Error,
) -> Result<()> {
    let result: Result<()> = async {
        let mut url = reqwest::Url::parse(&control.source_status)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid BDR Source status URL"))?
            .clear()
            .extend(["schema", &before.db, &before.name]);
        let http = control
            .tls
            .http()
            .timeout(std::time::Duration::from_secs(5))
            .build()?;
        let current = Table::load_mode(
            &http,
            url.as_str(),
            &before.db,
            &before.name,
            before.force_replicate,
        )
        .await?;
        let current = same_table(before, current)?;
        validate_schema(down, feed, &current, control).await?;
        log::info!(
            "BDR target matches current Source schema beyond checkpoint catalog table={}",
            before.qualified
        );
        Ok(())
    }
    .await;
    result.map_err(|error|Catchup(format!("BDR schema propagation pending for {}: checkpoint schema: {original:#}; current Source schema: {error:#}",before.qualified)).into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use serde_json::json;

    #[test]
    fn only_primary_ddl_is_delivered_in_bdr_and_classic_delivery_is_unchanged() {
        for role in [Value::Null, json!(""), json!("secondary"), json!("primary")] {
            let job = json!({"bdr_role":role});
            assert!(!skip_ddl(false, &job));
            assert_eq!(skip_ddl(true, &job), role != "primary");
        }
        assert!(skip_ddl(true, &json!({})));
    }

    #[test]
    fn user_data_is_filtered_but_schema_jobs_remain_unfiltered() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let user = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let mut jobs = user.clone();
        jobs.db = "mysql".into();
        jobs.name = "tidb_ddl_job".into();
        assert!(filter_loop(true, &[&user]).unwrap());
        assert!(!filter_loop(true, &[&jobs]).unwrap());
        assert!(filter_loop(true, &[&jobs, &user]).is_err());
        assert!(!filter_loop(false, &[&jobs, &user]).unwrap());
    }

    #[test]
    fn catchup_requires_the_same_source_identity_and_preserves_target_routing() {
        let schema: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/force-keyless-schema.json"
        ))
        .unwrap();
        let mut before = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        before
            .set_target(crate::table_route::Name::new("destination", "renamed"))
            .unwrap();
        let current = Table::from_value_mode(&schema, "test", "t", true).unwrap();
        let accepted = same_table(&before, current.clone()).unwrap();
        assert_eq!(accepted.target_db(), "destination");
        assert_eq!(accepted.target_name(), "renamed");
        let mut other = current.clone();
        other.id += 1;
        assert!(same_table(&before, other).is_err());
        let mut other = current;
        other.db = "other".into();
        assert!(same_table(&before, other).is_err());
        assert!(!anyhow::Error::new(Catchup("not caught up".into())).is::<crate::ddl::Fatal>());
        assert!(
            crate::ddl::validation_error("worker target", Catchup("pending".into()).into())
                .is::<Catchup>()
        );
    }

    #[test]
    fn filter_loop_uses_the_native_kvproto_field_twelve() {
        let request = crate::cdcpb::ChangeDataRequest {
            filter_loop: true,
            ..Default::default()
        };
        assert_eq!(request.encode_to_vec(), [0x60, 1]);
        assert!(
            crate::cdcpb::ChangeDataRequest::decode(&[0x60, 1][..])
                .unwrap()
                .filter_loop
        );
    }
}
