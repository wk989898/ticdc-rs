//! A TiDB transaction pins its information schema. Compare the complete,
//! freshly rendered target DDL in that transaction with a known-good pair.
//! Never infer compatibility from a timer or the upstream schema alone.
use super::Pool;
use crate::codec::Table;
use anyhow::Result;
use sqlx::MySqlConnection;

pub(super) struct Validated {
    version: String,
    target: String,
    source: String,
    ddl: [u8; 32],
}

impl Validated {
    fn matches(&self, table: &Table, version: &str, ddl: &[u8]) -> bool {
        self.version == version
            && self.target == table.target_qualified()
            && self.source == table.fingerprint
            && self.ddl == ddl
    }
}

impl Pool {
    pub(crate) async fn validate_span(
        &self,
        down: &mut MySqlConnection,
        table: &Table,
    ) -> Result<()> {
        let version = down.server_version_text();
        if !version.contains("TiDB")
            || !table.present()
            || table.partition.is_some()
            || table.filtered_data
            || table.columns.iter().any(|c| c.generated())
            || table.fingerprint.len() > 64 * 1024
        {
            return crate::ddl::validate(down, table).await;
        }
        let Some(ddl) = crate::sql_batch::ordered_validation::definition(down, table).await? else {
            return crate::ddl::validate(down, table).await;
        };
        if self
            .validated
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|prior| prior.matches(table, down.server_version_text(), &ddl))
        {
            log::debug!("matched validated TiDB target {}", table.target_qualified());
            return Ok(());
        }
        crate::ddl::validate(down, table).await?;

        *self.validated.lock().unwrap() = Some(Validated {
            version: down.server_version_text().to_owned(),
            target: table.target_qualified().to_owned(),
            source: table.fingerprint.clone(),
            ddl,
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_requires_the_same_source_target_version_and_ddl() {
        let mut table = Table::absent("db", "t");
        table.fingerprint = "schema1".to_owned();
        let validated = Validated {
            version: "TiDB v1".into(),
            target: table.target_qualified().into(),
            source: table.fingerprint.clone(),
            ddl: [1; 32],
        };
        assert!(validated.matches(&table, "TiDB v1", &[1; 32]));
        assert!(!validated.matches(&table, "TiDB v2", &[1; 32]));
        assert!(!validated.matches(&table, "TiDB v1", &[2; 32]));
        let mut other = Table::absent("db", "other");
        other.fingerprint = table.fingerprint.clone();
        assert!(!validated.matches(&other, "TiDB v1", &[1; 32]));
        table.fingerprint = "schema2".to_owned();
        assert!(!validated.matches(&table, "TiDB v1", &[1; 32]));
    }
}
