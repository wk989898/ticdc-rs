use super::*;
use crate::open::decoder::Blocked;
use serde::Serialize;

#[derive(Debug, Serialize)]
pub struct DdlEvent {
    pub commit_ts: u64,
    pub schema: String,
    pub table: String,
    pub query: String,
    pub action: u64,
    pub blocked: Blocked,
    pub extra_schema: Option<String>,
    pub extra_table: Option<String>,
}

impl Decoder {
    pub fn next_ddl_event(&self) -> Result<DdlEvent> {
        let message = self
            .next
            .as_ref()
            .context("call has_next before consuming Canal DDL")?;
        ensure!(
            message.kind() == MessageType::Ddl,
            "Canal message is not DDL"
        );
        let commit_ts = message.commit_ts()?;
        let (action, barrier_query) = action::parse_query(&message.query)?;
        // This shared implementation registers the header's table ID before
        // selecting the source table's barrier for rename/exchange operations.
        let (blocked, extra) = self
            .state
            .tables
            .lock()
            .map_err(|_| anyhow::anyhow!("Canal table state lock poisoned"))?
            .ddl(&message.schema, &message.table, action, &barrier_query)?;
        self.observe_ddl(&message.schema, &message.table, commit_ts)?;
        let (extra_schema, extra_table) = match extra {
            Some((schema, table)) => {
                self.observe_ddl(&schema, &table, commit_ts)?;
                (Some(schema), Some(table))
            }
            None => (None, None),
        };
        Ok(DdlEvent {
            commit_ts,
            schema: message.schema.clone(),
            table: message.table.clone(),
            query: message.query.clone(),
            action,
            blocked,
            extra_schema,
            extra_table,
        })
    }
}

#[cfg(test)]
#[path = "ddl/tests.rs"]
mod tests;
