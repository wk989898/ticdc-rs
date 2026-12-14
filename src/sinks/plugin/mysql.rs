use super::{Binding, Plugin, Route};
use anyhow::{ensure, Result};
use async_trait::async_trait;
use serde_json::Value;

pub(super) struct MySql;

#[async_trait]
impl Plugin for MySql {
    fn name(&self) -> &'static str {
        "mysql"
    }

    fn schemes(&self) -> &'static [&'static str] {
        &["mysql", "mysql+ssl", "tidb", "tidb+ssl"]
    }

    fn matches_uri(&self, uri: &str) -> bool {
        crate::sql_sink::is_sql(uri)
    }

    fn bind(&self, uri: &str, routes: Vec<Route>, replica: Option<&Value>) -> Result<Binding> {
        ensure!(routes.is_empty(), "routes require an MQ sink_uri");
        let downstream = match replica {
            Some(replica) => crate::sql_batch::project(uri, replica)?,
            None => crate::sql_sink::connection_uri(uri)?,
        };
        Ok(Binding::Sql(downstream))
    }
    async fn connect_sql(&self, downstream: &str) -> Result<sqlx::MySqlConnection> {
        Ok(crate::sql_sink::connect(downstream).await?)
    }
}
