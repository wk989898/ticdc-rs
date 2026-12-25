//! Native URI overrides apply only to the two recognized transaction modes.
use anyhow::{Context, Result};

const PROJECTED: &str = "__ticdc_rs_mysql_tidb-txn-mode";

pub(crate) fn mode(uri: &str) -> Result<String> {
    let uri = crate::compat::uri::Uri::parse(uri)?;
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
    raw: &crate::compat::uri::Uri,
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
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-txn-mode-reference.json"
        ))
        .unwrap()
    }

    fn replica(nested: &Value) -> Value {
        if nested.is_null() {
            json!({})
        } else {
            json!({"sink":{"mysql_config":{"tidb_txn_mode":nested}}})
        }
    }

    #[test]
    fn transaction_modes_preserve_uri_and_pointer_precedence() {
        let fixture = fixture();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 55);
        for case in cases {
            let projected =
                crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica(&case["nested"]))
                    .unwrap();
            assert_eq!(
                mode(&projected).unwrap(),
                case["mode"].as_str().unwrap(),
                "{case}"
            );
            assert!(!crate::sql_sink::driver_uri(&projected)
                .unwrap()
                .contains("tidb-txn-mode"));
        }
    }

    #[tokio::test]
    async fn typed_transaction_mode_config_is_admitted_from_json_and_toml() {
        let uri = "mysql://root@localhost/?tidb-txn-mode=invalid";
        for nested in ["", "optimistic", "pessimistic", "invalid"] {
            let input = json!({"sink_uri":uri,"replica_config":replica(&json!(nested))});
            let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            crate::native_create::runtime_guard(&prepared.replica, uri)
                .await
                .unwrap();
            let projected = crate::sql_batch::project(uri, &prepared.replica).unwrap();
            assert_eq!(mode(&projected).unwrap(), nested);
            let text = format!("[sink.mysql-config]\ntidb-txn-mode=\"{nested}\"\n");
            let toml = crate::native_toml::replica(&text).unwrap();
            assert_eq!(
                mode(&crate::sql_batch::project(uri, &toml).unwrap()).unwrap(),
                nested
            );
        }
    }

    async fn identity(connection: &mut sqlx::MySqlConnection) -> sqlx::Result<(u64, String)> {
        use sqlx::Row as _;
        let row =
            sqlx::Executor::fetch_one(connection, "SELECT CONNECTION_ID(),@@SESSION.tidb_txn_mode")
                .await?;
        Ok((row.try_get(0)?, row.try_get(1)?))
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_TXN_MODE_LIVE_TARGET"]
    async fn actual_sink_witness_and_registry_connections_apply_txn_mode() -> anyhow::Result<()> {
        use sqlx::{Connection, Executor};
        let target = std::env::var("SQL_TXN_MODE_LIVE_TARGET")?;
        let mut control =
            sqlx::MySqlConnection::connect(&crate::sql_sink::driver_uri(&target)?).await?;
        // The quota observer must not consume the statements it measures.
        control.enable_parameter_interpolation(true);
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut control)
            .await?;
        anyhow::ensure!(
            version.contains("TiDB-v8.5.8"),
            "unexpected private SQL service"
        );
        let cluster: String = sqlx::query_scalar(
            "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
        )
        .fetch_one(&mut control)
        .await?;
        control
            .execute("SET GLOBAL tidb_txn_mode='pessimistic'")
            .await?;
        let previous_limit: i64 =
            sqlx::query_scalar("SELECT CAST(@@GLOBAL.max_prepared_stmt_count AS SIGNED)")
                .fetch_one(&mut control)
                .await?;
        control
            .execute("SET GLOBAL max_prepared_stmt_count=0")
            .await?;
        let fixture = fixture();
        let mut observations = Vec::new();
        let mut negatives = Vec::new();
        // Original cases cover defaults, both modes, invalid/empty URI,
        // explicit empty/invalid pointers, duplicate order and non-UTF-8 URI.
        for index in [0, 1, 3, 4, 10, 14, 18, 19, 35, 38, 43, 48, 54] {
            let case = &fixture["cases"][index];
            let original = crate::compat::uri::Uri::parse(case["uri"].as_str().unwrap())?;
            let mut url = reqwest::Url::parse(&target)?;
            url.set_query(Some(&original.raw_query));
            let projected = crate::sql_batch::project(url.as_str(), &replica(&case["nested"]))?;
            let configured = case["mode"]
                .as_str()
                .context("reference transaction mode")?;
            anyhow::ensure!(
                mode(&projected)? == configured,
                "live case projection differs"
            );
            if configured == "invalid" {
                for witness in [false, true] {
                    let opened = if witness {
                        crate::sql_sink::connect_witness(&projected).await
                    } else {
                        crate::sql_sink::connect(&projected).await
                    };
                    let error = match opened {
                        Ok(connection) => {
                            connection.close().await?;
                            anyhow::bail!("invalid mode accepted")
                        }
                        Err(error) => error,
                    };
                    let database = error
                        .as_database_error()
                        .context("invalid mode did not reach SQL validation")?;
                    anyhow::ensure!(
                        database.message().contains("tidb_txn_mode"),
                        "unexpected invalid-mode error: {error}"
                    );
                    negatives.push(json!({"index":index,"witness":witness,"database_error":database.message(),"rejected":true}));
                }
                continue;
            }
            let expected = if configured.is_empty() {
                "pessimistic"
            } else {
                configured
            };
            for witness in [false, true] {
                let mut connection = if witness {
                    crate::sql_sink::connect_witness(&projected).await?
                } else {
                    crate::sql_sink::connect(&projected).await?
                };
                let (id, actual) = identity(&mut connection).await?;
                anyhow::ensure!(
                    actual == expected,
                    "physical session ignored configured transaction mode"
                );
                observations.push(json!({"index":index,"path":if witness {"witness"} else {"sink"},"connection_id":id,"configured":configured,"mode":actual}));
                connection.close().await?;
            }
            let pool = crate::sql_session::registry_pool(&projected, "txn-mode-live", None).await?;
            let mut connection = pool.acquire().await?;
            let (first, actual) = identity(&mut connection).await?;
            anyhow::ensure!(
                actual == expected,
                "registry session ignored configured mode"
            );
            observations.push(json!({"index":index,"path":"registry","connection_id":first,"configured":configured,"mode":actual}));
            connection.detach().close().await?;
            let mut replacement = pool.acquire().await?;
            let (id, actual) = identity(&mut replacement).await?;
            anyhow::ensure!(
                id != first && actual == expected,
                "replacement registry session lost configured mode"
            );
            observations.push(json!({"index":index,"path":"registry_replacement","connection_id":id,"replaced_connection_id":first,"configured":configured,"mode":actual}));
            drop(replacement);
            pool.close().await;
        }
        let retained: Option<(String, String)> =
            sqlx::query_as("SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'")
                .fetch_optional(&mut control)
                .await?;
        let retained = retained
            .map(|(_, value)| value.parse::<u64>())
            .transpose()?;
        if let Some(count) = retained {
            anyhow::ensure!(
                count == 0,
                "session initialization retained prepared statements"
            );
        }
        control
            .execute(format!("SET GLOBAL max_prepared_stmt_count={previous_limit}").as_str())
            .await?;
        control.close().await?;
        anyhow::ensure!(
            observations.len() == 44 && negatives.len() == 4,
            "incomplete live connection scope"
        );
        println!(
            "SQL_TXN_MODE_LIVE {}",
            json!({"completed":true,"server_version":version,"cluster_id":cluster,"observations":observations,"negative_controls":negatives,"prepared_statement_limit_during_connections":0,"retained_prepared_statements":retained,"prepared_statement_counter_available":retained.is_some(),"restored_prepared_statement_limit":previous_limit,"full_goal_complete":false})
        );
        Ok(())
    }
}
