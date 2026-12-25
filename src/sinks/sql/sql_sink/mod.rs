//! Native MySQL-compatible URI projection onto the SQL worker connection.
use anyhow::{ensure, Context, Result};
use sqlx::MySqlConnection;

mod metadata_txn;
mod session_variables;
#[cfg(test)]
mod original_uri_tests;
#[cfg(test)]
mod session_defaults_test;
mod txn_mode;
pub(crate) use metadata_txn::begin as begin_metadata;
pub(crate) use txn_mode::{mode as transaction_mode, project as project_transaction_mode};

/// Native duration strings are parsed before constructing SQLx options.
pub(crate) fn driver_uri(uri: &str) -> Result<String> {
    let mut url = reqwest::Url::parse(uri)?;
    let pairs = url
        .query_pairs()
        .filter(|(k, _)| {
            !crate::sql_batch::option(k)
                && !matches!(
                    k.as_ref(),
                    "read-timeout"
                        | "time-zone"
                        | "tidb-txn-mode"
                        | "has-vector-type"
                        | "safe-mode"
                        | "enable-ddl-ts"
                        | "ssl-ca"
                        | "ssl-cert"
                        | "ssl-key"
                )
        })
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect::<Vec<_>>();
    url.set_query(None);
    url.query_pairs_mut().extend_pairs(pairs);
    Ok(url.into())
}

pub(crate) fn safe_mode(uri: &str) -> Result<bool> {
    let url = reqwest::Url::parse(uri)?;
    let value = url
        .query_pairs()
        .find(|(k, _)| k == "safe-mode")
        .map(|(_, v)| v.into_owned())
        .unwrap_or_default();
    match value.as_str() {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "" | "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => anyhow::bail!("invalid safe-mode boolean"),
    }
}
fn decoded_password(uri: &str) -> Option<String> {
    use base64::Engine;
    let uri = reqwest::Url::parse(uri).ok()?;
    let encoded = percent_encoding::percent_decode_str(uri.password()?)
        .decode_utf8()
        .ok()?;
    let input = encoded
        .bytes()
        .filter(|c| !matches!(c, b'\r' | b'\n'))
        .collect::<Vec<_>>();
    let decoder = base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
    );
    let decoded = decoder.decode(input).ok()?;
    if decoded == encoded.as_bytes() {
        return None;
    }
    String::from_utf8(decoded).ok()
}
/// Match native GetTestDB: try the exact password first, and retry base64 only
/// for MySQL access-denied (1045). Network/TLS/other database errors are final.
async fn connect_resolved(
    uri: &str,
) -> std::result::Result<(sqlx::MySqlConnection, sqlx::mysql::MySqlConnectOptions), sqlx::Error> {
    use sqlx::ConnectOptions;
    let options: sqlx::mysql::MySqlConnectOptions = driver_uri(uri)
        .map_err(|e| sqlx::Error::Configuration(e.into()))?
        .parse()?;
    let options =
        crate::sql_tls::options(uri, options).map_err(|e| sqlx::Error::Configuration(e.into()))?;
    let options = crate::sql_timeout::Spec::parse(uri)
        .map_err(|error| sqlx::Error::Configuration(error.into()))?
        .options(options)
        .found_rows(false)
        .statement_cache_capacity(16 * 1024)
        .parameter_interpolation(false);
    // SQLx otherwise replaces the server's session zone with UTC during the
    // handshake. Observe that inherited zone before normalizing row delivery.
    match options.clone().timezone(None).connect().await {
        Ok(connection) => Ok((connection, options)),
        Err(error) => {
            let denied = error
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .is_some_and(|e| e.number() == 1045);
            if denied {
                if let Some(password) = decoded_password(uri) {
                    let options = options.password(&password);
                    return Ok((options.clone().timezone(None).connect().await?, options));
                }
            }
            Err(error)
        }
    }
}
/// A witness only reads and updates metadata with integer/string values. Open
/// a fresh physical session with the same credentials, TLS and timeouts, and
/// disable external snapshot reads before any metadata query. DML-specific
/// time-zone, vector and prepared-statement settings are unnecessary here.
pub(crate) async fn connect_witness(uri: &str) -> sqlx::Result<sqlx::MySqlConnection> {
    let mode = transaction_mode(uri).map_err(|error| sqlx::Error::Configuration(error.into()))?;
    let mut connection = connect_resolved(uri).await?.0;
    write_session(&mut connection, &mode).await?;
    connection.enable_parameter_interpolation(true);
    Ok(connection)
}

pub(crate) async fn connect(uri: &str) -> std::result::Result<sqlx::MySqlConnection, sqlx::Error> {
    let mode = transaction_mode(uri).map_err(|error| sqlx::Error::Configuration(error.into()))?;
    let zone = crate::sql_timestamp::sink_zone(uri)
        .map_err(|error| sqlx::Error::Configuration(error.into()))?;
    let mut connection = connect_resolved(uri).await?.0;
    write_session(&mut connection, &mode).await?;
    use sqlx::Row;
    let max = sqlx::Executor::fetch_one(
        &mut connection,
        "SELECT CAST(@@global.max_prepared_stmt_count AS SIGNED)",
    )
    .await
    .and_then(|row| row.try_get::<i64, _>(0));
    let cache = crate::sql_transport::Spec::parse(uri)
        .map_err(|error| sqlx::Error::Configuration(error.into()))?
        .cache;
    if cache {
        max?;
    }
    // Native GenerateDSN always enables interpolation for ordinary bound
    // queries. DML uses explicit owned statements independently of this flag;
    // metadata must not consume the DML pool's server statement quota.
    connection.enable_parameter_interpolation(true);
    crate::vector::configure(&mut connection, uri)
        .await
        .map_err(|e| sqlx::Error::Configuration(e.into()))?;
    let explicit = reqwest::Url::parse(uri)
        .map_err(|error| sqlx::Error::Configuration(error.into()))?
        .query_pairs()
        .any(|(key, value)| key == "time-zone" && !value.is_empty());
    let session_zone: String = if explicit {
        crate::sql_timestamp::sql_zone(zone).into()
    } else {
        sqlx::query_scalar("SELECT @@SESSION.time_zone")
            .fetch_one(&mut connection)
            .await?
    };
    // Probe explicit named zones now, so a missing target time-zone table
    // remains an admission error rather than a later DDL failure.
    sqlx::query("SET time_zone=?")
        .bind(&session_zone)
        .execute(&mut connection)
        .await?;
    sqlx::query("SET @ticdc_rs_time_zone=?")
        .bind(zone.name())
        .execute(&mut connection)
        .await?;
    sqlx::query("SET @ticdc_rs_ddl_literal_zone=?, @ticdc_rs_session_time_zone=?")
        .bind(if explicit {
            zone.name()
        } else {
            crate::sql_timestamp::server_zone()
                .map_err(|error| sqlx::Error::Configuration(error.into()))?
                .name()
        })
        .bind(session_zone)
        .execute(&mut connection)
        .await?;
    sqlx::query("SET time_zone='+00:00'")
        .execute(&mut connection)
        .await?;
    Ok(connection)
}
/// Native GenerateDSN disables external snapshot reads on every CDC session,
/// including replacement registry connections. Servers without the TiDB
/// variable return no SHOW row and keep their ordinary MySQL behavior.
pub(crate) async fn write_session(
    connection: &mut sqlx::MySqlConnection,
    mode: &str,
) -> sqlx::Result<()> {
    let variables = session_variables::Variables::probe(connection, mode).await?;
    if variables.external_read {
        // These run before enabling metadata parameter interpolation. Use
        // COM_QUERY directly: TiDB external reads reject prepared SET.
        sqlx::Executor::execute(
            &mut *connection,
            "SET SESSION tidb_enable_external_ts_read=OFF",
        )
        .await?;
    }
    txn_mode::apply(connection, &variables.txn_mode).await?;
    // Native GenerateDSN allows out-of-order foreign-key rows and explicit
    // AUTO_RANDOM values. Placement policies belong to the source cluster.
    sqlx::Executor::execute(&mut *connection, "SET SESSION foreign_key_checks=0").await?;
    for (enabled, statement) in [
        (variables.auto_random, "SET SESSION allow_auto_random_explicit_insert=1"),
        (variables.placement, "SET SESSION tidb_placement_mode='ignore'"),
    ] {
        if enabled {
            sqlx::Executor::execute(&mut *connection, statement).await?;
        }
    }
    // TiDB tags all CDC sink writes, including replacement sessions. BDR
    // subscriptions ask TiKV to filter these tagged transactions.
    let variable = sqlx::Executor::fetch_optional(
        &mut *connection,
        "SHOW SESSION VARIABLES LIKE 'tidb_cdc_write_source'",
    )
    .await?;
    if variable.is_some() {
        sqlx::Executor::execute(&mut *connection, "SET SESSION tidb_cdc_write_source=1").await?;
    }
    // Native GenerateDSN selects READ-COMMITTED on every sink connection.
    // Otherwise a MySQL receipt scan can retain unrelated record/gap locks.
    sqlx::Executor::execute(
        connection,
        format!("SET SESSION {}='READ-COMMITTED'", variables.isolation).as_str(),
    )
    .await?;
    Ok(())
}
/// Resolve an ambiguous base64 password once for a reconnecting registry pool.
pub(crate) async fn pool_options(
    uri: &str,
) -> std::result::Result<sqlx::mysql::MySqlConnectOptions, sqlx::Error> {
    if decoded_password(uri).is_none() {
        let options: sqlx::mysql::MySqlConnectOptions = driver_uri(uri)
            .map_err(|e| sqlx::Error::Configuration(e.into()))?
            .parse()?;
        let options = crate::sql_tls::options(uri, options)
            .map_err(|e| sqlx::Error::Configuration(e.into()))?;
        return Ok(crate::sql_timeout::Spec::parse(uri)
            .map_err(|error| sqlx::Error::Configuration(error.into()))?
            .options(options)
            .found_rows(false)
            .parameter_interpolation(false));
    }
    use sqlx::Connection;
    let (connection, options) = connect_resolved(uri).await?;
    connection.close().await?;
    Ok(options)
}

pub(crate) fn is_sql(uri: &str) -> bool {
    uri.split_once(':').is_some_and(|(scheme, _)| {
        matches!(
            scheme.to_ascii_lowercase().as_str(),
            "mysql" | "mysql+ssl" | "tidb" | "tidb+ssl"
        )
    })
}

pub(crate) fn connection_uri(raw: &str) -> Result<String> {
    let uri = crate::go_uri::Uri::parse(raw)?;
    ensure!(
        matches!(
            uri.scheme.as_str(),
            "mysql" | "mysql+ssl" | "tidb" | "tidb+ssl"
        ),
        "unsupported SQL sink scheme"
    );
    let host = std::str::from_utf8(&uri.host).context("SQL sink host is not UTF-8")?;
    let mut url = reqwest::Url::parse(&format!(
        "mysql://{}",
        if host.is_empty() { "localhost" } else { host }
    ))?;
    if url.port().is_none() {
        url.set_port(Some(4000))
            .map_err(|_| anyhow::anyhow!("invalid SQL sink port"))?;
    }
    let username = uri
        .user
        .as_ref()
        .map(|u| u.username.as_slice())
        .filter(|u| !u.is_empty())
        .unwrap_or(b"root");
    let username = std::str::from_utf8(username).context("SQL sink username is not UTF-8")?;
    let password = uri
        .user
        .as_ref()
        .and_then(|u| u.password.as_deref())
        .unwrap_or_default();
    let password = std::str::from_utf8(password).context("SQL sink password is not UTF-8")?;
    // Native GenBasicDSN interpolates decoded userinfo into the driver's DSN;
    // the driver's first colon is the username/password boundary.
    let (username, password) = if let Some((user, tail)) = username.split_once(':') {
        (user, format!("{tail}:{password}"))
    } else {
        (username, password.to_owned())
    };
    ensure!(
        !username.is_empty(),
        "empty projected SQL username is not yet supported"
    );
    url.set_username(
        &percent_encoding::utf8_percent_encode(username, percent_encoding::NON_ALPHANUMERIC)
            .to_string(),
    )
    .map_err(|_| anyhow::anyhow!("invalid SQL sink username"))?;
    if !password.is_empty() {
        url.set_password(Some(
            &percent_encoding::utf8_percent_encode(&password, percent_encoding::NON_ALPHANUMERIC)
                .to_string(),
        ))
        .map_err(|_| anyhow::anyhow!("invalid SQL sink password"))?;
    }
    // GenBasicDSN ignores the URI path and defaults to root / port 4000. The
    // +ssl schemes do not enable TLS without an ssl-ca parameter in native CDC.
    let timezone = uri.get("time-zone");
    if !timezone.is_empty() {
        let zone = crate::sql_timestamp::zone(std::str::from_utf8(timezone)?)?;
        url.query_pairs_mut().append_pair("time-zone", zone.name());
    }
    if matches!(uri.get("tidb-txn-mode"), b"optimistic" | b"pessimistic") {
        url.query_pairs_mut().append_pair(
            "tidb-txn-mode",
            std::str::from_utf8(uri.get("tidb-txn-mode"))?,
        );
    }
    crate::sql_tls::project(&mut url, &uri, &serde_json::Value::Null)?;
    crate::sql_timeout::Spec::parse(raw)?;
    crate::ddl_ts::enabled(raw)?;
    if safe_mode(raw)? {
        url.query_pairs_mut().append_pair("safe-mode", "true");
    }
    if crate::vector::requested(raw)? {
        url.query_pairs_mut().append_pair("has-vector-type", "true");
    }
    crate::sql_batch::Spec::parse(raw)?;
    crate::sql_transport::Spec::parse(raw)?;
    for name in [
        "max-txn-row",
        "max-multi-update-row",
        "max-multi-update-row-size",
        "batch-dml-enable",
        "where-clause",
        "multi-stmt-enable",
        "cache-prep-stmts",
        "worker-count",
        "transaction-dispatcher-count",
        "read-timeout",
        "write-timeout",
        "timeout",
        "enable-ddl-ts",
    ] {
        if !uri.get(name).is_empty() {
            url.query_pairs_mut()
                .append_pair(name, std::str::from_utf8(uri.get(name))?);
        }
    }
    Ok(url.into())
}

pub(crate) fn check_server_timezone(uri: &str) -> Result<()> {
    let url = reqwest::Url::parse(uri)?;
    if url
        .query_pairs()
        .any(|(key, value)| key == "time-zone" && !value.is_empty())
    {
        let sink = crate::sql_timestamp::sink_zone(uri)?;
        let server = crate::sql_timestamp::server_zone()?;
        ensure!(
            sink == server,
            "the timezone of the TiCDC server and the sink-uri are inconsistent. TiCDC server timezone: {}, sink-uri timezone: {}. Please make sure that the timezone of the TiCDC server, sink-uri and the downstream database are consistent.",
            server.name(),
            sink.name()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod native_tls_projection_tests;

#[cfg(test)]
mod literal_cache_test;

pub(crate) async fn configure_session(down: &mut MySqlConnection) -> Result<()> {
    // TiKV includes the rows changed by upstream FK cascades. Enforcing the
    // same cascade here would apply it twice and make event ordering unsafe.
    sqlx::query("SET SESSION foreign_key_checks=0")
        .execute(&mut *down)
        .await?;
    sqlx::query("SET time_zone='+00:00'")
        .execute(&mut *down)
        .await?;
    let mode: String = sqlx::query_scalar("SELECT @@SESSION.sql_mode")
        .fetch_one(&mut *down)
        .await?;
    let mode = mode
        .split(',')
        .filter(|m| {
            !matches!(
                *m,
                "NO_ZERO_DATE" | "NO_ZERO_IN_DATE" | "NO_BACKSLASH_ESCAPES" | "ANSI_QUOTES"
            )
        })
        .chain(["NO_AUTO_VALUE_ON_ZERO", "ALLOW_INVALID_DATES"])
        .collect::<Vec<_>>()
        .join(",");
    sqlx::query("SET SESSION sql_mode=?")
        .bind(mode)
        .execute(down)
        .await?;
    Ok(())
}
