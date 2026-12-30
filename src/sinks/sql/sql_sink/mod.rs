//! Native MySQL-compatible URI projection onto the SQL worker connection.
use anyhow::{ensure, Context, Result};
use sqlx::MySqlConnection;

mod metadata_txn;
mod session_variables;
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
        (
            variables.auto_random,
            "SET SESSION allow_auto_random_explicit_insert=1",
        ),
        (
            variables.placement,
            "SET SESSION tidb_placement_mode='ignore'",
        ),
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
    let uri = crate::compat::uri::Uri::parse(raw)?;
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
    ]
    .into_iter()
    .chain(crate::sql_batch::COMMIT_OPTIONS)
    {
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

#[cfg(test)]
mod original_uri_tests {
    //! Exact original URI inputs through the real projection and configuration parsers.
    use serde_json::{json, Value};

    #[test]
    fn original_mysql_uri_overrides_preserve_all_eleven_config_inputs() {
        let cases = [
            (
                "mysql://127.0.0.1:3306/",
                json!({
                    "MultiStmtEnable":true,"BatchDMLEnable":true,"CachePrepStmts":true,
                    "EnableDDLTs":true,"HasVectorType":false
                }),
            ),
            (
                "mysql://127.0.0.1:3306/?worker-count=2147483648",
                json!({"WorkerCount":1024}),
            ),
            (
                "mysql://127.0.0.1:3306/?max-txn-row=2147483648",
                json!({"MaxTxnRow":2048}),
            ),
            (
                "mysql://127.0.0.1:3306/?max-multi-update-row=2147483648",
                json!({"MaxMultiUpdateRowCount":256}),
            ),
            (
                "mysql://127.0.0.1:3306/?max-multi-update-row-size=2147483648",
                json!({"MaxMultiUpdateRowSize":8192}),
            ),
            (
                "mysql://127.0.0.1:3306/?tidb-txn-mode=badmode",
                json!({"TidbTxnMode":"optimistic"}),
            ),
            (
                "mysql://127.0.0.1:3306/?multi-stmt-enable=false",
                json!({"MultiStmtEnable":false}),
            ),
            (
                "mysql://127.0.0.1:3306/?batch-dml-enable=false",
                json!({"BatchDMLEnable":false}),
            ),
            (
                "mysql://127.0.0.1:3306/?cache-prep-stmts=false",
                json!({"CachePrepStmts":false}),
            ),
            (
                "mysql://127.0.0.1:3306/?enable-ddl-ts=false",
                json!({"EnableDDLTs":false}),
            ),
            (
                "mysql://127.0.0.1:3306/?has-vector-type=true",
                json!({"HasVectorType":true}),
            ),
        ];
        for (index, (uri, expected)) in cases.into_iter().enumerate() {
            let parsed = crate::compat::uri::Uri::parse(uri).unwrap();
            assert_eq!(parsed.scheme, "mysql");
            let projected =
                crate::sql_batch::project(uri, &json!({"sink":{"tidb_source_id":1}})).unwrap();
            let transport = crate::sql_transport::Spec::parse(&projected).unwrap();
            let batch = crate::sql_batch::Spec::parse(&projected).unwrap();
            let actual = json!({
                "MultiStmtEnable":transport.multi,"BatchDMLEnable":batch.enabled,
                "CachePrepStmts":transport.cache,"EnableDDLTs":crate::ddl_ts::enabled(&projected).unwrap(),
                "HasVectorType":crate::vector::requested(&projected).unwrap(),
                "WorkerCount":transport.workers,"MaxTxnRow":batch.max_rows,
                "MaxMultiUpdateRowCount":batch.max_updates,"MaxMultiUpdateRowSize":batch.update_size,
                "TidbTxnMode":super::transaction_mode(&projected).unwrap()
            });
            for (name, value) in expected.as_object().unwrap() {
                assert_eq!(&actual[name], value, "{uri}: {name}");
            }
            println!(
                "ORIGINAL_MYSQL_URI_OVERRIDE {}",
                json!({
                    "index":index,"uri":uri,"expected":expected,"actual":actual
                })
            );
        }
    }

    #[test]
    fn original_mysql_bad_uri_queries_preserve_all_fourteen_rejections() {
        let uris = [
            "",
            "postgre://127.0.0.1:3306",
            "mysql://127.0.0.1:3306/?worker-count=not-number",
            "mysql://127.0.0.1:3306/?worker-count=-1",
            "mysql://127.0.0.1:3306/?worker-count=0",
            "mysql://127.0.0.1:3306/?max-txn-row=not-number",
            "mysql://127.0.0.1:3306/?max-txn-row=-1",
            "mysql://127.0.0.1:3306/?max-txn-row=0",
            "mysql://127.0.0.1:3306/?ssl-ca=only-ca-exists",
            "mysql://127.0.0.1:3306/?safe-mode=not-bool",
            "mysql://127.0.0.1:3306/?time-zone=badtz",
            "mysql://127.0.0.1:3306/?write-timeout=badduration",
            "mysql://127.0.0.1:3306/?read-timeout=badduration",
            "mysql://127.0.0.1:3306/?timeout=badduration",
        ];
        let replica: Value =
            json!({"sink":{"protocol":"canal-json","tidb_source_id":1},"filter":{}});
        assert!(crate::sql_batch::project("mysql://127.0.0.1:3306/", &replica).is_ok());
        for (index, uri) in uris.into_iter().enumerate() {
            if !uri.is_empty() {
                crate::compat::uri::Uri::parse(uri).unwrap();
            }
            let result = crate::sql_batch::project(uri, &replica);
            assert!(result.is_err(), "{uri}: {result:?}");
            println!(
                "ORIGINAL_MYSQL_BAD_URI {}",
                json!({"index":index,"uri":uri,"rejected":true})
            );
        }
    }

    #[test]
    fn original_mysql_timezone_inputs_preserve_location_names_and_errors() {
        const CHILD_CASE: &str = "TICDC_RS_ORIGINAL_MYSQL_TIMEZONE_CASE";
        const TEST: &str = "sql_sink::original_uri_tests::original_mysql_timezone_inputs_preserve_location_names_and_errors";
        const MARKER: &str = "ORIGINAL_MYSQL_TIMEZONE ";
        if let Ok(input) = std::env::var(CHILD_CASE) {
            let case: Value = serde_json::from_str(&input).unwrap();
            let local = case["local"].as_str().unwrap();
            assert_eq!(crate::sql_timestamp::zone("Local").unwrap().name(), local);
            crate::sql_timestamp::initialize(case["server"].as_str().unwrap()).unwrap();
            let uri = case["uri"].as_str().unwrap();
            crate::compat::uri::Uri::parse(uri).unwrap();
            let result = crate::sql_batch::project(uri, &json!({"sink":{"tidb_source_id":1}}))
                .and_then(|projected| {
                    super::check_server_timezone(&projected)?;
                    let parsed = reqwest::Url::parse(&projected)?;
                    let zone = parsed
                        .query_pairs()
                        .find(|(k, _)| k == "time-zone")
                        .map(|(_, v)| v.into_owned())
                        .filter(|s| !s.is_empty());
                    Ok(zone.map(|s| format!("\"{s}\"")).unwrap_or_default())
                });
            let expected_error = case["error"].as_bool().unwrap();
            assert_eq!(result.is_err(), expected_error, "{case}: {result:?}");
            let (timezone, error) = match result {
                Ok(timezone) => {
                    assert_eq!(timezone, case["expected"].as_str().unwrap(), "{case}");
                    (Some(timezone), None)
                }
                Err(error) => {
                    let error = format!("{error:#}");
                    assert!(
                        error.contains(case["fragment"].as_str().unwrap()),
                        "{case}: {error}"
                    );
                    (None, Some(error))
                }
            };
            println!(
                "{MARKER}{}",
                json!({"case":case,"timezone":timezone,"error":error})
            );
            return;
        }
        // Keep each OnceLock and process-local timezone independent, as in TiCDC's two reference runs.
        for local in ["Asia/Shanghai", "Etc/UTC"] {
            let cases = [
                (
                    "no changefeed timezone",
                    "UTC",
                    "mysql://127.0.0.1:3306",
                    false,
                    "".to_owned(),
                    "",
                ),
                (
                    "empty changefeed timezone",
                    "UTC",
                    "mysql://127.0.0.1:3306?time-zone=",
                    false,
                    "".to_owned(),
                    "",
                ),
                (
                    "normal changefeed timezone",
                    "UTC",
                    "mysql://127.0.0.1:3306?time-zone=UTC",
                    false,
                    "\"UTC\"".to_owned(),
                    "",
                ),
                (
                    "local timezone",
                    local,
                    "mysql://127.0.0.1:3306?time-zone=Local",
                    false,
                    format!("\"{local}\""),
                    "",
                ),
                (
                    "sink-uri timezone different from server timezone",
                    local,
                    "mysql://127.0.0.1:3306?time-zone=UTC",
                    true,
                    "".to_owned(),
                    "Please make sure that the timezone of the TiCDC server",
                ),
                (
                    "unsupported timezone format",
                    "UTC",
                    "mysql://127.0.0.1:3306?time-zone=%2B08%3A00",
                    true,
                    "".to_owned(),
                    "unknown time zone +08:00",
                ),
            ];
            for (name, server, uri, error, expected, fragment) in cases {
                let case = json!({"name":name,"local":local,"server":server,"uri":uri,
                "error":error,"expected":expected,"fragment":fragment});
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([TEST, "--exact", "--test-threads=1", "--show-output"])
                    .env("TZ", local)
                    .env(CHILD_CASE, case.to_string())
                    .output()
                    .unwrap();
                assert!(
                    output.status.success(),
                    "{case}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                let stdout = String::from_utf8(output.stdout).unwrap();
                let markers: Vec<_> = stdout
                    .lines()
                    .filter_map(|s| s.strip_prefix(MARKER))
                    .collect();
                assert_eq!(markers.len(), 1, "{case}: {stdout}");
                let actual: Value = serde_json::from_str(markers[0]).unwrap();
                assert_eq!(actual["case"], case);
                println!("{MARKER}{}", markers[0]);
            }
        }
        for name in ["../UTC", "/UTC", "\\UTC"] {
            assert_eq!(
                crate::sql_timestamp::zone(name).unwrap_err().to_string(),
                "time: invalid location name"
            );
        }
    }

    #[tokio::test]
    async fn original_mysql_dml_pool_preserves_worker_budget_under_control_failpoint() {
        crate::failpoints::init().unwrap();
        let name = "ticdc-rs/sql/MySQLSinkForceSingleConnection";
        crate::failpoints::enable(name, "return(true)")
            .await
            .unwrap();
        let active = crate::failpoints::active(name).await;
        let uri = "mysql://root@127.0.0.1:3306/?worker-count=3";
        let spec = crate::sql_transport::Spec::parse(uri).unwrap();
        let configured = spec.dml_connections(false);
        let pool = crate::sql_pool::Pool::new(uri, configured, 16 * 1024).unwrap();
        let actual = pool.capacity();
        let closed = pool.close().await;
        let disabled = crate::failpoints::disable(name).await;
        closed.unwrap();
        disabled.unwrap();
        assert_eq!(active, cfg!(feature = "failpoints"));
        assert_eq!(actual, spec.workers.unwrap() + 1);
        assert_eq!(actual, 4);
        println!(
            "ORIGINAL_MYSQL_DML_POOL {}",
            serde_json::json!({
                "worker_count":spec.workers.unwrap(),"dml_prepare_extra_connections":1,
                "configured_capacity":configured,"actual_pool_capacity":actual,
                "control_failpoint_active":active,"factory_ok":true,"disable_ok":true,"close_ok":true
            })
        );
    }
}

#[cfg(test)]
mod session_defaults_test {
    use anyhow::{ensure, Context, Result};
    use serde_json::{json, Value};
    use sqlx::{Connection, Executor, MySqlConnection, Row};

    const SCHEMA: &str = "sql_session_defaults_live";

    async fn variable(connection: &mut MySqlConnection, name: &str) -> Result<Option<String>> {
        let query = format!("SHOW SESSION VARIABLES LIKE '{name}'");
        connection
            .fetch_optional(query.as_str())
            .await?
            .map(|row| row.try_get(1))
            .transpose()
            .map_err(Into::into)
    }

    async fn exercise(connection: &mut MySqlConnection, index: i64, tidb: bool) -> Result<Value> {
        let identity = connection.fetch_one("SELECT CONNECTION_ID()").await?;
        let id: u64 = identity.try_get(0)?;
        let foreign_keys = variable(connection, "foreign_key_checks").await?;
        ensure!(matches!(foreign_keys.as_deref(), Some("OFF" | "0")));
        let insert = format!("INSERT INTO {SCHEMA}.child VALUES({index},99)");
        connection.execute(insert.as_str()).await?;
        let auto_random = variable(connection, "allow_auto_random_explicit_insert").await?;
        let placement = variable(connection, "tidb_placement_mode").await?;
        if tidb {
            ensure!(matches!(auto_random.as_deref(), Some("ON" | "1")));
            ensure!(placement
                .as_deref()
                .is_some_and(|value| value.eq_ignore_ascii_case("ignore")));
            let insert = format!("INSERT INTO {SCHEMA}.auto_ids VALUES({index},{index})");
            connection.execute(insert.as_str()).await?;
            let ddl = format!("CREATE TABLE {SCHEMA}.policy_{index}(id INT PRIMARY KEY) PLACEMENT POLICY=codex_missing_policy");
            connection.execute(ddl.as_str()).await?;
        } else {
            ensure!(auto_random.is_none() && placement.is_none());
        }
        Ok(
            json!({"index":index,"connection_id":id,"foreign_key_checks":foreign_keys,
        "allow_auto_random_explicit_insert":auto_random,"tidb_placement_mode":placement}),
        )
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_SESSION_DEFAULTS_LIVE_TARGET (TiDB or MySQL)"]
    async fn native_connections_disable_foreign_keys_allow_auto_random_and_ignore_placement(
    ) -> Result<()> {
        let target = std::env::var("SQL_SESSION_DEFAULTS_LIVE_TARGET")?;
        let mut control = MySqlConnection::connect(&super::driver_uri(&target)?).await?;
        control.enable_parameter_interpolation(true);
        let row = control.fetch_one("SELECT VERSION()").await?;
        let version: String = row.try_get(0)?;
        let tidb = version.contains("TiDB");
        ensure!(
            tidb || version.starts_with("8.0."),
            "unexpected private SQL backend"
        );
        for query in [
        format!("DROP DATABASE IF EXISTS {SCHEMA}"),
        format!("CREATE DATABASE {SCHEMA}"),
        format!("CREATE TABLE {SCHEMA}.parent(id BIGINT PRIMARY KEY)"),
        format!("CREATE TABLE {SCHEMA}.child(id BIGINT PRIMARY KEY,parent_id BIGINT,FOREIGN KEY(parent_id) REFERENCES {SCHEMA}.parent(id))"),
    ] {
        control.execute(query.as_str()).await?;
    }
        control.execute("SET SESSION foreign_key_checks=1").await?;
        let rejected = control
            .execute(format!("INSERT INTO {SCHEMA}.child VALUES(-1,99)").as_str())
            .await
            .expect_err("foreign-key negative control accepted an orphan");
        ensure!(
            rejected
                .as_database_error()
                .and_then(|error| error.code())
                .as_deref()
                == Some("23000"),
            "foreign-key control did not return a constraint violation"
        );
        let mut negatives = vec![json!({"name":"foreign_key","error":rejected.to_string()})];
        if tidb {
            control.execute(format!("CREATE TABLE {SCHEMA}.auto_ids(id BIGINT PRIMARY KEY AUTO_RANDOM,marker BIGINT)").as_str()).await?;
            control
                .execute("SET SESSION allow_auto_random_explicit_insert=0")
                .await?;
            let rejected = control
                .execute(format!("INSERT INTO {SCHEMA}.auto_ids VALUES(99,0)").as_str())
                .await
                .expect_err("AUTO_RANDOM negative control accepted an explicit id");
            let error = rejected
                .as_database_error()
                .context("AUTO_RANDOM control did not reach database")?;
            ensure!(error.message().to_ascii_lowercase().contains("auto_random"));
            negatives.push(json!({"name":"auto_random","error":error.message()}));
            control
                .execute("SET SESSION tidb_placement_mode='strict'")
                .await?;
            let rejected = control.execute(format!("CREATE TABLE {SCHEMA}.policy_negative(id INT PRIMARY KEY) PLACEMENT POLICY=codex_missing_policy").as_str()).await
            .expect_err("placement negative control accepted an unknown policy");
            let error = rejected
                .as_database_error()
                .context("placement control did not reach database")?;
            ensure!(error.message().to_ascii_lowercase().contains("policy"));
            negatives.push(json!({"name":"placement","error":error.message()}));
        }
        let mut observations = Vec::new();
        let mut sink = super::connect(&target).await?;
        observations.push(exercise(&mut sink, 1, tidb).await?);
        sink.close().await?;
        let mut witness = super::connect_witness(&target).await?;
        observations.push(exercise(&mut witness, 2, tidb).await?);
        witness.close().await?;
        let pool =
            crate::sql_session::registry_pool(&target, "session-defaults-live", None).await?;
        let mut registry = pool.acquire().await?;
        observations.push(exercise(&mut registry, 3, tidb).await?);
        registry.detach().close().await?;
        let mut replacement = pool.acquire().await?;
        observations.push(exercise(&mut replacement, 4, tidb).await?);
        drop(replacement);
        pool.close().await;
        let identities: std::collections::HashSet<_> = observations
            .iter()
            .map(|row| row["connection_id"].as_u64().unwrap())
            .collect();
        ensure!(
            identities.len() == 4,
            "registry did not replace the physical connection"
        );
        let rows = control
            .fetch_all(format!("SELECT id,parent_id FROM {SCHEMA}.child ORDER BY id").as_str())
            .await?;
        let actual: Vec<(i64, i64)> = rows
            .iter()
            .map(|row| Ok((row.try_get(0)?, row.try_get(1)?)))
            .collect::<sqlx::Result<_>>()?;
        ensure!(actual == vec![(1, 99), (2, 99), (3, 99), (4, 99)]);
        let mut auto_rows = Vec::new();
        if tidb {
            for row in control
                .fetch_all(format!("SELECT id,marker FROM {SCHEMA}.auto_ids ORDER BY id").as_str())
                .await?
            {
                auto_rows.push((row.try_get::<i64, _>(0)?, row.try_get::<i64, _>(1)?));
            }
            ensure!(auto_rows == vec![(1, 1), (2, 2), (3, 3), (4, 4)]);
        }
        println!(
            "SQL_SESSION_DEFAULTS_LIVE {}",
            json!({"completed":true,"server_version":version,
        "tidb":tidb,"observations":observations,"child_rows":actual,"auto_random_rows":auto_rows,
        "negative_controls":negatives,"full_goal_complete":false})
        );
        control.close().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_socket_timeouts_keep_units_out_of_driver_options() {
        let uri = connection_uri("mysql://root@localhost/?read-timeout=300ms").unwrap();
        assert_eq!(
            crate::sql_timeout::Spec::parse(&uri).unwrap().read,
            300_000_000
        );
        assert!(!driver_uri(&uri).unwrap().contains("read-timeout"));
        assert_eq!(
            crate::sql_timeout::Spec::parse("mysql://root@localhost")
                .unwrap()
                .read,
            120_000_000_000
        );
        assert_eq!(
            crate::sql_timeout::Spec::parse("mysql://root@localhost/?read-timeout=0")
                .unwrap()
                .read,
            0
        );
        assert!(connection_uri("mysql://root@localhost/?read-timeout=broken").is_err());
        assert!(connection_uri("mysql://root@localhost/?read-timeout=-1s").is_ok());
    }

    #[test]
    fn base64_fallback_decoding_matches_padding_newlines_and_trailing_bits() {
        for (password, decoded) in [
            ("MTIzNDU2", "123456"),
            ("MTIz%0D%0ANDU2", "123456"),
            ("YWJ=", "ab"),
        ] {
            assert_eq!(
                decoded_password(&format!("mysql://user:{password}@localhost")),
                Some(decoded.into())
            );
        }
        for password in ["123456", "MTIzNDU2=", "not-base64!", ""] {
            assert!(decoded_password(&format!("mysql://user:{password}@localhost")).is_none());
        }
    }
    #[test]
    fn native_sql_connection_projection() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-sink-native.json"
        ))
        .unwrap();
        let cases = fixture["outcomes"].as_array().unwrap();
        assert_eq!(cases.len(), 192);
        for case in cases {
            assert!(case.get("error").is_none(), "{case}");
            let raw = case["uri"].as_str().unwrap();
            assert_eq!(
                crate::native_create::mask(raw),
                case["masked"].as_str().unwrap(),
                "{raw}"
            );
            let uri = connection_uri(raw).unwrap();
            let parsed = reqwest::Url::parse(&uri).unwrap();
            let options: sqlx::mysql::MySqlConnectOptions =
                driver_uri(&uri).unwrap().parse().unwrap();
            assert_eq!(
                options.get_username(),
                case["user"].as_str().unwrap(),
                "{raw}"
            );
            assert_eq!(
                options.get_host().trim_matches(['[', ']']),
                case["host"].as_str().unwrap(),
                "{raw}"
            );
            assert_eq!(
                options.get_port().to_string(),
                case["port"].as_str().unwrap(),
                "{raw}"
            );
            let password = percent_encoding::percent_decode_str(parsed.password().unwrap_or(""))
                .decode_utf8()
                .unwrap();
            assert_eq!(password, case["password"].as_str().unwrap(), "{raw}");
            assert!(options.get_database().is_none(), "{raw}");
            assert!(case["database"].as_str().unwrap().is_empty());
            assert!(case["tls"].as_str().unwrap().is_empty());
        }
        assert!(connection_uri("mysql://root@host/?ssl-ca=/tmp/ca.pem").is_err());
    }
}

#[cfg(test)]
mod native_tls_projection_tests {
    use serde_json::Value;
    use std::{fs, path::PathBuf};

    struct Files(PathBuf);
    impl Drop for Files {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn substitute(value: &mut Value, directory: &str) {
        match value {
            Value::String(s) => *s = s.replace("$CERTS", directory),
            Value::Object(o) => {
                for v in o.values_mut() {
                    substitute(v, directory);
                }
            }
            Value::Array(a) => {
                for v in a {
                    substitute(v, directory);
                }
            }
            _ => {}
        }
    }

    #[tokio::test]
    async fn native_sql_tls_projection_matches_complete_chain() {
        use sha2::{Digest, Sha256};
        use x509_cert::der::{Decode, Encode};
        let directory =
            std::env::temp_dir().join(format!("ticdc-sql-tls-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let files = Files(directory);
        let tls: Value =
            serde_json::from_str(include_str!("../../../../tests/fixtures/tls-native.json"))
                .unwrap();
        for (name, id) in tls["identities"].as_object().unwrap() {
            fs::write(
                files.0.join(format!("{name}.pem")),
                id["cert"].as_str().unwrap(),
            )
            .unwrap();
            fs::write(
                files.0.join(format!("{name}-key.pem")),
                id["key"].as_str().unwrap(),
            )
            .unwrap();
        }
        fs::write(files.0.join("invalid.pem"), "not a certificate\n").unwrap();
        let mut fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/native-sql-tls.json"
        ))
        .unwrap();
        substitute(&mut fixture, files.0.to_str().unwrap());
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 33);
        for case in cases {
            let request =
                serde_json::json!({"sink_uri":case["uri"],"replica_config":case["replica_config"]});
            let bound =
                crate::config_binding::bind(&serde_json::to_vec(&request).unwrap()).unwrap();
            let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
                .await
                .unwrap();
            let result =
                crate::sql_batch::project(case["uri"].as_str().unwrap(), &prepared.replica);
            assert_eq!(
                result.is_ok(),
                case["config_ok"].as_bool().unwrap(),
                "native SQL TLS {}: {result:?}",
                case["name"]
            );
            let Ok(projected) = result else { continue };
            crate::native_create::runtime_guard(&prepared.replica, case["uri"].as_str().unwrap())
                .await
                .unwrap();
            let options: sqlx::mysql::MySqlConnectOptions =
                super::driver_uri(&projected).unwrap().parse().unwrap();
            let projected = crate::compat::uri::Uri::parse(&projected).unwrap();
            let enabled = !projected.get("ssl-ca").is_empty();
            assert_eq!(
                enabled,
                case["tls_enabled"].as_bool().unwrap(),
                "TLS enablement {}",
                case["name"]
            );
            assert_eq!(
                matches!(
                    options.get_ssl_mode(),
                    sqlx::mysql::MySqlSslMode::VerifyIdentity
                ),
                enabled
            );
            assert!(
                enabled || matches!(options.get_ssl_mode(), sqlx::mysql::MySqlSslMode::Disabled)
            );
            if enabled {
                let certs = crate::tls::certificates(
                    &fs::read(std::str::from_utf8(projected.get("ssl-ca")).unwrap()).unwrap(),
                );
                let subjects = certs
                    .into_iter()
                    .map(|der| {
                        let cert = x509_cert::Certificate::from_der(&der).unwrap();
                        format!(
                            "{:x}",
                            Sha256::digest(cert.tbs_certificate.subject.to_der().unwrap())
                        )
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    serde_json::json!(subjects),
                    case["root_subject_sha256"],
                    "selected CA {}",
                    case["name"]
                );
                let paired =
                    !projected.get("ssl-cert").is_empty() && !projected.get("ssl-key").is_empty();
                assert_eq!(
                    paired,
                    case["client_callback"]["present"].as_bool().unwrap(),
                    "client pair {}",
                    case["name"]
                );
            }
        }
    }
}

#[cfg(test)]
mod literal_cache_test {
    use super::*;
    use sqlx::{Connection, Executor, Row};

    #[tokio::test]
    #[ignore = "requires a private real MySQL or TiDB target"]
    async fn large_literal_dml_does_not_retain_row_bodies_in_statement_cache() -> Result<()> {
        let uri = std::env::var("LITERAL_CACHE_TEST_TARGET")
            .expect("LITERAL_CACHE_TEST_TARGET must select an owned SQL service");
        let (mut down, _) = connect_resolved(&uri).await?;
        let db = format!("literal_cache_{}", uuid::Uuid::new_v4().simple());
        down.execute(format!("CREATE DATABASE `{db}`").as_str())
            .await?;
        let checked = async {
            down.execute(
                format!(
                    "CREATE TABLE `{db}`.items(id BIGINT PRIMARY KEY,v LONGBLOB) ENGINE=InnoDB"
                )
                .as_str(),
            )
            .await?;
            down.clear_cached_statements().await?;
            let payload = vec![b'x'; 256 << 10];
            let template = format!("INSERT INTO `{db}`.items VALUES(?,?)");
            for id in 1..=2_i64 {
                sqlx::query(&template)
                    .bind(id)
                    .bind(payload.as_slice())
                    .execute(&mut down)
                    .await?;
            }
            let bound = down.cached_statements_size();
            anyhow::ensure!(bound == 1, "bound payloads should reuse one short template");
            sqlx::query("SELECT 1").execute(&mut down).await?;
            sqlx::query("SELECT 1").execute(&mut down).await?;
            let before = down.cached_statements_size();
            anyhow::ensure!(
                before == bound + 1,
                "short literal statements should still reuse cache"
            );
            let mut largest = 0;
            for id in 100..106_i64 {
                let mut value = payload.clone();
                value[0] = id as u8;
                let statement = format!(
                    "INSERT INTO `{db}`.items VALUES({id},{})",
                    crate::codec::hex_literal(&value)
                );
                largest = largest.max(statement.len());
                sqlx::query(&statement).execute(&mut down).await?;
            }
            // A failing large statement and a rolled-back large write must neither
            // retain their payloads nor corrupt the next command's result stream.
            let duplicate = format!(
                "INSERT INTO `{db}`.items VALUES(100,{})",
                crate::codec::hex_literal(&payload)
            );
            let error = sqlx::query(&duplicate)
                .execute(&mut down)
                .await
                .expect_err("the pre-existing primary key must reject the statement");
            anyhow::ensure!(
                error.as_database_error().and_then(|e| e.code()).as_deref() == Some("23000"),
                "large duplicate did not preserve the SQL error: {error}"
            );
            let mut tx = down.begin().await?;
            sqlx::query(&format!(
                "INSERT INTO `{db}`.items VALUES(200,{})",
                crate::codec::hex_literal(&payload)
            ))
            .execute(&mut *tx)
            .await?;
            tx.rollback().await?;
            let after = down.cached_statements_size();
            let rows = down
                .fetch_all(format!("SELECT id,v FROM `{db}`.items ORDER BY id").as_str())
                .await?;
            anyhow::ensure!(
                rows.len() == 8,
                "large rollback or duplicate changed row count"
            );
            for row in rows {
                let id: i64 = row.try_get(0)?;
                let value: Vec<u8> = row.try_get(1)?;
                let mut expected = payload.clone();
                if id >= 100 {
                    anyhow::ensure!((100..106).contains(&id), "rolled-back row became visible");
                    expected[0] = id as u8;
                }
                anyhow::ensure!(
                    value == expected,
                    "large literal changed complete row bytes"
                );
            }
            sqlx::query(&template)
                .bind(3_i64)
                .bind(payload.as_slice())
                .execute(&mut down)
                .await?;
            anyhow::ensure!(
                down.cached_statements_size() == after,
                "large statements displaced the bound template"
            );
            println!(
                "LITERAL_CACHE_RESULT {}",
                serde_json::json!({"before":before,"after":after,"largest_sql_bytes":largest,
                "bound_template_entries":bound,"full_rows_verified":8,"large_error_verified":true,
                "large_transaction_rollback_verified":true})
            );
            anyhow::ensure!(
            after == before,
            "large literal SQL retained full row bodies in statement cache: {before} -> {after}"
        );
            Ok::<_, anyhow::Error>(())
        }
        .await;
        down.execute(format!("DROP DATABASE `{db}`").as_str())
            .await?;
        checked
    }
}
