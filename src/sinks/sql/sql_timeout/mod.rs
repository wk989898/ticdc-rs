//! Native duration configuration: idle socket limits and the DML child context
//! are separate. In particular, zero disables I/O limits but leaves a 5s DML
//! context, and signed duration addition uses TiCDC's int64 wrapping semantics.
use anyhow::{ensure, Context, Result};
use sqlx::{mysql::MySqlConnectOptions, MySqlConnection};
use std::time::Duration;

const OPTIONS: [(&str, &str); 4] = [
    ("async-ddl-timeout", "async_ddl_timeout"),
    ("read-timeout", "read_timeout"),
    ("write-timeout", "write_timeout"),
    ("timeout", "timeout"),
];
pub(crate) fn option(name: &str) -> bool {
    OPTIONS.iter().any(|(key, _)| *key == name)
}
pub(crate) fn native_key(name: &str) -> bool {
    OPTIONS.iter().any(|(_, key)| *key == name)
}
fn duration(text: &str) -> Result<i64> {
    let value = crate::config_binding::parse_duration(text).map_err(anyhow::Error::msg)?;
    // GenBasicDSN stores these in Params: FormatDSN escapes them but the
    // driver's duration parser does not unescape '+' or Unicode units.
    ensure!(
        text.is_ascii() && !text.starts_with('+'),
        "invalid escaped MySQL duration"
    );
    Ok(value)
}
pub(crate) fn project(
    url: &mut reqwest::Url,
    raw: &crate::compat::uri::Uri,
    replica: &serde_json::Value,
) -> Result<()> {
    for (key, field) in OPTIONS {
        if raw.get(key).is_empty() {
            if let Some(value) = replica["sink"]["mysql_config"][field].as_str() {
                // A configured empty string reaches ParseDSN and fails;
                // it must not silently turn into the URI's default.
                duration(value)?;
                let pairs = url
                    .query_pairs()
                    .filter(|(k, _)| k != key)
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect::<Vec<_>>();
                url.set_query(None);
                url.query_pairs_mut()
                    .extend_pairs(pairs)
                    .append_pair(key, value);
            }
        }
    }
    Ok(())
}
/// Async DDL has its own read timeout. Preserve authentication, TLS,
/// write and dial options on the short-lived submission connection.
pub(crate) fn async_ddl_uri(uri: &str) -> Result<String> {
    let mut url = reqwest::Url::parse(uri)?;
    let mut timeout = "2m".to_owned();
    let mut pairs = Vec::new();
    for (name, value) in url.query_pairs() {
        match name.as_ref() {
            "async-ddl-timeout" if !value.is_empty() => timeout = value.into_owned(),
            "async-ddl-timeout" | "read-timeout" => {}
            _ => pairs.push((name.into_owned(), value.into_owned())),
        }
    }
    duration(&timeout)?;
    url.set_query(None);
    url.query_pairs_mut()
        .extend_pairs(pairs)
        .append_pair("read-timeout", &timeout);
    Ok(url.into())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    pub read: i64,
    pub write: i64,
    pub dial: i64,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            read: 120_000_000_000,
            write: 120_000_000_000,
            dial: 120_000_000_000,
        }
    }
}
impl Spec {
    pub fn parse(uri: &str) -> Result<Self> {
        let uri = crate::compat::uri::Uri::parse(uri)?;
        let timeout = uri.get("async-ddl-timeout");
        if !timeout.is_empty() {
            duration(std::str::from_utf8(timeout)?).context("invalid SQL async-ddl-timeout")?;
        }
        let mut value = Self::default();
        for (key, target) in [
            ("read-timeout", &mut value.read),
            ("write-timeout", &mut value.write),
            ("timeout", &mut value.dial),
        ] {
            let text = uri.get(key);
            if !text.is_empty() {
                *target = duration(std::str::from_utf8(text)?)
                    .with_context(|| format!("invalid SQL {key}"))?;
            }
        }
        Ok(value)
    }
    fn socket(nanos: i64) -> Option<Duration> {
        (nanos > 0).then(|| Duration::from_nanos(nanos as u64))
    }
    pub fn options(self, options: MySqlConnectOptions) -> MySqlConnectOptions {
        options
            .read_timeout(Self::socket(self.read))
            .write_timeout(Self::socket(self.write))
            .connect_timeout(Self::socket(self.dial))
    }
    pub fn dml(self) -> Duration {
        Duration::from_nanos(self.write.wrapping_add(5_000_000_000).max(0) as u64)
    }
}
pub(crate) fn finish<T>(
    down: &mut MySqlConnection,
    result: std::result::Result<T, sqlx::Error>,
) -> std::result::Result<T, sqlx::Error> {
    let timed_out = matches!(&result, Err(sqlx::Error::Io(error)) if error.kind() == std::io::ErrorKind::TimedOut);
    down.finish_execution(timed_out);
    result
}
pub(crate) fn context_expired(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Io(error) if error.get_ref().is_some_and(|cause| cause.is::<sqlx::mysql::ExecutionTimeout>()))
}
pub(crate) fn terminal(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<sqlx::Error>()
        .is_some_and(context_expired)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn async_deadline_is_independent_of_dml() {
        let base = "mysql://user@host/?read-timeout=3s&write-timeout=10s&async-ddl-timeout=5m";
        let dml = Spec::parse(base).unwrap();
        let ddl = Spec::parse(&async_ddl_uri(base).unwrap()).unwrap();
        assert_eq!(dml.read, 3_000_000_000);
        assert_eq!(ddl.read, 300_000_000_000);
        assert_eq!(dml.write, ddl.write);
        assert!(Spec::parse("mysql://host/?async-ddl-timeout=broken").is_err());
    }
    #[test]
    fn native_config_driver_and_signed_execution_budgets() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-timeout-native.json"
        ))
        .unwrap();
        for case in fixture["config"].as_array().unwrap() {
            let replica = serde_json::json!({"sink":{"mysql_config":case["mysql_config"]}});
            let result = crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica)
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                case.get("error").is_some(),
                "{case}: {result:?}"
            );
            if let Ok(value) = result {
                assert_eq!(
                    (value.read, value.write, value.dial),
                    (
                        case["read_ns"].as_i64().unwrap(),
                        case["write_ns"].as_i64().unwrap(),
                        case["dial_ns"].as_i64().unwrap()
                    ),
                    "{case}"
                );
                assert_eq!(
                    value.dml().as_nanos(),
                    case["dml_context_ns"].as_i64().unwrap().max(0) as u128,
                    "{case}"
                );
            }
        }
        for case in fixture["executions"].as_array().unwrap() {
            let uri = format!(
                "mysql://root@localhost?write-timeout={}",
                case["write_timeout"].as_str().unwrap()
            );
            assert_eq!(
                Spec::parse(&uri).unwrap().dml().as_nanos(),
                case["context_ns"].as_i64().unwrap().max(0) as u128
            );
        }
    }
    #[test]
    fn native_toml_fields_and_uri_empty_first_value() {
        let config = crate::native_toml::replica(
            "[sink.mysql-config]\nread-timeout='0'\nwrite-timeout='-4.9s'\ntimeout='9ms'\n",
        )
        .unwrap();
        let uri = crate::sql_batch::project(
            "mysql://root@localhost?read-timeout=&read-timeout=2s&write-timeout=3ms",
            &config,
        )
        .unwrap();
        assert_eq!(
            Spec::parse(&uri).unwrap(),
            Spec {
                read: 0,
                write: 3_000_000,
                dial: 9_000_000
            }
        );
        assert!(!crate::sql_sink::driver_uri(&uri)
            .unwrap()
            .contains("timeout"));
    }
}

#[cfg(test)]
mod tcp_tests {
    use super::{finish, Spec};
    use sqlx::{Connection, Executor};
    use std::{path::PathBuf, time::Instant};

    #[tokio::test]
    #[ignore = "requires owned SQL target and timeout relay via SQL_TIMEOUT_TEST_TARGET/CONTROL/PROOF"]
    async fn real_io_and_context_deadlines() {
        let base = std::env::var("SQL_TIMEOUT_TEST_TARGET").expect("SQL_TIMEOUT_TEST_TARGET");
        let control =
            PathBuf::from(std::env::var("SQL_TIMEOUT_CONTROL").expect("SQL_TIMEOUT_CONTROL"));
        let proof_path =
            PathBuf::from(std::env::var("SQL_TIMEOUT_PROOF").expect("SQL_TIMEOUT_PROOF"));
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-timeout-wire.json"
        ))
        .unwrap();
        let mut proofs = Vec::new();
        for case in cases {
            let name = case["name"].as_str().unwrap();
            let op = case["operation"].as_str().unwrap();
            let mut uri = reqwest::Url::parse(&base).unwrap();
            uri.query_pairs_mut()
                .append_pair("read-timeout", case["read"].as_str().unwrap())
                .append_pair("write-timeout", case["write"].as_str().unwrap())
                .append_pair("timeout", case["dial"].as_str().unwrap());
            let uri = crate::sql_sink::connection_uri(uri.as_str()).unwrap();
            let mut settings =
                serde_json::json!({"match":"timeout-","mode":case["mode"],"once":true});
            for key in ["delay_ms", "chunk", "interval_ms"] {
                if let Some(value) = case.get(key) {
                    settings[key] = value.clone();
                }
            }
            let arm = || std::fs::write(&control, serde_json::to_vec(&settings).unwrap()).unwrap();
            if op == "connect" {
                arm();
            } else {
                let _ = std::fs::remove_file(&control);
            }
            let mut started = Instant::now();
            let opened = crate::sql_sink::connect(&uri).await;
            let mut connection = None;
            let mut error = None;
            let mut actual = None;
            match opened {
                Ok(mut down) => {
                    if op != "connect" {
                        arm();
                        started = Instant::now();
                        let query = format!("SELECT /*timeout-{name}*/ REPEAT('x',80)");
                        let result = match op {
                            "context" => {
                                down.set_execution_deadline(
                                    Instant::now() + Spec::parse(&uri).unwrap().dml(),
                                );
                                let result = (&mut down).fetch_one(query.as_str()).await;
                                finish(&mut down, result)
                                    .map(|row| sqlx::Row::get::<String, _>(&row, 0))
                            }
                            "prepare" => {
                                // Like native Conn.PrepareContext(parent), and the
                                // production DML binder: Prepare uses the parent;
                                // the child execution budget starts beforehand.
                                let deadline = Instant::now() + Spec::parse(&uri).unwrap().dml();
                                async {
                                    let statement = down
                                        .prepare_owned(&format!("SELECT /*timeout-{name}*/ ?"))
                                        .await?;
                                    let mut arguments = sqlx::mysql::MySqlArguments::default();
                                    sqlx::Arguments::add(&mut arguments, 1_i64).unwrap();
                                    down.set_execution_deadline(deadline);
                                    let result = down.execute_owned(&statement, arguments).await;
                                    let result = finish(&mut down, result);
                                    drop(statement);
                                    down.flush_owned_statement_closes().await?;
                                    result.map(|_| String::new())
                                }
                                .await
                            }
                            "write" => {
                                let query = format!(
                                    "SELECT /*timeout-{name}*/ LENGTH('{}')",
                                    "x".repeat(8 << 20)
                                );
                                (&mut down)
                                    .fetch_one(query.as_str())
                                    .await
                                    .map(|_| String::new())
                            }
                            _ => (&mut down)
                                .fetch_one(query.as_str())
                                .await
                                .map(|row| sqlx::Row::get::<String, _>(&row, 0)),
                        };
                        match result {
                            Ok(value) => actual = Some(value),
                            Err(value) => error = Some(value),
                        }
                    }
                    connection = Some(down);
                }
                Err(value) => error = Some(value),
            }
            let elapsed = started.elapsed();
            assert_eq!(
                error.is_some(),
                case["error"].as_bool().unwrap(),
                "{name}: {error:?}"
            );
            assert!(
                elapsed.as_millis() >= u128::from(case["minimum_ms"].as_u64().unwrap())
                    && elapsed.as_millis() <= u128::from(case["maximum_ms"].as_u64().unwrap()),
                "{name}: {elapsed:?} {error:?}"
            );
            if let Some(error) = &error {
                assert!(matches!(error, sqlx::Error::Io(_)), "{name}: {error:?}");
                assert_eq!(
                    super::context_expired(error),
                    matches!(op, "context" | "prepare"),
                    "{name}: socket and execution deadline classification: {error:?}"
                );
            }
            if error.is_none() && op != "connect" {
                assert_eq!(actual, Some("x".repeat(80)), "{name}");
            }
            let _ = std::fs::remove_file(&control);
            let mut reuse_rejected = false;
            if let Some(mut down) = connection {
                let result = (&mut down).fetch_one("SELECT 1").await;
                reuse_rejected = result.is_err();
                if op == "prepare" {
                    assert!(
                        result.is_ok(),
                        "unexecuted expired context poisoned socket: {result:?}"
                    );
                } else if error.is_some() {
                    assert!(reuse_rejected, "timed-out socket was reused: {name}");
                }
                down.close_hard().await.unwrap();
            }
            proofs.push(serde_json::json!({"name":name,"elapsed_ns":elapsed.as_nanos(),"error":error.is_some(),"error_text":format!("{error:?}"),"connection_reuse_rejected":reuse_rejected,"actual":actual}));
            println!("PASS: Rust timeout TCP {name}");
        }
        std::fs::write(
            proof_path,
            serde_json::to_vec_pretty(&serde_json::json!({"completed":true,"proofs":proofs}))
                .unwrap(),
        )
        .unwrap();
    }
}
