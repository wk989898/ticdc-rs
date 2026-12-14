//! Native duration configuration: idle socket limits and the DML child context
//! are separate. In particular, zero disables I/O limits but leaves a 5s DML
//! context, and signed duration addition uses Go's int64 wrapping semantics.
use anyhow::{ensure, Context, Result};
use sqlx::{mysql::MySqlConnectOptions, MySqlConnection};
use std::time::Duration;

const OPTIONS: [(&str, &str); 3] = [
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
    raw: &crate::go_uri::Uri,
    replica: &serde_json::Value,
) -> Result<()> {
    for (key, field) in OPTIONS {
        if raw.get(key).is_empty() {
            if let Some(value) = replica["sink"]["mysql_config"][field].as_str() {
                // A configured empty string reaches ParseDSN in Go and fails;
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
        let uri = crate::go_uri::Uri::parse(uri)?;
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
mod tests;

#[cfg(test)]
#[path = "tcp_test.rs"]
mod tcp_tests;
