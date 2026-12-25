//! SQL DDL evaluates CURRENT_TIMESTAMP in the source-derived session clock.
//! Row delivery remains UTC; DDL temporarily uses the explicit or inherited
//! target session zone. With an omitted zone, native TiCDC still parses DATETIME
//! origin defaults in UTC, independently of that target session zone.
use crate::{codec::Column, ddl::Ddl};
use anyhow::{ensure, Context, Result};
use chrono::{NaiveDateTime, Offset, TimeZone, Timelike};
use chrono_tz::Tz;
use sqlparser::{
    ast::{AlterColumnOperation, AlterTableOperation, ColumnOption, Expr, Statement, Value},
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::{Span, Token, Tokenizer},
};
use sqlx::{Executor, MySqlConnection};
use std::{collections::BTreeSet, sync::OnceLock};

static SERVER_ZONE: OnceLock<Tz> = OnceLock::new();

#[cfg(test)]
#[path = "native_driver_fault.rs"]
pub(crate) mod native_driver_fault;

pub(crate) fn zone(name: &str) -> Result<Tz> {
    let local;
    let name = if name.is_empty()
        || name.eq_ignore_ascii_case("system")
        || name.eq_ignore_ascii_case("local")
    {
        local = std::env::var("TZ")
            .unwrap_or_else(|_| iana_time_zone::get_timezone().unwrap_or_else(|_| "UTC".into()));
        if local.is_empty() {
            "UTC"
        } else {
            local.trim_start_matches(':')
        }
    } else {
        name
    };
    name.parse().map_err(|_| {
        if name.contains("..") || name.starts_with('/') || name.starts_with('\\') {
            anyhow::anyhow!("time: invalid location name")
        } else {
            anyhow::anyhow!("unknown time zone {name}")
        }
    })
}

pub(crate) fn server_zone() -> Result<Tz> {
    SERVER_ZONE
        .get()
        .copied()
        .map(Ok)
        .unwrap_or_else(|| zone("SYSTEM"))
}

pub(crate) fn initialize(name: &str) -> Result<()> {
    let value = zone(name)?;
    if let Some(old) = SERVER_ZONE.get() {
        ensure!(*old == value, "server time zone is already initialized");
    } else {
        let _ = SERVER_ZONE.set(value);
    }
    Ok(())
}

pub(crate) fn sink_zone(uri: &str) -> Result<Tz> {
    let url = reqwest::Url::parse(uri)?;
    let name = url
        .query_pairs()
        .find(|(k, _)| k == "time-zone")
        .map(|(_, v)| v.into_owned());
    match name.filter(|v| !v.is_empty()) {
        Some(name) => zone(&name),
        None => Ok(chrono_tz::UTC),
    }
}

pub(crate) fn sql_zone(zone: Tz) -> &'static str {
    if zone == chrono_tz::UTC {
        "+00:00"
    } else {
        zone.name()
    }
}

pub(crate) async fn connection_zone(down: &mut MySqlConnection) -> Result<Tz> {
    let name: String =
        sqlx::query_scalar("SELECT CAST(COALESCE(@ticdc_rs_time_zone,'UTC') AS CHAR)")
            .fetch_one(down)
            .await?;
    zone(&name)
}

fn datetime(text: &str) -> Option<NaiveDateTime> {
    let value = NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").ok()?;
    (value.nanosecond() < 1_000_000_000).then_some(value)
}

// The timestamp parser first looks up the offset at the wall clock interpreted as UTC,
// then corrects it once at the candidate instant. This also preserves TiCDC's
// choices for ambiguous or nonexistent local times at DST transitions.
fn unix_timestamp(text: &str, zone: Tz) -> Option<String> {
    let utc = local_datetime(text, zone)?;
    let nanos = utc
        .timestamp()
        .wrapping_mul(1_000_000_000)
        .wrapping_add(utc.timestamp_subsec_nanos().into());
    Some(format!("{:.6}", nanos as f64 / 1_000_000_000.0))
}

fn local_datetime(text: &str, zone: Tz) -> Option<chrono::DateTime<chrono::Utc>> {
    let wall = datetime(text)?;
    let first = zone.offset_from_utc_datetime(&wall).fix().local_minus_utc();
    let candidate = wall.checked_sub_signed(chrono::Duration::seconds(first.into()))?;
    let offset = zone
        .offset_from_utc_datetime(&candidate)
        .fix()
        .local_minus_utc();
    let utc = wall
        .checked_sub_signed(chrono::Duration::seconds(offset.into()))?
        .and_utc();
    Some(utc)
}

pub(crate) fn utc_to_local(text: &str, zone: Tz) -> String {
    datetime(text)
        .map(|utc| {
            utc.and_utc()
                .with_timezone(&zone)
                .format("%Y-%m-%d %H:%M:%S%.6f")
                .to_string()
        })
        .unwrap_or_else(|| text.into())
}

pub(crate) fn native_timestamp_literal(text: &str, zone: Tz) -> Result<String> {
    let literal = crate::codec::temporal_literal(text)?;
    if zone == chrono_tz::UTC || datetime(text).is_none() {
        return Ok(literal);
    }
    // Use the target's own zone rules, as the upstream sink does when it writes
    // this local text in a named-zone SQL session. Preserve zero dates above.
    Ok(format!(
        "CONVERT_TZ({literal},{},'+00:00')",
        crate::codec::sql_string(zone.name(), 0)
    ))
}

async fn ddl_zone(down: &mut MySqlConnection, ddl: &Ddl) -> Result<Tz> {
    if let Some(name) = ddl.job["_ticdc_rs_ddl_timezone"].as_str() {
        zone(name)
    } else {
        connection_zone(down).await
    }
}

fn current(expr: &Expr) -> bool {
    let name = match expr {
        Expr::Function(function) => function.name.to_string(),
        Expr::Value(value) => match &value.value {
            Value::SingleQuotedString(s) => s.clone(),
            _ => return false,
        },
        _ => return false,
    };
    matches!(
        name.to_ascii_lowercase().as_str(),
        "current_timestamp" | "now" | "localtime" | "localtimestamp"
    )
}

pub(crate) fn byte_offset(sql: &str, line: u64, column: u64) -> Option<usize> {
    let mut at = 0;
    for _ in 1..line {
        at += sql[at..].find('\n')? + 1;
    }
    let offset = sql[at..]
        .char_indices()
        .nth(column.checked_sub(1)? as usize)
        .map(|v| v.0)
        .unwrap_or(sql.len() - at);
    Some(at + offset)
}

pub(crate) fn parse(query: &str) -> Option<Statement> {
    let parsed = Parser::parse_sql(&MySqlDialect {}, query);
    let mut statements = if let Ok(value) = parsed {
        value
    } else {
        // sqlparser does not parse MySQL partition clauses. Their defaults
        // remain in the preceding CREATE definition with identical spans.
        let tokens = Tokenizer::new(&MySqlDialect {}, query)
            .tokenize_with_location()
            .ok()?;
        let mut depth = 0;
        let split = tokens.iter().find_map(|token| {
            match &token.token { Token::LParen => depth+=1, Token::RParen => depth-=1, _ => {} }
            if depth == 0 && matches!(&token.token,Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("PARTITION")) {
                byte_offset(query,token.span.start.line,token.span.start.column)
            } else { None }
        })?;
        let value = Parser::parse_sql(&MySqlDialect {}, &query[..split]).ok()?;
        if !matches!(value.first(), Some(Statement::CreateTable(_))) {
            return None;
        }
        value
    };
    (statements.len() == 1).then(|| statements.remove(0))
}

fn defaults(statement: &mut Statement, mut visit: impl FnMut(&str, &mut Expr)) {
    let mut column = |name: &str, option: &mut ColumnOption| {
        if let ColumnOption::Default(expr) = option {
            visit(name, expr);
        }
    };
    match statement {
        Statement::CreateTable(table) => {
            for col in &mut table.columns {
                for option in &mut col.options {
                    column(&col.name.value, &mut option.option);
                }
            }
        }
        Statement::AlterTable(table) => {
            for operation in &mut table.operations {
                match operation {
                    AlterTableOperation::AddColumn { column_def, .. } => {
                        for option in &mut column_def.options {
                            column(&column_def.name.value, &mut option.option);
                        }
                    }
                    AlterTableOperation::ChangeColumn {
                        new_name, options, ..
                    } => {
                        for option in options {
                            column(&new_name.value, option);
                        }
                    }
                    AlterTableOperation::ModifyColumn {
                        col_name, options, ..
                    } => {
                        for option in options {
                            column(&col_name.value, option);
                        }
                    }
                    AlterTableOperation::AlterColumn {
                        column_name,
                        op: AlterColumnOperation::SetDefault { value },
                    } if matches!(value, Expr::Value(_)) => {
                        let mut option = ColumnOption::Default(value.clone());
                        column(&column_name.value, &mut option);
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

fn column<'a>(ddl: &'a Ddl, name: &str) -> Option<&'a Column> {
    let lower = crate::filter::simple_lowercase(name);
    ddl.table
        .columns
        .iter()
        .find(|col| col.metadata()["name"]["L"].as_str() == Some(lower.as_ref()))
}

pub(crate) async fn project(down: &mut MySqlConnection, ddl: &Ddl) -> Result<Ddl> {
    let zone = if let Some(name) = ddl.job["_ticdc_rs_ddl_timezone"].as_str() {
        zone(name)?
    } else {
        let name: String =
            sqlx::query_scalar("SELECT CAST(COALESCE(@ticdc_rs_ddl_literal_zone,'UTC') AS CHAR)")
                .fetch_one(&mut *down)
                .await?;
        zone(&name)?
    };
    let mut projected = project_in_zone(ddl, zone)?;
    projected.query = crate::vector::project(down, &projected.query).await?;
    Ok(projected)
}

pub(crate) fn project_in_zone(ddl: &Ddl, zone: Tz) -> Result<Ddl> {
    let mut projected = ddl.clone();
    if zone == chrono_tz::UTC {
        return Ok(projected);
    }
    let Some(mut statement) = parse(&ddl.query) else {
        return Ok(projected);
    };
    let mut replacements = Vec::<(Span, String)>::new();
    defaults(&mut statement, |name, expr| {
        if column(ddl, name).is_none_or(|c| c.tp != 7) {
            return;
        }
        let Expr::Value(value) = expr else {
            return;
        };
        let Value::SingleQuotedString(text) = &value.value else {
            return;
        };
        let Some(utc) = datetime(text) else {
            return;
        };
        let local = utc
            .and_utc()
            .with_timezone(&zone)
            .format("%Y-%m-%d %H:%M:%S%.6f")
            .to_string();
        replacements.push((value.span, format!("'{local}'")));
    });
    let mut edits = replacements
        .into_iter()
        .map(|(span, text)| {
            Ok((
                byte_offset(&ddl.query, span.start.line, span.start.column)
                    .context("missing default start span")?,
                byte_offset(&ddl.query, span.end.line, span.end.column)
                    .context("missing default end span")?,
                text,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    edits.sort_by_key(|(start, _, _)| std::cmp::Reverse(*start));
    for (start, end, text) in edits {
        projected.query.replace_range(start..end, &text);
    }
    Ok(projected)
}

pub(crate) struct OriginDefault {
    pub name: String,
    pub tp: u64,
    pub version: u64,
    pub value: Option<String>,
}

pub(crate) fn origin(ddl: &Ddl, zone: Tz) -> Option<String> {
    let columns = ddl
        .table
        .columns
        .iter()
        .map(|col| OriginDefault {
            name: col.name.clone(),
            tp: col.tp,
            version: col.metadata()["version"].as_u64().unwrap_or(0),
            value: col.metadata()["origin_default"].as_str().map(str::to_owned),
        })
        .collect::<Vec<_>>();
    origin_columns(&ddl.query, &columns, zone)
}

fn origin_columns(query: &str, columns: &[OriginDefault], zone: Tz) -> Option<String> {
    let mut statement = parse(query)?;
    let mut targets = BTreeSet::new();
    defaults(&mut statement, |name, expr| {
        if current(expr) {
            targets.insert(crate::filter::simple_lowercase(name).into_owned());
        }
    });
    for col in columns {
        if !targets.contains(crate::filter::simple_lowercase(&col.name).as_ref()) {
            continue;
        }
        let Some(text) = col.value.as_deref().filter(|s| !s.is_empty()) else {
            continue;
        };
        let location = if col.tp == 7 && col.version >= 1 {
            chrono_tz::UTC
        } else {
            zone
        };
        if let Some(timestamp) = unix_timestamp(text, location) {
            return Some(timestamp);
        }
    }
    None
}

async fn injected(name: &str, query: &str) -> bool {
    let Some(value) =
        crate::failpoints::value(&format!("ticdc-rs/sql/{name}")).await
    else {
        return false;
    };
    match value {
        serde_json::Value::Bool(value) => value,
        serde_json::Value::String(value) => crate::filter::simple_lowercase(query)
            .contains(crate::filter::simple_lowercase(&value).as_ref()),
        _ => true,
    }
}

pub(crate) struct Session {
    previous_zone: String,
    timestamp: Option<String>,
    skip_reset: bool,
    query: String,
    session: u64,
}

pub(crate) async fn execute(
    down: &mut MySqlConnection,
    ddl: &Ddl,
    feed: &str,
) -> Result<std::result::Result<sqlx::mysql::MySqlQueryResult, sqlx::Error>> {
    let session = Session::begin(down, ddl).await?;
    #[cfg(test)]
    if let Some(error) = native_driver_fault::error(&ddl.query) {
        let _ = session.finish(down).await;
        return Ok(Err(error));
    }
    let result = down
        .execute(crate::worker::ddl_sql(feed, &ddl.query).as_str())
        .await;
    let reset = session.finish(down).await;
    if result.is_ok() {
        reset?;
    } else if let Err(error) = reset {
        log::warn!("cannot reset failed DDL session: {error:#}");
    }
    Ok(result)
}

pub(crate) async fn execute_native(
    down: &mut MySqlConnection,
    query: &str,
    ts: u64,
    columns: &[OriginDefault],
    feed: &str,
) -> Result<std::result::Result<sqlx::mysql::MySqlQueryResult, sqlx::Error>> {
    let projected = crate::vector::project(down, query).await?;
    let query = projected.as_str();
    let session = Session::begin_native(down, query, ts, columns).await?;
    #[cfg(test)]
    if let Some(error) = native_driver_fault::error(query) {
        let _ = session.finish(down).await;
        return Ok(Err(error));
    }
    let result = down
        .execute(crate::worker::ddl_sql(feed, query).as_str())
        .await;
    let reset = session.finish(down).await;
    if result.is_ok() {
        reset?;
    } else if let Err(error) = reset {
        log::warn!("cannot reset failed native DDL session: {error:#}");
    }
    Ok(result)
}
impl Session {
    pub(crate) async fn begin(down: &mut MySqlConnection, ddl: &Ddl) -> Result<Self> {
        let zone = ddl_zone(down, ddl).await?;
        let session_zone = if ddl.job["_ticdc_rs_ddl_timezone"].is_string() {
            sql_zone(zone).into()
        } else {
            Self::session_zone(down, zone).await?
        };
        Self::start(
            down,
            &ddl.query,
            ddl.ts,
            zone,
            session_zone,
            origin(ddl, zone),
        )
        .await
    }

    pub(crate) async fn begin_native(
        down: &mut MySqlConnection,
        query: &str,
        ts: u64,
        columns: &[OriginDefault],
    ) -> Result<Self> {
        let zone = connection_zone(down).await?;
        let session_zone = Self::session_zone(down, zone).await?;
        Self::start(
            down,
            query,
            ts,
            zone,
            session_zone,
            origin_columns(query, columns, zone),
        )
        .await
    }

    async fn session_zone(down: &mut MySqlConnection, zone: Tz) -> Result<String> {
        Ok(
            sqlx::query_scalar("SELECT CAST(COALESCE(@ticdc_rs_session_time_zone,?) AS CHAR)")
                .bind(sql_zone(zone))
                .fetch_one(down)
                .await?,
        )
    }

    async fn start(
        down: &mut MySqlConnection,
        query: &str,
        ts: u64,
        zone: Tz,
        session_zone: String,
        timestamp: Option<String>,
    ) -> Result<Self> {
        let previous_zone: String = sqlx::query_scalar("SELECT @@SESSION.time_zone")
            .fetch_one(&mut *down)
            .await?;
        let skip_set = injected("MySQLSinkSkipSetSessionTimestamp", query).await;
        let skip_reset = injected("MySQLSinkSkipResetSessionTimestampAfterDDL", query).await;
        let session: u64 = sqlx::query_scalar("SELECT CONNECTION_ID()")
            .fetch_one(&mut *down)
            .await?;
        let prior: String = sqlx::query_scalar("SELECT CAST(@@timestamp AS CHAR)")
            .fetch_one(&mut *down)
            .await?;
        down.execute("SET TIMESTAMP = DEFAULT").await?;
        sqlx::query("SET time_zone=?")
            .bind(&session_zone)
            .execute(&mut *down)
            .await?;
        if let Some(value) = &timestamp {
            if skip_set {
                let reset: String = sqlx::query_scalar("SELECT CAST(@@timestamp AS CHAR)")
                    .fetch_one(&mut *down)
                    .await?;
                log::warn!("Skip setting session timestamp due to failpoint session_id={session} prior_timestamp={prior} reset_timestamp={reset} commitTs={ts} query={query}");
            } else {
                down.execute(format!("SET TIMESTAMP = {value}").as_str())
                    .await?;
                log::info!("Using OriginDefaultValue for DDL timestamp session_id={session} timestamp={value} timezone={} session_timezone={session_zone} commitTs={ts} query={query}",zone.name());
            }
        }
        Ok(Self {
            previous_zone,
            timestamp,
            skip_reset,
            query: query.into(),
            session,
        })
    }

    pub(crate) async fn finish(self, down: &mut MySqlConnection) -> Result<()> {
        let result = if self.timestamp.is_some() {
            if self.skip_reset {
                let actual: String = sqlx::query_scalar("SELECT CAST(@@timestamp AS CHAR)")
                    .fetch_one(&mut *down)
                    .await?;
                log::warn!("Skip resetting session timestamp after DDL execution due to failpoint session_id={} actual_timestamp={actual} query={}",self.session,self.query);
                Ok(())
            } else {
                down.execute("SET TIMESTAMP = DEFAULT").await.map(|_| ())
            }
        } else {
            Ok(())
        };
        sqlx::query("SET time_zone=?")
            .bind(self.previous_zone)
            .execute(down)
            .await?;
        result?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value as J};

    fn ddl(schema: &J, query: &str) -> Ddl {
        Ddl {
            ts: 100,
            job: json!({"type":5,"binlog":{"TableInfo":schema}}),
            target_job: None,
            table: crate::codec::Table::from_value_mode(schema, "test", "t", true).unwrap(),
            query: query.into(),
            sql_mode: 0,
            renamed_from: None,
        }
    }

    #[test]
    fn origin_defaults_preserve_daylight_saving_transitions() {
        let samples: J = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-timestamp-native.json"
        ))
        .unwrap();
        for sample in samples.as_array().unwrap() {
            let query = sample["query"].as_str().unwrap();
            let event = ddl(&sample["schema"], query);
            assert_eq!(
                origin(
                    &event,
                    zone(sample["zone"].as_str().unwrap().trim_matches('"')).unwrap()
                ),
                sample["timestamp"].as_str().map(str::to_owned),
                "{sample}"
            );
        }
    }

    #[test]
    fn named_zone_projects_only_timestamp_literals_and_keeps_raw_sql() {
        let samples: J = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-timestamp-native.json"
        ))
        .unwrap();
        let mut schema = samples[1]["schema"].clone();
        schema["cols"][0]["default"] = json!("2001-09-09 01:46:40.123456");
        let mut other = schema["cols"][0].clone();
        other["id"] = json!(2);
        other["name"] = json!({"O":"d","L":"d"});
        other["type"]["Tp"] = json!(12);
        schema["cols"].as_array_mut().unwrap().push(other);
        let query="ALTER TABLE `库`.`t`\n ADD COLUMN `c` TIMESTAMP(6) DEFAULT '2001-09-09 01:46:40.123456' COMMENT 'leave \\\\ untouched',\n ADD COLUMN `d` DATETIME(6) DEFAULT '2001-09-09 01:46:40.123456'";
        let event = ddl(&schema, query);
        let local = project_in_zone(&event, zone("Asia/Shanghai").unwrap()).unwrap();
        assert_eq!(
            local.query,
            query.replacen(
                "'2001-09-09 01:46:40.123456'",
                "'2001-09-09 09:46:40.123456'",
                1
            )
        );
        assert_eq!(event.query, query);
        assert_eq!(local.table.fingerprint, event.table.fingerprint);
        let query="CREATE TABLE t(c TIMESTAMP(6) DEFAULT '2001-09-09 01:46:40.123456',id INT) PARTITION BY HASH(id) PARTITIONS 2";
        let event = ddl(&schema, query);
        assert_eq!(
            project_in_zone(&event, zone("Asia/Shanghai").unwrap())
                .unwrap()
                .query,
            query.replacen("01:46:40", "09:46:40", 1)
        );
    }

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn match_failpoint_value_preserves_all_eight_inputs() {
        let query = "ALTER TABLE t ADD COLUMN c2 int";
        let name = format!("original-match-value-{}", uuid::Uuid::new_v4());
        let full_name = format!("ticdc-rs/sql/{name}");
        assert!(!injected(&name, query).await);
        let cases = [
            // A missing value is represented by the native return() no-payload sentinel.
            ("nil", "return()", json!({}), true),
            ("bool-true", "return(true)", json!(true), true),
            ("bool-false", "return(false)", json!(false), false),
            ("empty-string", r#"return("")"#, json!(""), true),
            ("match-string", r#"return("c2")"#, json!("c2"), true),
            ("match-string-case", r#"return("C2")"#, json!("C2"), true),
            ("no-match", r#"return("d2")"#, json!("d2"), false),
            ("unknown-type", "return(123)", json!(123), true),
        ];
        for (case, expression, expected_value, expected) in cases {
            crate::failpoints::enable(&full_name, expression)
                .await
                .unwrap();
            let value = crate::failpoints::value(&full_name).await;
            let actual = injected(&name, query).await;
            crate::failpoints::disable(&full_name).await.unwrap();
            assert_eq!(value, Some(expected_value.clone()), "{case}: payload");
            assert_eq!(actual, expected, "{case}: match");
            assert!(!injected(&name, query).await, "{case}: disabled");
            println!(
                "ORIGINAL_FAILPOINT_CASE {}",
                json!({
                    "case": case, "expression": expression, "query": query,
                    "native_value": expected_value, "expected": expected, "actual": actual
                })
            );
        }
    }
}
