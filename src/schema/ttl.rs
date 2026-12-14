//! TiDB TTL stays descriptive on the downstream: only upstream TTL deletions
//! drive replicated data changes. MySQL ignores the TiDB special comments.
use crate::codec::{quote, sql_string, Table};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlparser::{
    dialect::MySqlDialect,
    tokenizer::{Token, Tokenizer, Whitespace},
};

fn unit(kind: u64) -> Result<&'static str> {
    const UNITS: [&str; 21] = [
        "",
        "MICROSECOND",
        "SECOND",
        "MINUTE",
        "HOUR",
        "DAY",
        "WEEK",
        "MONTH",
        "QUARTER",
        "YEAR",
        "SECOND_MICROSECOND",
        "MINUTE_MICROSECOND",
        "MINUTE_SECOND",
        "HOUR_MICROSECOND",
        "HOUR_SECOND",
        "HOUR_MINUTE",
        "DAY_MICROSECOND",
        "DAY_SECOND",
        "DAY_MINUTE",
        "DAY_HOUR",
        "YEAR_MONTH",
    ];
    UNITS
        .get(kind as usize)
        .copied()
        .filter(|s| !s.is_empty())
        .context("invalid TTL interval unit")
}

pub(crate) fn options(schema: &Value, mode: u64) -> Result<String> {
    let ttl = &schema["ttl_info"];
    if ttl.is_null() {
        return Ok(String::new());
    }
    let column = ttl["column"]["O"].as_str().context("missing TTL column")?;
    let interval = ttl["interval_expr"]
        .as_str()
        .context("missing TTL interval expression")?;
    let parsed = crate::expression::parse(interval).context("invalid TTL interval expression")?;
    ensure!(
        matches!(&parsed, sqlparser::ast::Expr::Value(_))
            || matches!(&parsed,sqlparser::ast::Expr::Prefixed {prefix,value} if prefix.value.starts_with('_') && matches!(value.as_ref(),sqlparser::ast::Expr::Value(_))),
        "TTL interval must be a native literal"
    );
    let interval = crate::expression::render(interval, mode);
    let unit = unit(
        ttl["interval_time_unit"]
            .as_u64()
            .context("missing TTL interval unit")?,
    )?;
    let job = ttl["job_interval"].as_str().unwrap_or("");
    let result = format!("TTL={} + INTERVAL {interval} {unit}", quote(column));
    ensure!(
        !result.contains("*/") && !job.contains("*/"),
        "TTL option cannot close a special comment"
    );
    let mut options = format!(" /*T![ttl] {result} */ /*T![ttl] TTL_ENABLE='OFF' */");
    if !job.is_empty() {
        options.push_str(&format!(
            " /*T![ttl] TTL_JOB_INTERVAL={} */",
            sql_string(job, mode)
        ));
    }
    Ok(options)
}

pub(crate) fn alter_sql(table: &Table, mode: u64) -> Result<String> {
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let suffix = if schema["ttl_info"].is_null() {
        " /*T![ttl] REMOVE TTL */".into()
    } else {
        options(&schema, mode)?
    };
    Ok(format!("ALTER TABLE {}{suffix}", table.qualified))
}

fn clauses(sql: &str) -> Result<Vec<String>> {
    let mut result = Vec::new();
    for token in Tokenizer::new(&MySqlDialect {}, sql).tokenize()? {
        if let Token::Whitespace(Whitespace::MultiLineComment(comment)) = token {
            if let Some(body) = comment.trim_start().strip_prefix("T![ttl]") {
                result.push(crate::expression::canonical(body.trim()));
            }
        }
    }
    result.sort();
    Ok(result)
}

pub(crate) fn validate(schema: &Value, version: &str, create: &str) -> Result<()> {
    if !version.contains("TiDB") {
        return Ok(());
    }
    let mut actual = clauses(create)?;
    let expected = clauses(&options(schema, 0)?)?;
    // Newer TiDB versions print their default even when the source did not
    // configure it. Only that one exact default can be implicit.
    if !schema["ttl_info"].is_null()
        && schema["ttl_info"]["job_interval"]
            .as_str()
            .unwrap_or("")
            .is_empty()
    {
        let default = crate::expression::canonical("TTL_JOB_INTERVAL='1h'");
        if let Some(position) = actual.iter().position(|clause| *clause == default) {
            actual.remove(position);
        }
    }
    ensure!(
        actual == expected,
        "TTL definition mismatch: expected {expected:?}, actual {actual:?}"
    );
    Ok(())
}

#[cfg(test)]
#[path = "ttl/tests.rs"]
mod tests;
