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
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn ttl_metadata_is_disabled_preserved_and_validated_without_reading_literals_as_comments() {
        let schema = json!({"ttl_info":{"column":{"O":"t`ime"},"interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":""}});
        let sql = options(&schema, 0).unwrap();
        assert!(sql.contains("`t``ime` + INTERVAL 1 DAY"));
        assert!(sql.contains("TTL_ENABLE='OFF'") && !sql.contains("TTL_JOB_INTERVAL"));
        assert_eq!(clauses(&sql).unwrap().len(), 2);
        let native: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/ddl-attributes-native.json"
        ))
        .unwrap();
        for i in 1..=20 {
            assert_eq!(
                unit(i).unwrap(),
                native["units"][i as usize].as_str().unwrap()
            );
        }
        assert!(unit(0).is_err() && unit(21).is_err());
        assert!(options(&json!({"ttl_info":{"column":{"O":"t"},"interval_expr":"1; DROP TABLE t","interval_time_unit":5}}),0).is_err());
        assert!(options(&json!({}), 0).unwrap().is_empty());
        assert!(
            clauses("CREATE TABLE t(c VARCHAR(50) DEFAULT '/*T![ttl] TTL_ENABLE=ON */')")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn omitted_ttl_job_interval_matches_go_and_only_accepts_the_modern_default() {
        let mut schema = json!({"ttl_info":{"column":{"O":"t"},"interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":""}});
        let omitted = options(&schema, 0).unwrap();
        assert!(!omitted.contains("TTL_JOB_INTERVAL"));
        let native: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/ddl-attributes-native.json"
        ))
        .unwrap();
        let go = native["queries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| {
                case["sql"]
                    .as_str()
                    .unwrap()
                    .starts_with("CREATE TABLE ttl_t1(")
            })
            .unwrap()["restored"]
            .as_str()
            .unwrap();
        assert_eq!(clauses(&omitted).unwrap(), clauses(go).unwrap());
        validate(&schema, "TiDB-v6.5.12", &omitted).unwrap();
        let modern = format!("{omitted} /*T![ttl] TTL_JOB_INTERVAL='1h' */");
        validate(&schema, "TiDB-v8.5.8", &modern).unwrap();
        assert!(validate(&schema, "TiDB-v8.5.8", &modern.replace("'1h'", "'2h'")).is_err());
        assert!(validate(
            &schema,
            "TiDB-v8.5.8",
            &format!("{modern} /*T![ttl] TTL_JOB_INTERVAL='1h' */")
        )
        .is_err());
        assert!(validate(&schema, "TiDB-v6.5.12", &omitted.replace("'OFF'", "'ON'")).is_err());
        schema["ttl_info"]["job_interval"] = json!("1h");
        assert!(options(&schema, 0)
            .unwrap()
            .contains("TTL_JOB_INTERVAL='1h'"));
        assert!(validate(&schema, "TiDB-v6.5.12", &omitted).is_err());
        validate(&schema, "TiDB-v8.5.8", &modern).unwrap();
        schema["ttl_info"]["job_interval"] = json!("7h");
        validate(&schema, "TiDB-v8.5.8", &options(&schema, 0).unwrap()).unwrap();
        assert!(validate(&schema, "TiDB-v8.5.8", &modern).is_err());
        assert!(validate(&json!({}), "TiDB-v8.5.8", &modern).is_err());
        schema["ttl_info"]["job_interval"] = json!("bad*/");
        assert!(options(&schema, 0).is_err());
    }
}
