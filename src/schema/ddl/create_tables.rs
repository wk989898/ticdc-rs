//! A CREATE TABLES job pairs each source statement with TableInfo by ordinal.
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlparser::{
    dialect::MySqlDialect,
    tokenizer::{Token, Tokenizer},
};

pub(super) fn source_query(job: &Value, id: i64) -> Result<String> {
    let query = job["query"]
        .as_str()
        .context("missing CREATE TABLES query")?;
    let infos = job["binlog"]["MultipleTableInfos"]
        .as_array()
        .context("missing CREATE TABLES metadata")?;
    let position = infos
        .iter()
        .position(|info| info["id"].as_i64() == Some(id))
        .context("missing CREATE TABLES member")?;
    // Token locations preserve source spelling and TiDB-specific table options.
    // A semicolon inside a quoted string, identifier or comment is not a token
    // boundary. Count against the full job before applying any table filter.
    let tokens = Tokenizer::new(&MySqlDialect {}, query).tokenize_with_location()?;
    let mut statements = Vec::new();
    let mut start = 0;
    let mut content = false;
    for token in tokens {
        match token.token {
            Token::SemiColon => {
                let end = crate::sql_timestamp::byte_offset(
                    query,
                    token.span.end.line,
                    token.span.end.column,
                )
                .context("invalid CREATE TABLES statement span")?;
                if content {
                    statements.push(query[start..end].trim());
                }
                start = end;
                content = false;
            }
            Token::Whitespace(_) => (),
            _ => content = true,
        }
    }
    if content {
        statements.push(query[start..].trim());
    }
    ensure!(
        statements.len() == infos.len(),
        "CREATE TABLES statement/metadata count mismatch: {} statements for {} tables",
        statements.len(),
        infos.len()
    );
    Ok(statements[position].to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn source_create_tables_keeps_quoted_semicolons_comments_and_unicode_spans() {
        let first = "-- comment ;\nCREATE TABLE `库;表` (`名` varchar(20) DEFAULT '值;尾', id int primary key) COMMENT='a;b';";
        let second =
            "/* ; */ CREATE TABLE b (id int primary key) /*T![auto_rand] AUTO_RANDOM_BASE=5 */";
        let job = json!({"query":format!(" ; {first}\n{second}; -- trailing ;\n"),
            "binlog":{"MultipleTableInfos":[{"id":5},{"id":9}]}});
        assert_eq!(source_query(&job, 5).unwrap(), first);
        assert_eq!(source_query(&job, 9).unwrap(), format!("{second};"));
        let mut unfinished = job.clone();
        unfinished["query"] = json!(format!("{first}\n{second}"));
        assert_eq!(source_query(&unfinished, 9).unwrap(), second);
        assert!(source_query(&job, 10).is_err());
        for query in [
            first.to_owned(),
            format!("{first}{second}; CREATE TABLE c(id int)"),
        ] {
            let mut malformed = job.clone();
            malformed["query"] = json!(query);
            assert!(source_query(&malformed, 5)
                .unwrap_err()
                .to_string()
                .contains("count mismatch"));
        }
    }
}
