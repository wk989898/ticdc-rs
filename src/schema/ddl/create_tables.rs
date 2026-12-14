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
#[path = "create_tables/tests.rs"]
mod tests;
