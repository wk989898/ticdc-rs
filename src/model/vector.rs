//! TiDB VectorFloat32: a little-endian dimension followed by finite float32s.
use anyhow::{ensure, Context, Result};

pub(crate) fn dimension(value: i64) -> Result<Option<usize>> {
    ensure!(
        (-1..=16383).contains(&value),
        "invalid VECTOR dimension {value}"
    );
    Ok((value >= 0).then_some(value as usize))
}

fn check(values: &[f32], expected: Option<usize>) -> Result<()> {
    ensure!(values.len() <= 16383, "VECTOR exceeds 16383 dimensions");
    ensure!(
        expected.is_none_or(|n| n == values.len()),
        "VECTOR dimension mismatch"
    );
    ensure!(
        values.iter().all(|n| n.is_finite()),
        "non-finite VECTOR element"
    );
    Ok(())
}

fn render(values: &[f32]) -> String {
    format!(
        "[{}]",
        values
            .iter()
            .map(f32::to_string)
            .collect::<Vec<_>>()
            .join(",")
    )
}

pub(crate) fn text(value: &str, expected: Option<usize>) -> Result<String> {
    let values: Vec<f32> = serde_json::from_str(value).context("invalid VECTOR text")?;
    check(&values, expected)?;
    Ok(render(&values))
}

pub(crate) fn decode(raw: &[u8], expected: Option<usize>) -> Result<String> {
    ensure!(raw.len() >= 4, "truncated VECTOR header");
    let count = u32::from_le_bytes(raw[..4].try_into()?) as usize;
    ensure!(
        count <= 16383 && raw.len() == 4 + count * 4,
        "invalid VECTOR payload length"
    );
    let values = raw[4..]
        .chunks_exact(4)
        .map(|v| f32::from_le_bytes(v.try_into().unwrap()))
        .collect::<Vec<_>>();
    check(&values, expected)?;
    Ok(render(&values))
}

pub(crate) fn encode(text: &str) -> Result<Vec<u8>> {
    let values: Vec<f32> = serde_json::from_str(text).context("invalid VECTOR checksum text")?;
    check(&values, None)?;
    let mut result = (values.len() as u32).to_le_bytes().to_vec();
    for value in values {
        result.extend(value.to_le_bytes());
    }
    Ok(result)
}

pub(crate) fn sql(text: &str, expected: Option<usize>) -> Result<String> {
    Ok(format!("'{}'", self::text(text, expected)?))
}

pub(crate) fn requested(uri: &str) -> Result<bool> {
    let url = reqwest::Url::parse(uri)?;
    let value = url
        .query_pairs()
        .find(|(k, _)| k == "has-vector-type")
        .map(|(_, v)| v.into_owned())
        .unwrap_or_default();
    match value.as_str() {
        "" | "0" | "f" | "F" | "false" | "FALSE" | "False" => Ok(false),
        "1" | "t" | "T" | "true" | "TRUE" | "True" => Ok(true),
        _ => anyhow::bail!("invalid has-vector-type boolean"),
    }
}

fn supports(version: &str) -> bool {
    let Some((_, suffix)) = version.split_once("TiDB-v") else {
        return false;
    };
    let mut parts = suffix.splitn(3, '.');
    let parse = |v: Option<&str>| v.and_then(|s| s.parse::<u64>().ok());
    let (Some(major), Some(minor), Some(patch)) =
        (parse(parts.next()), parse(parts.next()), parts.next())
    else {
        return false;
    };
    let digits = patch
        .chars()
        .take_while(char::is_ascii_digit)
        .collect::<String>();
    let Ok(number) = digits.parse::<u64>() else {
        return false;
    };
    (major, minor, number) > (8, 4, 0)
        || (major, minor, number) == (8, 4, 0) && !patch[digits.len()..].starts_with('-')
}

pub(crate) async fn configure(down: &mut sqlx::MySqlConnection, uri: &str) -> Result<()> {
    let convert = if requested(uri)? {
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *down)
            .await?;
        !supports(&version)
    } else {
        false
    };
    sqlx::query("SET @ticdc_rs_vector_to_text=?")
        .bind(convert)
        .execute(down)
        .await?;
    Ok(())
}

pub(crate) async fn fallback(down: &mut sqlx::MySqlConnection) -> Result<bool> {
    let value: u64 =
        sqlx::query_scalar("SELECT CAST(COALESCE(@ticdc_rs_vector_to_text,0) AS UNSIGNED)")
            .fetch_one(down)
            .await?;
    Ok(value != 0)
}

pub(crate) async fn project(down: &mut sqlx::MySqlConnection, query: &str) -> Result<String> {
    if !query.to_ascii_lowercase().contains("vector") || !fallback(down).await? {
        return Ok(query.into());
    }
    rewrite(query)
}

fn rewrite(query: &str) -> Result<String> {
    use sqlparser::{
        ast::{AlterTableOperation, DataType, Ident, Statement},
        dialect::MySqlDialect,
        tokenizer::{Token, Tokenizer},
    };
    let Some(statement) = crate::sql_timestamp::parse(query) else {
        anyhow::bail!("cannot parse VECTOR DDL for SQL fallback");
    };
    let is_vector = |ty: &DataType| matches!(ty,DataType::Custom(name,_) if name.0.len()==1 && name.0[0].as_ident().is_some_and(|n|n.value.eq_ignore_ascii_case("vector")));
    let mut columns: Vec<Ident> = Vec::new();
    match statement {
        Statement::CreateTable(table) => {
            for col in table.columns {
                if is_vector(&col.data_type) {
                    columns.push(col.name);
                }
            }
        }
        Statement::AlterTable(table) => {
            for operation in table.operations {
                match operation {
                    AlterTableOperation::AddColumn { column_def, .. }
                        if is_vector(&column_def.data_type) =>
                    {
                        columns.push(column_def.name)
                    }
                    AlterTableOperation::ChangeColumn {
                        new_name,
                        data_type,
                        ..
                    } if is_vector(&data_type) => columns.push(new_name),
                    AlterTableOperation::ModifyColumn {
                        col_name,
                        data_type,
                        ..
                    } if is_vector(&data_type) => columns.push(col_name),
                    _ => (),
                }
            }
        }
        _ => return Ok(query.into()),
    }
    if columns.is_empty() {
        return Ok(query.into());
    }
    let tokens = Tokenizer::new(&MySqlDialect {}, query)
        .with_unescape(false)
        .tokenize_with_location()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let offset = |l: sqlparser::tokenizer::Location| {
        crate::sql_timestamp::byte_offset(query, l.line, l.column)
            .context("invalid VECTOR DDL source span")
    };
    let mut replacements = Vec::new();
    for column in columns {
        let start = tokens
            .iter()
            .position(|t| t.span.start == column.span.start)
            .context("missing VECTOR column token")?
            + 1;
        ensure!(
            matches!(&tokens.get(start).context("missing VECTOR type token")?.token,Token::Word(w) if w.value.eq_ignore_ascii_case("vector")),
            "invalid VECTOR type span"
        );
        let mut depth = 0;
        let mut end = query.len();
        for token in &tokens[start..] {
            match &token.token {
                Token::LParen => depth += 1,
                Token::RParen if depth > 0 => depth -= 1,
                Token::RParen | Token::Comma | Token::SemiColon if depth == 0 => {
                    end = offset(token.span.start)?;
                    break;
                }
                Token::Word(w)
                    if depth == 0
                        && w.quote_style.is_none()
                        && (w.value.eq_ignore_ascii_case("FIRST")
                            || w.value.eq_ignore_ascii_case("AFTER")) =>
                {
                    end = offset(token.span.start)?;
                    break;
                }
                _ => (),
            }
        }
        replacements.push((offset(tokens[start].span.start)?, end));
    }
    replacements.sort();
    let mut result = query.to_owned();
    for (start, end) in replacements.into_iter().rev() {
        result.replace_range(start..end, "LONGTEXT ");
    }
    Ok(result)
}

#[cfg(test)]
#[path = "vector/tests.rs"]
mod tests;
