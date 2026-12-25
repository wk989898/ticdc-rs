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
mod tests {
    use super::*;
    use serde_json::{json, Value};
    fn bytes(s: &str) -> Vec<u8> {
        s.as_bytes()
            .chunks_exact(2)
            .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
            .collect()
    }
    #[test]
    fn native_go_vectors_keep_float32_bits_and_exact_fixed_point_text() {
        let samples: Vec<Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/vector-native.json")).unwrap();
        assert_eq!(samples.len(), 132);
        for sample in samples {
            let raw = bytes(sample["binary"].as_str().unwrap());
            let expected = sample["text"].as_str().unwrap();
            assert_eq!(decode(&raw, None).unwrap(), expected);
            assert_eq!(text(expected, None).unwrap(), expected);
            assert_eq!(encode(expected).unwrap(), raw);
        }
    }
    #[test]
    fn malformed_and_wrong_dimension_vectors_are_rejected_without_truncation() {
        let raw = encode("[1,-0,0.1]").unwrap();
        for end in 0..raw.len() {
            assert!(decode(&raw[..end], None).is_err());
        }
        let mut extra = raw.clone();
        extra.push(0);
        assert!(decode(&extra, None).is_err());
        assert!(decode(&raw, Some(2)).is_err());
        assert!(sql("[1,2]", Some(3)).is_err());
        for bad in [
            "null", "{}", "[null]", "[true]", "[\"1\"]", "[1e100]", "[NaN]", "[1] x",
        ] {
            assert!(text(bad, None).is_err(), "{bad}");
        }
        for bits in [
            f32::NAN.to_bits(),
            f32::INFINITY.to_bits(),
            f32::NEG_INFINITY.to_bits(),
        ] {
            let mut raw = 1u32.to_le_bytes().to_vec();
            raw.extend(bits.to_le_bytes());
            assert!(decode(&raw, None).is_err());
        }
        assert!(dimension(-2).is_err());
        assert!(dimension(16384).is_err());
        assert_eq!(dimension(-1).unwrap(), None);
        assert_eq!(decode(&[0, 0, 0, 0], Some(0)).unwrap(), "[]");
    }
    #[test]
    fn fallback_rewrites_only_vector_column_definitions_and_keeps_other_sql_bytes() {
        let query="CREATE TABLE `库`.`表` (`id` INT PRIMARY KEY, `向量` VECTOR(3) NOT NULL COMMENT 'vector', note VARCHAR(20) DEFAULT 'quote''s\\tail') PARTITION BY HASH(id) PARTITIONS 2";
        assert_eq!(
            rewrite(query).unwrap(),
            query.replace("VECTOR(3) NOT NULL COMMENT 'vector'", "LONGTEXT ")
        );
        assert_eq!(rewrite("ALTER TABLE t ADD COLUMN v VECTOR(3) COMMENT 'a' AFTER id, MODIFY COLUMN w VECTOR(2) NOT NULL FIRST").unwrap(),"ALTER TABLE t ADD COLUMN v LONGTEXT AFTER id, MODIFY COLUMN w LONGTEXT FIRST");
        assert_eq!(
            rewrite("ALTER TABLE t CHANGE COLUMN v new_v VECTOR(5) COMMENT 'x'").unwrap(),
            "ALTER TABLE t CHANGE COLUMN v new_v LONGTEXT "
        );
        for query in [
            "CREATE TABLE vector_names (v VARCHAR(10) DEFAULT 'VECTOR(3)')",
            "CREATE VIEW vector_view AS SELECT 'vector' AS v",
        ] {
            assert_eq!(rewrite(query).unwrap(), query);
        }
    }
    #[test]
    fn vector_fallback_is_explicit_and_uses_the_native_tidb_version_threshold() {
        for v in ["1", "t", "T", "true", "TRUE", "True"] {
            assert!(requested(&format!("mysql://localhost/?has-vector-type={v}")).unwrap());
        }
        for v in ["", "0", "false", "FALSE", "False", "f", "F"] {
            assert!(!requested(&format!("mysql://localhost/?has-vector-type={v}")).unwrap());
        }
        assert!(requested("mysql://localhost/?has-vector-type=yes").is_err());
        for v in [
            "5.7.25-TiDB-v8.4.0",
            "5.7.25-TiDB-v8.5.8",
            "8.0.11-TiDB-v9.0.0-alpha",
        ] {
            assert!(supports(v), "{v}");
        }
        for v in [
            "8.2.0",
            "5.7.25-TiDB-v8.3.1",
            "5.7.25-TiDB-v8.4.0-alpha",
            "5.7.25-TiDB-unknown",
        ] {
            assert!(!supports(v), "{v}");
        }
    }
    #[test]
    fn both_tikv_row_formats_preserve_vector_strings_despite_the_binary_flag() {
        let schema = json!({"id":42,"name":{"O":"vectors"},"pk_is_handle":true,"cols":[
            {"id":1,"name":{"O":"id","L":"id"},"state":5,"type":{"Tp":3,"Flag":3,"Flen":11,"Charset":"binary","Collate":"binary"}},
            {"id":2,"name":{"O":"embedding","L":"embedding"},"state":5,"type":{"Tp":225,"Flag":128,"Flen":3,"Charset":"binary","Collate":"binary"}}
        ]});
        let table = crate::codec::Table::from_value(&schema, "test", "vectors").unwrap();
        let vector = encode("[0.1,-0,1.5]").unwrap();
        let mut v2 = vec![128, 0, 1, 0, 0, 0, 2];
        v2.extend((vector.len() as u16).to_le_bytes());
        v2.extend(&vector);
        let mut v1 = vec![8, 4, 20];
        v1.extend(&vector);
        for raw in [v1, v2] {
            let values = table.decode(&raw, vec![Some("7".into())]).unwrap();
            assert_eq!(values[1], "'[0.1,-0,1.5]'");
            let column = &table.columns[1];
            assert_eq!(
                column.wire_literal(&values[1]).unwrap(),
                json!("[0.1,-0,1.5]")
            );
            assert_eq!(column.checksum_value(&values[1], &vector).unwrap(), vector);
            assert_eq!(column.canal_type(true).unwrap(), "vector(3)");
        }
        assert!(table
            .create_sql(0)
            .unwrap()
            .contains("`embedding` vector(3)"));
    }
}
