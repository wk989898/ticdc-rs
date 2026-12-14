#[cfg(test)]
pub(super) fn names(query: &str, default_schema: &str) -> Result<Vec<Name>> {
    let tokens = Tokenizer::new(&MySqlDialect {}, query)
        .tokenize_with_location()
        .map_err(failed)?;
    let mut statements = Vec::new();
    let mut start = 0;
    for token in tokens {
        if token.token == Token::SemiColon {
            let end = offset(query, token.span.end)?;
            statements.push(start..end);
            start = end;
        }
    }
    if start < query.len() {
        statements.push(start..query.len());
    }
    let mut names = Vec::new();
    for range in statements {
        let sql = &query[range];
        if self::tokens(sql)?.is_empty() {
            continue;
        }
        for mut reference in parse(sql)?.references.tables {
            if reference.source.schema.is_empty() && !reference.source.table.is_empty() {
                reference.source.schema = default_schema.into();
            }
            names.push(reference.source);
        }
    }
    Ok(names)
}
