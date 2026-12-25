//! SQL expression rendering shared by generated columns and partition metadata.
use crate::codec::{quote, sql_string};
use anyhow::{ensure, Context, Result};
use sqlparser::{
    ast::{
        BinaryOperator, CastKind, CharacterLength, ColumnOption, DataType, Expr,
        GeneratedExpressionMode, Ident, ObjectName, ObjectNamePart, TableConstraint, VisitMut,
        VisitorMut,
    },
    dialect::MySqlDialect,
    keywords::Keyword,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};
use std::{collections::HashMap, ops::ControlFlow};

struct Normalize;
impl VisitorMut for Normalize {
    type Break = ();
    fn post_visit_ident(&mut self, ident: &mut Ident) -> ControlFlow<()> {
        ident.value.make_ascii_lowercase();
        ident.quote_style = None;
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, expression: &mut Expr) -> ControlFlow<()> {
        if let Expr::Nested(inner) = expression {
            *expression = *inner.clone();
        }
        if let Expr::Prefixed { prefix, .. } = expression {
            if prefix.value == "_utf8mb3" {
                prefix.value = "_utf8".into();
            }
        }
        if let Expr::Collate { collation, .. } = expression {
            for part in &mut collation.0 {
                if let ObjectNamePart::Identifier(ident) = part {
                    if let Some(suffix) = ident.value.strip_prefix("utf8mb3_") {
                        ident.value = format!("utf8_{suffix}");
                    }
                }
            }
        }
        if let Expr::Convert {
            data_type, charset, ..
        } = expression
        {
            if let Some(charset) = charset {
                for part in &mut charset.0 {
                    if let ObjectNamePart::Identifier(ident) = part {
                        if ident.value == "utf8mb3" {
                            ident.value = "utf8".into();
                        }
                    }
                }
            }
            if matches!(data_type, Some(DataType::Char(_) | DataType::Character(_)))
                && charset.is_none()
            {
                *charset = Some(ObjectName::from(vec![Ident::new("utf8mb4")]));
            }
            if let Some(DataType::Character(length)) = data_type {
                *data_type = Some(DataType::Char(*length));
            }
        }
        if let Expr::Convert {
            is_try: false,
            expr,
            data_type: Some(DataType::Char(length)),
            charset: Some(charset),
            target_before_value: false,
            styles,
        } = expression
        {
            if charset.to_string() == "binary" && styles.is_empty() {
                let length = match length {
                    None => Some(None),
                    Some(CharacterLength::IntegerLength { length, unit: None }) => {
                        Some(Some(*length))
                    }
                    _ => None,
                };
                if let Some(length) = length {
                    *expression = Expr::Cast {
                        kind: CastKind::Cast,
                        expr: expr.clone(),
                        data_type: DataType::Binary(length),
                        format: None,
                    };
                }
            }
        }
        if let Expr::BinaryOp { left, op, right } = expression {
            if matches!(
                op,
                BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::Gt
                    | BinaryOperator::LtEq
                    | BinaryOperator::GtEq
                    | BinaryOperator::Spaceship
            ) {
                normalize_ascii_comparison(left, right);
                normalize_ascii_comparison(right, left);
            }
        }
        ControlFlow::Continue(())
    }
}

fn normalize_ascii_comparison(collated: &Expr, literal: &mut Expr) {
    let Expr::Collate { collation, .. } = collated else {
        return;
    };
    if !matches!(
        collation.to_string().as_str(),
        "latin1_bin" | "utf8_bin" | "utf8mb4_bin"
    ) {
        return;
    }
    let Expr::Prefixed { prefix, value } = literal else {
        return;
    };
    // MySQL coerces an ASCII constant's introducer to the other operand's
    // explicitly pinned collation in SHOW CREATE. Preserve charset-sensitive
    // literals everywhere else, including CHARSET(), CONCAT() and non-ASCII.
    if matches!(
        prefix.value.as_str(),
        "_ascii" | "_latin1" | "_utf8" | "_utf8mb4"
    ) && matches!(value.as_ref(),Expr::Value(v) if matches!(&v.value,sqlparser::ast::Value::SingleQuotedString(s) if s.is_ascii()))
    {
        prefix.value = "_ascii".into();
    }
}

fn normalized(mut expression: Expr) -> Expr {
    let _ = expression.visit(&mut Normalize);
    expression
}

pub(crate) fn normalize_query(mut query: sqlparser::ast::Query) -> sqlparser::ast::Query {
    let _ = query.visit(&mut Normalize);
    query
}

pub fn parse(expression: &str) -> Result<Expr> {
    let mut parser = Parser::new(&MySqlDialect {}).with_tokens(expression_tokens(expression)?);
    let expression = parser.parse_expr()?;
    ensure!(
        parser.peek_token().token == Token::EOF,
        "trailing generated expression tokens"
    );
    Ok(normalized(expression))
}

/// SHOW CREATE contains valid SQL; MySQL's GENERATION_EXPRESSION can contain
/// extra display escaping. Parse only column definitions, independent of the
/// trailing engine/partition options. AST equality preserves operator binding.
pub fn generated_columns(ddl: &str) -> Result<HashMap<String, (Expr, bool)>> {
    let mut result = HashMap::new();
    for tokens in definitions(ddl)? {
        collect_generated(&tokens, &mut result)?;
    }
    Ok(result)
}

/// MySQL escapes EXPRESSION for display in INFORMATION_SCHEMA. SHOW CREATE
/// preserves valid SQL, including introducers, quoted JSON paths and literals.
pub fn index_expressions(ddl: &str) -> Result<HashMap<(String, u64), Expr>> {
    let mut result = HashMap::new();
    for tokens in definitions(ddl)? {
        if !matches!(tokens.first(), Some(Token::Word(w)) if matches!(w.keyword, Keyword::KEY | Keyword::INDEX | Keyword::UNIQUE))
        {
            continue;
        }
        let constraint = Parser::new(&MySqlDialect {})
            .with_tokens(tokens)
            .parse_optional_table_constraint()?;
        let (name, columns) = match constraint {
            Some(TableConstraint::Index(index)) => (index.name, index.columns),
            Some(TableConstraint::Unique(index)) => (index.index_name, index.columns),
            _ => continue,
        };
        let name = name
            .context("missing target index name")?
            .value
            .to_ascii_lowercase();
        for (i, col) in columns.into_iter().enumerate() {
            if matches!(col.column.expr, Expr::Nested(_)) {
                result.insert((name.clone(), i as u64 + 1), normalized(col.column.expr));
            }
        }
    }
    Ok(result)
}

/// Index predicates are separate from their key expressions. Reading each
/// definition also handles TiDB's WHERE extension to ALTER/CREATE TABLE.
pub fn index_predicates(ddl: &str) -> Result<HashMap<String, Expr>> {
    let mut result = HashMap::new();
    for tokens in definitions(ddl)? {
        if !matches!(tokens.first(), Some(Token::Word(w)) if matches!(w.keyword, Keyword::KEY | Keyword::INDEX | Keyword::UNIQUE))
        {
            continue;
        }
        let mut depth = 0usize;
        let at = tokens.iter().position(|t| {
            match t { Token::LParen => depth += 1, Token::RParen => depth -= 1, _ => () }
            depth == 0 && matches!(t, Token::Word(w) if w.quote_style.is_none() && w.keyword == Keyword::WHERE)
        });
        let Some(at) = at else {
            continue;
        };
        let constraint = Parser::new(&MySqlDialect {})
            .with_tokens(tokens[..at].to_vec())
            .parse_optional_table_constraint()?;
        let name = match constraint {
            Some(TableConstraint::Index(i)) => i.name,
            Some(TableConstraint::Unique(i)) => i.index_name,
            _ => None,
        }
        .context("missing partial index name")?
        .value
        .to_ascii_lowercase();
        let mut parser = Parser::new(&MySqlDialect {}).with_tokens(tokens[at + 1..].to_vec());
        let expression = parser.parse_expr()?;
        ensure!(
            parser.peek_token().token == Token::EOF,
            "trailing target index predicate tokens"
        );
        ensure!(
            result.insert(name, normalized(expression)).is_none(),
            "duplicate partial index definition"
        );
    }
    Ok(result)
}

fn definitions(ddl: &str) -> Result<Vec<Vec<Token>>> {
    let tokens = expression_tokens(ddl)?;
    let mut result = Vec::new();
    let mut depth = 0;
    let mut start = 0;
    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => {
                depth += 1;
                if depth == 1 {
                    start = i + 1;
                }
            }
            Token::Comma if depth == 1 => {
                result.push(tokens[start..i].to_vec());
                start = i + 1;
            }
            Token::RParen => {
                if depth == 1 {
                    result.push(tokens[start..i].to_vec());
                    return Ok(result);
                }
                depth -= 1;
            }
            _ => {}
        }
    }
    anyhow::bail!("missing SHOW CREATE column definitions")
}

/// sqlparser handles CONVERT(expr, CHAR(n) CHARACTER SET cs), but not MySQL's
/// equivalent CAST syntax. Comparison preserves the target's actual collation;
/// rendering pins inner conversions to TiDB's binary charset defaults.
fn expression_tokens(sql: &str) -> Result<Vec<Token>> {
    cast_tokens(sql, false)
}

fn cast_tokens(sql: &str, pin_inner: bool) -> Result<Vec<Token>> {
    let mut tokens = Tokenizer::new(&MySqlDialect {}, sql)
        .tokenize()?
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let mut root = 0;
    while tokens.get(root) == Some(&Token::LParen)
        && matching_paren(&tokens, root) == Some(tokens.len() - root - 1)
    {
        root += 1;
    }
    for i in (0..tokens.len()).rev() {
        let cast = keyword(tokens.get(i), Keyword::CAST);
        if !(cast || keyword(tokens.get(i), Keyword::CONVERT))
            || tokens.get(i + 1) != Some(&Token::LParen)
        {
            continue;
        }
        let mut depth = 1;
        let mut as_at = None;
        let mut end = i + 2;
        while end < tokens.len() {
            match tokens[end] {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ if depth == 1
                    && (cast && keyword(tokens.get(end), Keyword::AS)
                        || !cast && tokens[end] == Token::Comma) =>
                {
                    as_at = Some(end)
                }
                _ => {}
            }
            end += 1;
        }
        let Some(as_at) = as_at else {
            continue;
        };
        if end == tokens.len()
            || !matches!(tokens.get(as_at+1), Some(Token::Word(w)) if matches!(w.keyword, Keyword::CHAR | Keyword::CHARACTER) && w.quote_style.is_none())
        {
            continue;
        }
        tokens[i] = Token::make_keyword("CONVERT");
        tokens[as_at] = Token::Comma;
        // CHAR(n)'s optional length is a nested group. A charset clause can
        // only follow that type, so literals or identifiers inside expr stay intact.
        let charset_at = (as_at + 2..end).find(|&j| keyword(tokens.get(j), Keyword::CHARSET));
        if let Some(j) = charset_at {
            tokens.splice(
                j..j + 1,
                [Token::make_keyword("CHARACTER"), Token::make_keyword("SET")],
            );
            end += 1;
        }
        if pin_inner
            && !(i == root && end + root == tokens.len() - 1)
            && !keyword(tokens.get(end + 1), Keyword::COLLATE)
        {
            let cs_at = (as_at + 2..end).find(|&j| keyword(tokens.get(j), Keyword::SET));
            let cs = if let Some(j) = cs_at {
                match tokens.get(j + 1) {
                    Some(Token::Word(w)) => w.value.to_ascii_lowercase(),
                    _ => anyhow::bail!("missing CHAR CAST charset"),
                }
            } else {
                tokens.splice(
                    end..end,
                    [
                        Token::make_keyword("CHARACTER"),
                        Token::make_keyword("SET"),
                        Token::make_keyword("utf8mb4"),
                    ],
                );
                end += 3;
                "utf8mb4".into()
            };
            let cs = if cs == "utf8mb3" { "utf8" } else { &cs };
            let collation = if cs == "binary" {
                "binary".into()
            } else {
                format!("{cs}_bin")
            };
            tokens.splice(
                end + 1..end + 1,
                [
                    Token::make_keyword("COLLATE"),
                    Token::make_word(&collation, Some('`')),
                    Token::RParen,
                ],
            );
            tokens.insert(i, Token::LParen);
        }
    }
    Ok(tokens)
}

fn matching_paren(tokens: &[Token], start: usize) -> Option<usize> {
    let mut depth = 0;
    for (i, t) in tokens.iter().enumerate().skip(start) {
        match t {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
    }
    None
}

pub fn has_char_cast(sql: &str) -> Result<bool> {
    let tokens = expression_tokens(sql)?;
    if !tokens.iter().any(|t| keyword(Some(t), Keyword::CONVERT))
        || !tokens
            .iter()
            .any(|t| keyword(Some(t), Keyword::CHAR) || keyword(Some(t), Keyword::CHARACTER))
    {
        return Ok(false);
    }
    struct Find(bool);
    impl VisitorMut for Find {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if matches!(
                expr,
                Expr::Convert {
                    data_type: Some(DataType::Char(_)),
                    ..
                }
            ) {
                self.0 = true;
            }
            ControlFlow::Continue(())
        }
    }
    let mut parser = Parser::new(&MySqlDialect {}).with_tokens(tokens);
    let mut expr = normalized(parser.parse_expr()?);
    ensure!(
        parser.peek_token().token == Token::EOF,
        "trailing generated expression tokens"
    );
    let mut find = Find(false);
    let _ = expr.visit(&mut find);
    Ok(find.0)
}

pub fn render_generated(sql: &str, mode: u64) -> Result<String> {
    if !has_char_cast(sql)? {
        return Ok(render(sql, mode));
    }
    let tokens = cast_tokens(sql, true)?;
    let mut out = String::new();
    for (i, t) in tokens.iter().enumerate() {
        if i > 0 && !(matches!(tokens[i - 1], Token::Word(_)) && *t == Token::LParen) {
            out.push(' ');
        }
        out.push_str(&match t {
            Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => sql_string(s, mode),
            _ => t.to_string(),
        });
    }
    Ok(out)
}

pub fn render_index(raw: &serde_json::Value, mode: u64) -> Result<String> {
    let expression = raw["generated_expr_string"]
        .as_str()
        .context("missing index expression")?;
    let sql = render_generated(expression, mode)?;
    let field = &raw["type"];
    if field["Charset"] != "binary" && has_char_cast(expression)? {
        Ok(format!(
            "CAST(({sql}) AS CHAR({}) CHARACTER SET {}) COLLATE {}",
            field["Flen"]
                .as_u64()
                .context("missing index character length")?,
            quote(field["Charset"].as_str().context("missing index charset")?),
            quote(
                field["Collate"]
                    .as_str()
                    .context("missing index collation")?
            )
        ))
    } else {
        Ok(sql)
    }
}

pub fn collation_name(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    name.strip_prefix("utf8mb3_")
        .map(|suffix| format!("utf8_{suffix}"))
        .unwrap_or(name)
}

pub fn charset_name(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    if name == "utf8mb3" {
        "utf8".into()
    } else {
        name
    }
}

fn keyword(token: Option<&Token>, keyword: Keyword) -> bool {
    matches!(token, Some(Token::Word(w)) if w.keyword == keyword && w.quote_style.is_none())
}

fn collect_generated(tokens: &[Token], result: &mut HashMap<String, (Expr, bool)>) -> Result<()> {
    if !tokens
        .iter()
        .any(|t| matches!(t,Token::Word(w) if w.keyword==Keyword::GENERATED))
    {
        return Ok(());
    }
    let column = Parser::new(&MySqlDialect {})
        .with_tokens(tokens.to_vec())
        .parse_column_def()?;
    for option in column.options {
        if let ColumnOption::Generated {
            generation_expr,
            generation_expr_mode,
            ..
        } = option.option
        {
            result.insert(
                column.name.value.to_ascii_lowercase(),
                (
                    normalized(generation_expr.context("missing generated expression")?),
                    generation_expr_mode == Some(GeneratedExpressionMode::Stored),
                ),
            );
        }
    }
    Ok(())
}

// INFORMATION_SCHEMA quotes identifiers and spaces expressions differently in
// TiDB/MySQL. Normalize tokens without confusing an identifier with an operator.
pub fn canonical(expression: &str) -> String {
    tokens(expression, None)
}

// Metadata string literals use ordinary MySQL escapes regardless of the source
// DDL's sql_mode. Render them for the active mode, including NO_BACKSLASH_ESCAPES.
fn tokens(expression: &str, mode: Option<u64>) -> String {
    let mut chars = expression.chars().peekable();
    let mut result = Vec::new();
    while let Some(c) = chars.next() {
        if c == '\'' {
            let mut value = String::new();
            while let Some(c) = chars.next() {
                if c == '\\' {
                    if let Some(c) = chars.next() {
                        value.push(match c {
                            '0' => '\0',
                            'b' => '\u{0008}',
                            'n' => '\n',
                            'r' => '\r',
                            't' => '\t',
                            'Z' => '\u{001a}',
                            _ => c,
                        });
                    }
                } else if c == '\'' {
                    if chars.peek() == Some(&'\'') {
                        value.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                } else {
                    value.push(c);
                }
            }
            result.push(sql_string(&value, mode.unwrap_or(0)));
        } else if c == '`' {
            let mut name = String::new();
            while let Some(c) = chars.next() {
                if c == '`' {
                    if chars.peek() == Some(&'`') {
                        name.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                } else {
                    name.push(c);
                }
            }
            let plain = name.starts_with(|c: char| c.is_alphabetic() || c == '_' || c == '$')
                && name
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == '$');
            if mode.is_some() {
                result.push(quote(&name));
            } else if plain {
                result.push(name.to_ascii_lowercase());
            } else {
                result.push(quote(&name.to_ascii_lowercase()));
            }
        } else if mode.is_some() {
            result.push(c.to_string());
        } else if !c.is_whitespace() {
            let word = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
            let mut token = c.to_ascii_lowercase().to_string();
            if word(c) {
                while chars.peek().is_some_and(|c| word(*c)) {
                    token.push(chars.next().unwrap().to_ascii_lowercase());
                }
            }
            result.push(token);
        }
    }
    if mode.is_some() {
        result.concat()
    } else {
        result.join(" ")
    }
}

pub fn render(expression: &str, mode: u64) -> String {
    tokens(expression, Some(mode))
}

#[cfg(test)]
mod tests {
    #[test]
    fn partial_index_predicates_preserve_binding_literals_and_visibility_options() {
        let ddl = "CREATE TABLE t (id INT, v VARCHAR(30), KEY a(v) INVISIBLE WHERE (id>100), KEY b((LOWER(v))) WHERE v<>'INVISIBLE') ENGINE=InnoDB";
        let predicates = super::index_predicates(ddl).unwrap();
        assert_eq!(predicates.len(), 2);
        assert_eq!(predicates["a"], super::parse("id>100").unwrap());
        assert_eq!(predicates["b"], super::parse("v<>'INVISIBLE'").unwrap());
        assert_ne!(predicates["b"], super::parse("v<>'invisible'").unwrap());
    }

    use super::*;
    #[test]
    fn real_char_casts_keep_charset_length_and_binary_semantics() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/char-cast-tables.json"))
                .unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            let schema = &fixture["table_info"];
            for ddl in ["show_create", "mysql_show_create"] {
                let ddl = fixture[ddl].as_str().unwrap();
                let generated = generated_columns(ddl).unwrap();
                let indexes = index_expressions(ddl).unwrap();
                for col in schema["cols"].as_array().unwrap().iter().filter(|c| {
                    c["generated_expr_string"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty())
                }) {
                    let expr = parse(col["generated_expr_string"].as_str().unwrap()).unwrap();
                    if col["hidden"] == true {
                        assert_eq!(
                            indexes[&("fx".into(), 1)],
                            expr,
                            "{} {ddl}",
                            fixture["name"]
                        );
                    } else {
                        assert_eq!(generated["g"].0, expr, "{} {ddl}", fixture["name"]);
                    }
                }
            }
        }
        let implicit = parse("CAST(s AS CHAR(30))").unwrap();
        assert_eq!(
            parse("CAST(s AS CHAR)").unwrap(),
            parse("CAST(s AS CHAR CHARSET utf8mb4)").unwrap()
        );
        assert_eq!(
            parse("CAST(s AS CHAR(8) CHARSET utf8) COLLATE utf8_bin").unwrap(),
            parse("CAST(s AS CHAR(8) CHARSET utf8mb3) COLLATE utf8mb3_bin").unwrap()
        );
        assert_eq!(
            implicit,
            parse("CONVERT(`s`,CHARACTER(30) CHARACTER SET utf8mb4)").unwrap()
        );
        for different in [
            "CAST(s AS CHAR(31))",
            "CAST(s AS CHAR(30) CHARSET latin1)",
            "CAST(s AS BINARY(30))",
            "CAST(s AS CHAR(30) CHARSET utf8)",
        ] {
            assert_ne!(implicit, parse(different).unwrap(), "{different}");
        }
        assert_ne!(
            parse("CAST(s AS CHAR(8) CHARSET latin1) COLLATE latin1_bin").unwrap(),
            parse("CAST(s AS CHAR(8) CHARSET latin1) COLLATE latin1_swedish_ci").unwrap()
        );
    }

    #[test]
    fn nested_casts_and_charset_keywords_inside_values_keep_their_binding() {
        let sql="CAST(CONCAT(`CHARSET`, ':charset latin1 cast(x as char(1))', CAST(s AS CHAR(7) CHARSET latin1)) AS CHAR(30) CHARSET utf8mb4)";
        let equivalent="CONVERT(CONCAT(`charset`, ':charset latin1 cast(x as char(1))',CONVERT(s,CHAR(7) CHARACTER SET latin1)),CHAR(30) CHARACTER SET utf8mb4)";
        assert_eq!(parse(sql).unwrap(), parse(equivalent).unwrap());
        let swapped="CONVERT(CONCAT(`charset`, ':charset latin1 cast(x as char(1))',CONVERT(s,CHAR(7) CHARACTER SET utf8mb4)),CHAR(30) CHARACTER SET latin1)";
        assert_ne!(parse(sql).unwrap(), parse(swapped).unwrap());
        for bad in [
            "CAST(s AS CHAR(8) CHARSET)",
            "CAST(s AS CHAR(8) CHARSET latin1) +",
            "CAST(s AS CHAR(8) CHARSET latin1 extra)",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
    }
    #[test]
    fn rendered_char_comparisons_keep_binary_collation_and_quoted_values() {
        let sql = r#"CAST(CONCAT(s,'quo\'te\\path') AS CHAR(30) CHARSET latin1)='A'"#;
        let rendered = render_generated(sql, 0).unwrap();
        let expected = r#"(CAST(CONCAT(s,'quo\'te\\path') AS CHAR(30) CHARSET latin1) COLLATE latin1_bin)='A'"#;
        assert_eq!(parse(&rendered).unwrap(), parse(expected).unwrap());
        assert!(has_char_cast("CAST(s AS CHAR(30)) +").is_err());
        assert!(!has_char_cast("CAST(s AS BINARY(30))").unwrap());
        let raw = serde_json::json!({"generated_expr_string":"CAST(s AS CHAR(30) CHARSET latin1)","type":{"Flen":30,"Charset":"latin1","Collate":"latin1_bin"}});
        let rendered = render_index(&raw, 0).unwrap();
        assert_eq!(parse(&rendered).unwrap(),parse("CAST(CAST(s AS CHAR(30) CHARSET latin1) AS CHAR(30) CHARSET latin1) COLLATE latin1_bin").unwrap());
        assert!(!rendered.contains("USING"));
        assert_eq!(
            parse("(CAST(s AS CHAR(30) CHARSET latin1) COLLATE latin1_bin)=_utf8mb4'A'").unwrap(),
            parse("(CAST(s AS CHAR(30) CHARSET latin1) COLLATE latin1_bin)=_latin1'A'").unwrap()
        );
        assert_ne!(
            parse("CHARSET(_utf8mb4'A')").unwrap(),
            parse("CHARSET(_latin1'A')").unwrap()
        );
        assert_ne!(
            parse("(s COLLATE latin1_bin)=_utf8mb4'é'").unwrap(),
            parse("(s COLLATE latin1_bin)=_latin1'é'").unwrap()
        );
    }
    #[test]
    fn functional_indexes_compare_real_tidb_and_mysql_sql_with_json_literals() {
        for raw in [
            include_str!("../../tests/fixtures/expression-index-table.json"),
            include_str!("../../tests/fixtures/expression-index-json.json"),
        ] {
            let schema: serde_json::Value = serde_json::from_str(raw).unwrap();
            for field in ["_show_create", "_mysql_show_create"] {
                let Some(ddl) = schema[field].as_str() else {
                    continue;
                };
                let expressions = index_expressions(ddl).unwrap();
                for index in schema["index_info"].as_array().unwrap() {
                    for (i, key) in index["idx_cols"].as_array().unwrap().iter().enumerate() {
                        let col = crate::codec::index_column(&schema, key).unwrap();
                        if col["hidden"] == true {
                            assert_eq!(
                                expressions[&(
                                    index["idx_name"]["L"].as_str().unwrap().into(),
                                    i as u64 + 1
                                )],
                                parse(col["generated_expr_string"].as_str().unwrap()).unwrap()
                            );
                        }
                    }
                }
            }
        }
    }
    #[test]
    fn real_generated_definitions_match_tidb_and_mysql_without_losing_binding() {
        let fixtures: serde_json::Value =
            serde_json::from_str(include_str!("../../tests/fixtures/generated-tables.json"))
                .unwrap();
        for fixture in fixtures["tables"].as_array().unwrap() {
            for field in ["show_create", "mysql_show_create"] {
                let Some(ddl) = fixture[field].as_str() else {
                    continue;
                };
                let actual = generated_columns(ddl).unwrap();
                for col in fixture["table_info"]["cols"].as_array().unwrap() {
                    let expression = col["generated_expr_string"].as_str().unwrap();
                    if expression.is_empty() {
                        continue;
                    }
                    let name = col["name"]["L"].as_str().unwrap();
                    let (expr, stored) = actual.get(name).unwrap();
                    assert_eq!(
                        *expr,
                        parse(expression).unwrap(),
                        "{} {field} {name}",
                        fixture["name"]
                    );
                    assert_eq!(*stored, col["generated_stored"] == true);
                }
            }
        }
        assert_eq!(parse("(n+1)*2").unwrap(), parse("((`N`+1)*2)").unwrap());
        assert_ne!(parse("(n+1)*2").unwrap(), parse("n+1*2").unwrap());
        assert_ne!(parse("`n+1`").unwrap(), parse("n+1").unwrap());
        assert_ne!(
            parse("concat(s,'A B')").unwrap(),
            parse("concat(s,'ab')").unwrap()
        );
        assert!(parse("n+1; SELECT 1").is_err());
    }
}
