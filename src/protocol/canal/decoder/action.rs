//! DDL action classification follows pinned codec/common.GetDDLActionType.
use anyhow::{bail, ensure, Context, Result};
use sqlparser::{
    ast::{AlterColumnOperation, AlterTableOperation, ObjectType, Statement, TableConstraint},
    dialect::{Dialect, MySqlDialect},
    parser::Parser,
    tokenizer::{Token, Tokenizer, Whitespace},
};

// sqlparser expands MySQL comment hints while tokenizing and accepts version
// prefixes shorter than TiDB's five digits. Inspect intact comments first,
// preserving the MySQL tokenization of quoted strings and identifiers.
#[derive(Debug)]
struct CommentDialect(MySqlDialect);
impl Dialect for CommentDialect {
    fn dialect(&self) -> std::any::TypeId {
        self.0.dialect()
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.0.is_delimited_identifier_start(ch)
    }
    fn supports_string_literal_backslash_escape(&self) -> bool {
        self.0.supports_string_literal_backslash_escape()
    }
    fn ignores_wildcard_escapes(&self) -> bool {
        self.0.ignores_wildcard_escapes()
    }
    fn supports_numeric_prefix(&self) -> bool {
        self.0.supports_numeric_prefix()
    }
    fn requires_single_line_comment_whitespace(&self) -> bool {
        self.0.requires_single_line_comment_whitespace()
    }
    fn supports_multiline_comment_hints(&self) -> bool {
        false
    }
}

fn word(token: Option<&Token>, text: &str) -> bool {
    matches!(token, Some(Token::Word(value)) if value.quote_style.is_none() && value.value.eq_ignore_ascii_case(text))
}

fn executable(comment: &str) -> Option<&str> {
    if let Some(body) = comment.strip_prefix('!') {
        // The pinned TiDB lexer recognizes these regardless of MySQL version.
        return Some(
            if body
                .as_bytes()
                .get(..5)
                .is_some_and(|digits| digits.iter().all(u8::is_ascii_digit))
            {
                &body[5..]
            } else {
                body
            },
        );
    }
    let body = comment.strip_prefix("T!")?;
    if let Some(features) = body.strip_prefix('[').and_then(|rest| rest.split_once(']')) {
        let valid = !features.0.is_empty()
            && features.0.split(',').all(|feature| {
                !feature.is_empty()
                    && feature
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'))
            });
        if valid {
            // TiDB's list of accepted features. resource_group is declared but
            // is absent from that map in the pinned parser.
            return features
                .0
                .split(',')
                .all(|feature| {
                    matches!(
                        feature,
                        "auto_rand"
                            | "auto_id_cache"
                            | "auto_rand_base"
                            | "clustered_index"
                            | "force_inc"
                            | "placement"
                            | "ttl"
                            | "global_index"
                            | "affinity"
                    )
                })
                .then_some(features.1);
        }
    }
    // An absent or malformed feature list leaves the body to the SQL lexer.
    Some(body)
}

fn expand(query: &str, depth: usize) -> Result<String> {
    ensure!(
        depth <= 16,
        "Canal DDL executable comment nesting exceeds limit"
    );
    let tokens =
        Tokenizer::new(&CommentDialect(MySqlDialect {}), query).tokenize_with_location()?;
    let mut replacements = Vec::new();
    for token in tokens {
        if let Token::Whitespace(Whitespace::MultiLineComment(comment)) = token.token {
            if let Some(body) = executable(&comment) {
                let start = crate::sql_timestamp::byte_offset(
                    query,
                    token.span.start.line,
                    token.span.start.column,
                )
                .context("invalid Canal DDL comment start")?;
                let end = crate::sql_timestamp::byte_offset(
                    query,
                    token.span.end.line,
                    token.span.end.column,
                )
                .context("invalid Canal DDL comment end")?;
                replacements.push((start, end, expand(body, depth + 1)?));
            }
        }
    }
    let mut expanded = query.to_owned();
    for (start, end, body) in replacements.into_iter().rev() {
        expanded.replace_range(start..end, &body);
    }
    Ok(expanded)
}

fn tokens(query: &str) -> Result<Vec<Token>> {
    let mut tokens = Tokenizer::new(&MySqlDialect {}, query).tokenize()?;
    tokens.retain(|token| !matches!(token, Token::Whitespace(_)));
    if tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    ensure!(
        !tokens.is_empty() && !tokens.contains(&Token::SemiColon),
        "Canal DDL requires one statement"
    );
    // TiDB accepts both quote styles for column comments. sqlparser
    // requires a single-quoted comment token. Only adapt the classifier's
    // tokens, leaving the query and other string literals intact.
    for i in 1..tokens.len() {
        if word(tokens.get(i - 1), "COMMENT") {
            if let Token::DoubleQuotedString(text) = &mut tokens[i] {
                tokens[i] = Token::SingleQuotedString(std::mem::take(text));
            }
        }
    }
    Ok(tokens)
}

fn statements(tokens: &[Token]) -> Result<Vec<Statement>> {
    Ok(Parser::new(&MySqlDialect {})
        .with_tokens(tokens.to_vec())
        .parse_statements()?)
}

#[derive(Clone)]
struct Cursor<'a> {
    tokens: &'a [Token],
    at: usize,
}
impl<'a> Cursor<'a> {
    fn new(tokens: &'a [Token]) -> Self {
        Self { tokens, at: 0 }
    }
    fn peek(&self) -> Option<&'a Token> {
        self.tokens.get(self.at)
    }
    fn take(&mut self, text: &str) -> bool {
        if word(self.peek(), text) {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn expect(&mut self, text: &str) -> Result<()> {
        ensure!(self.take(text), "invalid Canal DDL: expected {text}");
        Ok(())
    }
    fn token(&mut self, token: Token) -> bool {
        if self.peek() == Some(&token) {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn ident(&mut self) -> Result<()> {
        ensure!(
            matches!(self.peek(),Some(Token::Word(value)) if value.quote_style.is_none()||value.quote_style==Some('`')),
            "invalid Canal DDL identifier"
        );
        self.at += 1;
        Ok(())
    }
    fn name(&mut self) -> Result<()> {
        self.ident()?;
        if self.token(Token::Period) {
            self.ident()?;
        }
        Ok(())
    }
    fn number(&mut self) -> Result<()> {
        let Some(Token::Number(value, _)) = self.peek() else {
            bail!("invalid Canal DDL integer");
        };
        value
            .parse::<u64>()
            .context("invalid Canal DDL unsigned integer")?;
        self.at += 1;
        Ok(())
    }
    fn string(&mut self) -> Result<()> {
        ensure!(
            matches!(
                self.peek(),
                Some(Token::SingleQuotedString(_) | Token::DoubleQuotedString(_))
            ),
            "invalid Canal DDL string"
        );
        self.at += 1;
        Ok(())
    }
    fn end(&self) -> Result<()> {
        ensure!(self.at == self.tokens.len(), "unexpected Canal DDL suffix");
        Ok(())
    }
    fn group(&mut self) -> Result<&'a [Token]> {
        let start = self.at;
        ensure!(self.token(Token::LParen), "expected Canal DDL parentheses");
        let mut depth = 1;
        while let Some(token) = self.peek() {
            match token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ => {}
            }
            self.at += 1;
            if depth == 0 {
                return Ok(&self.tokens[start..self.at]);
            }
        }
        bail!("unclosed Canal DDL parentheses")
    }
    fn optional_flag(&mut self) {
        if !self.take("NO_WRITE_TO_BINLOG") {
            self.take("LOCAL");
        }
    }
    fn if_exists(&mut self, negated: bool) -> Result<()> {
        if self.take("IF") {
            if negated {
                self.expect("NOT")?;
            }
            self.expect("EXISTS")?;
        }
        Ok(())
    }
}

fn operation(operation: &AlterTableOperation) -> Result<u64> {
    Ok(match operation {
        AlterTableOperation::AddColumn { .. } => 5,
        AlterTableOperation::DropColumn { column_names, .. } => {
            ensure!(column_names.len() == 1, "invalid Canal DROP COLUMN list");
            6
        }
        AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
            TableConstraint::Unique(_) | TableConstraint::Index(_) => 7,
            TableConstraint::ForeignKey(_) => 9,
            TableConstraint::PrimaryKey(_) => 32,
            TableConstraint::Check(_) | TableConstraint::FulltextOrSpatial(_) => 43,
            _ => bail!("unsupported Canal constraint"),
        },
        AlterTableOperation::DropPrimaryKey { .. } => 33,
        AlterTableOperation::DropForeignKey { .. } => 10,
        AlterTableOperation::DropIndex { .. } => 8,
        AlterTableOperation::ModifyColumn { .. } | AlterTableOperation::ChangeColumn { .. } => 12,
        AlterTableOperation::AlterColumn {
            op: AlterColumnOperation::SetDefault { .. } | AlterColumnOperation::DropDefault,
            ..
        } => 15,
        AlterTableOperation::RenameTable { .. } => 14,
        AlterTableOperation::AutoIncrement { .. } => 13,
        // These parse in TiDB, but only a multi-spec statement gets past the
        // pinned classifier. Zero remains internal and is never emitted.
        AlterTableOperation::Algorithm { .. }
        | AlterTableOperation::Lock { .. }
        | AlterTableOperation::RenameColumn { .. } => 0,
        _ => bail!("unsupported Canal ALTER TABLE operation"),
    })
}

fn from_operations(operations: &[AlterTableOperation]) -> Result<u64> {
    let actions = operations
        .iter()
        .map(operation)
        .collect::<Result<Vec<_>>>()?;
    match actions.as_slice() {
        [] => Ok(65),
        [0] => bail!("unsupported Canal ALTER TABLE operation"),
        [action] => Ok(*action),
        _ => Ok(61),
    }
}

fn option_start(token: Option<&Token>) -> bool {
    [
        "DEFAULT",
        "CHARACTER",
        "CHARSET",
        "COLLATE",
        "AUTO_INCREMENT",
        "AUTO_RANDOM_BASE",
        "COMMENT",
        "ENGINE",
        "TTL",
        "TTL_ENABLE",
        "TTL_JOB_INTERVAL",
        "ATTRIBUTES",
    ]
    .iter()
    .any(|name| word(token, name))
}

fn expression(tokens: &[Token]) -> Result<()> {
    ensure!(!tokens.is_empty(), "missing Canal DDL expression");
    let mut parser = Parser::new(&MySqlDialect {}).with_tokens(tokens.to_vec());
    parser.parse_expr()?;
    ensure!(
        parser.peek_token().token == Token::EOF,
        "unexpected Canal DDL expression suffix"
    );
    Ok(())
}

// TiDB allows a predicate after the indexed columns. Validate it separately
// because the MySQL parser stops at the closing parenthesis of the index.
fn index_predicate(prefix: &[Token], cursor: &mut Cursor<'_>) -> Result<bool> {
    let mut index = Cursor::new(prefix);
    index.take("UNIQUE");
    if !(index.take("KEY") || index.take("INDEX"))
        || prefix.last() != Some(&Token::RParen)
        || !cursor.take("WHERE")
    {
        return Ok(false);
    }
    let start = cursor.at;
    while let Some(token) = cursor.peek() {
        match token {
            Token::Comma | Token::RParen => break,
            Token::LParen => {
                cursor.group()?;
            }
            _ => cursor.at += 1,
        }
    }
    expression(&cursor.tokens[start..cursor.at])?;
    Ok(true)
}

fn options(cursor: &mut Cursor<'_>) -> Result<Vec<u64>> {
    let mut actions = Vec::new();
    while option_start(cursor.peek()) {
        let default = cursor.take("DEFAULT");
        let action = if cursor.take("CHARACTER") {
            cursor.expect("SET")?;
            22
        } else if cursor.take("CHARSET") || cursor.take("COLLATE") {
            22
        } else {
            ensure!(!default, "invalid Canal DDL DEFAULT option");
            if cursor.take("AUTO_INCREMENT") || cursor.take("AUTO_RANDOM_BASE") {
                13
            } else if cursor.take("COMMENT") {
                17
            } else if cursor.take("ENGINE") {
                0
            } else if cursor.take("ATTRIBUTES") {
                49
            } else if cursor.take("TTL_ENABLE") || cursor.take("TTL_JOB_INTERVAL") {
                65
            } else {
                cursor.expect("TTL")?;
                66
            } // TTL expression, normalized to action 65 below.
        };
        cursor.token(Token::Eq);
        match action {
            13 => cursor.number()?,
            22 | 0 => {
                if matches!(
                    cursor.peek(),
                    Some(Token::SingleQuotedString(_) | Token::DoubleQuotedString(_))
                ) {
                    cursor.string()?;
                } else {
                    cursor.ident()?;
                }
            }
            49 if cursor.take("DEFAULT") => {}
            17 | 49 | 65 => cursor.string()?,
            66 => {
                let start = cursor.at;
                let mut depth = 0;
                while let Some(token) = cursor.peek() {
                    if depth == 0
                        && (token == &Token::Comma
                            || cursor.at > start && option_start(Some(token)))
                    {
                        break;
                    }
                    match token {
                        Token::LParen => depth += 1,
                        Token::RParen => depth -= 1,
                        _ => {}
                    }
                    cursor.at += 1;
                }
                expression(&cursor.tokens[start..cursor.at])?;
            }
            _ => unreachable!(),
        }
        actions.push(if action == 66 { 65 } else { action });
    }
    ensure!(!actions.is_empty(), "missing Canal table option");
    Ok(actions)
}

fn definitions(cursor: &mut Cursor<'_>) -> Result<()> {
    let group = cursor.group()?;
    ensure!(
        group.len() > 2 && word(group.get(1), "PARTITION"),
        "invalid Canal partition definitions"
    );
    Ok(())
}

fn partition_by(cursor: &mut Cursor<'_>) -> Result<()> {
    cursor.expect("BY")?;
    cursor.take("LINEAR");
    let empty = if cursor.take("HASH") || cursor.take("RANGE") || cursor.take("LIST") {
        false
    } else {
        cursor.expect("KEY")?;
        true
    };
    cursor.take("COLUMNS");
    if cursor.take("ALGORITHM") {
        cursor.token(Token::Eq);
        cursor.number()?;
    }
    let group = cursor.group()?;
    ensure!(empty || group.len() > 2, "empty Canal partition expression");
    if cursor.take("PARTITIONS") {
        cursor.number()?;
    }
    if cursor.take("SUBPARTITION") {
        cursor.expect("BY")?;
        cursor.take("LINEAR");
        ensure!(
            cursor.take("HASH") || cursor.take("KEY"),
            "invalid Canal subpartition method"
        );
        cursor.group()?;
        if cursor.take("SUBPARTITIONS") {
            cursor.number()?;
        }
    }
    if cursor.peek() == Some(&Token::LParen) {
        definitions(cursor)?;
    }
    cursor.end()
}

fn standard_operation(tokens: &[Token]) -> Result<u64> {
    let mut whole = Tokenizer::new(&MySqlDialect {}, "ALTER TABLE `_canal_action`").tokenize()?;
    whole.retain(|token| !matches!(token, Token::Whitespace(_)));
    whole.extend_from_slice(tokens);
    let mut parsed = statements(&whole)?;
    ensure!(parsed.len() == 1, "invalid Canal ALTER statement");
    let Statement::AlterTable(alter) = parsed.remove(0) else {
        bail!("invalid Canal ALTER statement");
    };
    from_operations(&alter.operations)
}

fn special_operation(cursor: &mut Cursor<'_>) -> Result<u64> {
    if option_start(cursor.peek()) {
        let actions = options(cursor)?;
        return Ok(if actions.len() > 1 { 61 } else { actions[0] });
    }
    if cursor.take("REMOVE") {
        return if cursor.take("TTL") {
            Ok(67)
        } else {
            cursor.expect("PARTITIONING")?;
            cursor.end()?;
            Ok(72)
        };
    }
    if cursor.take("PARTITION") {
        partition_by(cursor)?;
        return Ok(71);
    }
    if cursor.take("LAST") || cursor.take("FIRST") {
        let last = word(cursor.tokens.get(cursor.at - 1), "LAST");
        cursor.expect("PARTITION")?;
        cursor.expect("LESS")?;
        cursor.expect("THAN")?;
        let group = cursor.group()?;
        expression(&group[1..group.len() - 1])?;
        if last {
            cursor.optional_flag();
        } else {
            cursor.if_exists(false)?;
        }
        return Ok(if last { 19 } else { 20 });
    }
    if cursor.take("SPLIT") || cursor.take("MERGE") {
        let split = word(cursor.tokens.get(cursor.at - 1), "SPLIT");
        cursor.expect(if split { "MAXVALUE" } else { "FIRST" })?;
        cursor.expect("PARTITION")?;
        cursor.expect("LESS")?;
        cursor.expect("THAN")?;
        let group = cursor.group()?;
        expression(&group[1..group.len() - 1])?;
        cursor.end()?;
        return Ok(64);
    }
    if cursor.take("EXCHANGE") {
        cursor.expect("PARTITION")?;
        cursor.ident()?;
        cursor.expect("WITH")?;
        cursor.expect("TABLE")?;
        cursor.name()?;
        if cursor.take("WITHOUT") || cursor.take("WITH") {
            cursor.expect("VALIDATION")?;
        }
        return Ok(42);
    }
    if cursor.take("REORGANIZE") {
        cursor.expect("PARTITION")?;
        cursor.optional_flag();
        cursor.ident()?;
        while cursor.token(Token::Comma) {
            cursor.ident()?;
        }
        cursor.expect("INTO")?;
        definitions(cursor)?;
        cursor.end()?;
        return Ok(64);
    }
    if cursor.take("SET") {
        cursor.expect("TIFLASH")?;
        cursor.expect("REPLICA")?;
        cursor.number()?;
        if cursor.take("LOCATION") {
            cursor.expect("LABELS")?;
            cursor.string()?;
            while cursor.token(Token::Comma) {
                cursor.string()?;
            }
        }
        return Ok(30);
    }
    if cursor.take("RENAME") {
        ensure!(
            cursor.take("INDEX") || cursor.take("KEY"),
            "unsupported Canal RENAME operation"
        );
        cursor.ident()?;
        cursor.expect("TO")?;
        cursor.ident()?;
        return Ok(18);
    }
    if cursor.take("ALTER") {
        cursor.expect("INDEX")?;
        cursor.ident()?;
        ensure!(
            cursor.take("VISIBLE") || cursor.take("INVISIBLE"),
            "invalid Canal index visibility"
        );
        return Ok(41);
    }
    let start = cursor.at;
    if cursor.take("ADD") {
        if cursor.take("PARTITION") {
            cursor.if_exists(true)?;
            cursor.optional_flag();
            if cursor.take("PARTITIONS") {
                cursor.number()?;
            } else {
                definitions(cursor)?;
            }
            return Ok(19);
        }
        cursor.take("COLUMN");
        if cursor.peek() == Some(&Token::LParen) {
            let group = cursor.group()?;
            let mut create =
                Tokenizer::new(&MySqlDialect {}, "CREATE TABLE `_canal_columns`").tokenize()?;
            create.retain(|token| !matches!(token, Token::Whitespace(_)));
            create.extend_from_slice(group);
            let mut parsed = statements(&create)?;
            ensure!(parsed.len() == 1, "invalid Canal column group");
            let Statement::CreateTable(table) = parsed.remove(0) else {
                bail!("invalid Canal column group");
            };
            ensure!(
                !table.columns.is_empty() && table.constraints.is_empty(),
                "invalid Canal column group"
            );
            return Ok(5);
        }
        cursor.at = start;
    }
    if cursor.take("DROP") || cursor.take("TRUNCATE") {
        let drop = word(cursor.tokens.get(cursor.at - 1), "DROP");
        if cursor.take("PARTITION") {
            if drop {
                cursor.if_exists(false)?;
            }
            cursor.ident()?;
            while cursor.token(Token::Comma) {
                cursor.ident()?;
            }
            return Ok(if drop { 20 } else { 23 });
        }
        if drop && cursor.take("KEY") {
            cursor.ident()?;
            return Ok(8);
        }
        cursor.at = start;
    }
    // A standard operation may follow a TiDB option in a multi-spec statement.
    let mut depth = 0;
    while let Some(token) = cursor.peek() {
        if depth == 0 && token == &Token::Comma {
            break;
        }
        if depth == 0 && word(Some(token), "WHERE") && word(cursor.tokens.get(start), "ADD") {
            let operation = &cursor.tokens[start..cursor.at];
            if index_predicate(&operation[1..], cursor)? {
                return standard_operation(operation);
            }
        }
        match token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        cursor.at += 1;
    }
    ensure!(cursor.at > start, "missing Canal ALTER operation");
    standard_operation(&cursor.tokens[start..cursor.at])
}

fn alter(cursor: &mut Cursor<'_>, all: &[Token]) -> Result<u64> {
    cursor.name()?;
    if cursor.peek().is_none() {
        return Ok(65);
    }
    if let Ok(parsed) = statements(all) {
        if let [Statement::AlterTable(table)] = parsed.as_slice() {
            if let Ok(action) = from_operations(&table.operations) {
                return Ok(action);
            }
        }
    }
    let mut actions = Vec::new();
    loop {
        actions.push(special_operation(cursor)?);
        if !cursor.token(Token::Comma) {
            break;
        }
    }
    cursor.end()?;
    if actions.len() > 1 {
        return Ok(61);
    }
    ensure!(actions[0] != 0, "unsupported Canal table option");
    Ok(actions[0])
}

// sqlparser's MySQL dialect lacks some TiDB table and handle options. Omit them only
// from the tokens used for classification, keeping the replay SQL intact.
fn create_table_tokens(tokens: &[Token]) -> Result<Vec<Token>> {
    let mut cursor = Cursor::new(tokens);
    let mut parsed = Vec::with_capacity(tokens.len());
    let mut depth = 0;
    let mut definition = 0;
    while let Some(token) = cursor.peek() {
        if depth == 0 && definition != 0 {
            if cursor.take("PLACEMENT") {
                cursor.expect("POLICY")?;
                cursor.token(Token::Eq);
                cursor.ident()?;
                continue;
            }
            if ["TTL", "TTL_ENABLE", "TTL_JOB_INTERVAL"]
                .iter()
                .any(|name| word(Some(token), name))
            {
                options(&mut cursor)?;
                continue;
            }
        }
        if depth == 1 {
            let prefix = &parsed[definition..];
            if word(Some(token), "WHERE") && index_predicate(prefix, &mut cursor)? {
                continue;
            }
            if word(prefix.get(1), "BIGINT") && cursor.take("AUTO_RANDOM") {
                if cursor.token(Token::LParen) {
                    cursor.number()?;
                    if cursor.token(Token::Comma) {
                        cursor.number()?;
                    }
                    ensure!(cursor.token(Token::RParen), "invalid AUTO_RANDOM arguments");
                }
                continue;
            }
            if (word(Some(token), "CLUSTERED") || word(Some(token), "NONCLUSTERED"))
                && (word(prefix.last(), "KEY") || prefix.last() == Some(&Token::RParen))
                && prefix
                    .windows(2)
                    .any(|pair| word(pair.first(), "PRIMARY") && word(pair.get(1), "KEY"))
            {
                cursor.at += 1;
                continue;
            }
        }
        parsed.push(token.clone());
        cursor.at += 1;
        match token {
            Token::LParen => depth += 1,
            Token::RParen => depth -= 1,
            _ => {}
        }
        if depth == 1 && matches!(token, Token::LParen | Token::Comma) {
            definition = parsed.len();
        }
    }
    Ok(parsed)
}

pub(crate) fn parse_query(query: &str) -> Result<(u64, String)> {
    let expanded = expand(query, 0)?;
    let tokens = tokens(&expanded)?;
    let mut cursor = Cursor::new(&tokens);
    let action = if cursor.take("ALTER") {
        if cursor.take("TABLE") {
            alter(&mut cursor, &tokens)?
        } else {
            ensure!(
                cursor.take("DATABASE") || cursor.take("SCHEMA"),
                "unsupported Canal ALTER statement"
            );
            if !option_start(cursor.peek()) {
                cursor.name()?;
            }
            let actions = options(&mut cursor)?;
            ensure!(
                actions.iter().all(|action| *action == 22),
                "unsupported Canal ALTER DATABASE option"
            );
            cursor.end()?;
            26
        }
    } else if cursor.take("RECOVER") {
        cursor.expect("TABLE")?;
        if cursor.take("BY") {
            cursor.expect("JOB")?;
            cursor.number()?;
        } else {
            cursor.name()?;
        }
        cursor.end()?;
        25
    } else if cursor.take("FLASHBACK") {
        let action = if cursor.take("DATABASE") || cursor.take("SCHEMA") {
            cursor.ident()?;
            63
        } else {
            cursor.expect("TABLE")?;
            cursor.name()?;
            25
        };
        if cursor.take("TO") {
            cursor.ident()?;
        }
        cursor.end()?;
        action
    } else if cursor.take("TRUNCATE") {
        cursor.take("TABLE");
        cursor.name()?;
        cursor.end()?;
        11
    } else {
        let tokens = if word(tokens.first(), "CREATE")
            && word(tokens.get(1), "TABLE")
            && tokens.iter().any(|token| {
                [
                    "AUTO_RANDOM",
                    "CLUSTERED",
                    "NONCLUSTERED",
                    "PLACEMENT",
                    "TTL",
                    "TTL_ENABLE",
                    "TTL_JOB_INTERVAL",
                    "WHERE",
                ]
                .iter()
                .any(|option| word(Some(token), option))
            }) {
            create_table_tokens(&tokens)?
        } else {
            tokens
        };
        let mut parsed = statements(&tokens).or_else(|error| {
            // The shared parser preserves CREATE definitions before MySQL
            // partition clauses, which sqlparser does not yet parse.
            let mut depth = 0;
            let at = tokens.iter().position(|token| {
                match token {
                    Token::LParen => depth += 1,
                    Token::RParen => depth -= 1,
                    _ => {}
                }
                depth == 0 && word(Some(token), "PARTITION")
            });
            let Some(at) = at else {
                return Err(error);
            };
            ensure!(
                word(tokens.first(), "CREATE"),
                "invalid Canal partition statement"
            );
            let mut suffix = Cursor::new(&tokens[at + 1..]);
            partition_by(&mut suffix)?;
            statements(&tokens[..at])
        })?;
        ensure!(parsed.len() == 1, "Canal DDL requires one statement");
        match parsed.remove(0) {
            Statement::CreateTable(_) => 3,
            Statement::CreateView(_) => 21,
            Statement::CreateDatabase { .. } | Statement::CreateSchema { .. } => 1,
            Statement::CreateIndex(_) => 7,
            Statement::Drop { object_type, .. } => match object_type {
                ObjectType::Table => 4,
                ObjectType::View => 24,
                ObjectType::Database | ObjectType::Schema => 2,
                ObjectType::Index => 8,
                _ => bail!("unsupported Canal DROP object"),
            },
            Statement::RenameTable(tables) => {
                if tables.len() > 1 {
                    47
                } else {
                    14
                }
            }
            _ => bail!("unsupported Canal DDL statement"),
        }
    };
    Ok((action, expanded))
}

#[cfg(test)]
pub(super) fn parse(query: &str) -> Result<u64> {
    Ok(parse_query(query)?.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flashback_database_preserves_sql_and_uses_the_schema_creation_barrier() {
        let mut tables = crate::open::decoder::Tables::default();
        for sql in ["FLASHBACK DATABASE d", "flashback schema old_db to new_db;"] {
            let (kind, query) = parse_query(sql).unwrap();
            assert_eq!(kind, 63);
            assert_eq!(query.trim_end_matches(';'), sql.trim_end_matches(';'));
            let (blocked, previous) = tables.ddl("d", "", kind, &query).unwrap();
            assert!(blocked.table_ids.is_empty());
            assert_eq!(blocked.influence, crate::open::decoder::Influence::Normal);
            assert!(previous.is_none());
        }
        assert_eq!(parse("FLASHBACK TABLE d.t TO old_t").unwrap(), 25);
        assert!(parse("FLASHBACK DATABASE").is_err());
        assert!(parse("FLASHBACK DATABASE d TO").is_err());
        assert!(parse("FLASHBACK DATABASE d; DROP TABLE t").is_err());
    }

    #[test]
    fn native_ddl_classifier_preserves_all_actions_and_rejections() {
        let matrix: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-DDL-extended-native.json"
        ))
        .unwrap();
        let mut errors = Vec::new();
        let mut successes = 0;
        let mut rejected = 0;
        for row in matrix["records"].as_array().unwrap() {
            let sql = row["input"]["sql"].as_str().unwrap();
            match (parse(sql), row["action"].as_u64()) {
                (Ok(actual), Some(expected)) if actual == expected => successes += 1,
                (Err(_), None) => rejected += 1,
                (actual, expected) => errors.push(format!(
                    "{} {sql:?}: actual={actual:?}; native={expected:?}",
                    row["input"]["label"]
                )),
            }
        }
        assert!(errors.is_empty(), "{}", errors.join("\n"));
        assert_eq!((successes, rejected), (281, 52));
        println!("CANAL_NATIVE_DDL_CLASSIFIER 333 cases;281 actions;52 rejections;39 action types");
    }

    #[test]
    fn classify_double_quoted_column_comments_without_rewriting_replay_sql() {
        for (action, sql) in [
            (
                3,
                r#"CREATE TABLE t (v VECTOR(5) COMMENT "hnsw(distance=cosine)")"#,
            ),
            (
                5,
                r#"ALTER TABLE t ADD COLUMN v VECTOR(3) COMMENT "hnsw(distance=cosine)";"#,
            ),
            (
                12,
                r#"ALTER TABLE t MODIFY COLUMN v TEXT comment /* hint */ "it's a ; string""#,
            ),
            (
                61,
                r#"ALTER TABLE t ADD a INT COMMENT "a", ADD b TEXT COMMENT 'b'"#,
            ),
        ] {
            assert_eq!(parse_query(sql).unwrap(), (action, sql.to_owned()));
        }
        assert!(parse(r#"ALTER TABLE t ADD v INT COMMENT "ok"; DROP TABLE t"#).is_err());
        assert!(parse("CREATE TABLE t (v INT COMMENT)").is_err());
        assert!(parse("ALTER TABLE t ADD v INT COMMENT `v`").is_err());
    }

    #[test]
    fn classify_tidb_handle_options_without_rewriting_replay_sql() {
        for sql in [
            "CREATE TABLE t (id BIGINT AUTO_RANDOM, data INT, PRIMARY KEY(id) CLUSTERED)",
            "CREATE TABLE t (id BIGINT UNSIGNED AUTO_RANDOM(5, 54) PRIMARY KEY CLUSTERED)",
            "CREATE TABLE t (`auto_random` BIGINT, PRIMARY KEY(`auto_random`) NONCLUSTERED)",
        ] {
            assert_eq!(parse_query(sql).unwrap(), (3, sql.to_owned()));
        }
        assert!(parse("CREATE TABLE t (id BIGINT AUTO_RANDOM(bad))").is_err());
        assert!(parse("CREATE TABLE t (id BIGINT AUTO_RANDOM); DROP TABLE t").is_err());
    }

    #[test]
    fn classify_tidb_placement_and_ttl_options_in_create_table() {
        for sql in [
        "CREATE TABLE t (id BIGINT PRIMARY KEY) PLACEMENT POLICY=placement1",
        "CREATE TABLE t (id BIGINT PRIMARY KEY) /*T![placement] PLACEMENT POLICY=`p` */",
        "CREATE TABLE `d`.`t` (`id` bigint NOT NULL AUTO_INCREMENT,`t` datetime(0) NULL,PRIMARY KEY (`id`) /*T![clustered_index] CLUSTERED */) ENGINE=InnoDB DEFAULT CHARSET=`utf8mb4` COLLATE=`utf8mb4_bin` COMMENT='' /*T![ttl] TTL=`t` + INTERVAL 1 DAY */ /*T![ttl] TTL_ENABLE='OFF' */ /*T![ttl] TTL_JOB_INTERVAL='1h' */",
    ] {
        assert_eq!(parse_query(sql).unwrap(), (3, expand(sql, 0).unwrap()));
    }
        assert!(parse("CREATE TABLE t (id BIGINT) PLACEMENT POLICY=").is_err());
        assert!(parse("CREATE TABLE t (id INT) TTL=").is_err());
    }

    #[test]
    fn classify_partial_indexes_without_losing_predicates() {
        for (action, sql) in [
            (
                3,
                "CREATE TABLE t (a INT, KEY ix(a) WHERE a IN (1, 2), b INT)",
            ),
            (7, "CREATE INDEX ix ON t (a) WHERE b > 100"),
            (7, "ALTER TABLE t ADD INDEX ix(a) WHERE b > 100"),
            (61, "ALTER TABLE t ADD KEY ix(a) WHERE b > 100, ADD c INT"),
        ] {
            assert_eq!(parse_query(sql).unwrap(), (action, sql.to_owned()));
        }
        assert!(parse("CREATE TABLE t (a INT, KEY ix(a) WHERE)").is_err());
        assert!(parse("ALTER TABLE t ADD INDEX ix(a) WHERE b >").is_err());
    }
}
