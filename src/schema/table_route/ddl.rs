//! Patch identifiers at parser source spans. Re-rendering a generic SQL AST
//! would discard TiDB comments, partition clauses, literal spelling and modes.
use super::{Error, Name, Result, Router};
use crate::{codec::quote, filter::simple_lowercase};
use sqlparser::{
    ast::{
        AlterTableOperation, ColumnOption, CreateTableLikeKind, Expr, ObjectName, ObjectType,
        Query, RenameTableNameKind, SchemaName, Select, SelectItem,
        SelectItemQualifiedWildcardKind, Spanned, Statement, TableConstraint, Visit, Visitor,
    },
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::{Span, Token, TokenWithSpan, Tokenizer},
};
use std::{collections::HashMap, ops::ControlFlow};

fn failed(message: impl std::fmt::Display) -> Error {
    Error {
        code: "ErrTableRoutingFailed",
        message: message.to_string(),
    }
}

#[derive(Clone)]
struct Reference {
    source: Name,
    span: Span,
}
#[derive(Default)]
struct References {
    tables: Vec<Reference>,
    columns: Vec<Reference>,
    ctes: Vec<Vec<(String, sqlparser::tokenizer::Location)>>,
}
impl References {
    fn table(&mut self, name: &ObjectName) -> Result<()> {
        let names = name
            .0
            .iter()
            .map(|part| {
                part.as_ident()
                    .ok_or_else(|| failed("table name is not an identifier"))
            })
            .collect::<Result<Vec<_>>>()?;
        let source = match names.as_slice() {
            [table] => Name::new("", &table.value),
            [schema, table] => Name::new(&schema.value, &table.value),
            _ => return Err(failed("table name must have one or two identifiers")),
        };
        self.tables.push(Reference {
            source,
            span: name.span(),
        });
        Ok(())
    }
    fn foreign_key(&mut self, constraint: &TableConstraint) -> Result<()> {
        if let TableConstraint::ForeignKey(key) = constraint {
            self.table(&key.foreign_table)?;
        }
        Ok(())
    }
    fn column(&mut self, column: &sqlparser::ast::ColumnDef) -> Result<()> {
        for option in &column.options {
            if let ColumnOption::ForeignKey(key) = &option.option {
                self.table(&key.foreign_table)?;
            }
        }
        Ok(())
    }
    fn extras(&mut self, statement: &Statement) -> Result<()> {
        match statement {
            Statement::CreateTable(create) => {
                if let Some(
                    CreateTableLikeKind::Plain(like) | CreateTableLikeKind::Parenthesized(like),
                ) = &create.like
                {
                    self.table(&like.name)?;
                }
                for key in &create.constraints {
                    self.foreign_key(key)?;
                }
                for column in &create.columns {
                    self.column(column)?;
                }
            }
            Statement::AlterTable(alter) => {
                for operation in &alter.operations {
                    match operation {
                        AlterTableOperation::AddConstraint { constraint, .. } => {
                            self.foreign_key(constraint)?
                        }
                        AlterTableOperation::RenameTable {
                            table_name:
                                RenameTableNameKind::As(name) | RenameTableNameKind::To(name),
                        } => self.table(name)?,
                        AlterTableOperation::AddColumn { column_def, .. } => {
                            self.column(column_def)?
                        }
                        _ => (),
                    }
                }
            }
            Statement::RenameTable(pairs) => {
                for pair in pairs {
                    self.table(&pair.old_name)?;
                    self.table(&pair.new_name)?;
                }
            }
            Statement::Drop {
                object_type: ObjectType::Table | ObjectType::View,
                names,
                ..
            } => {
                for name in names {
                    self.table(name)?;
                }
            }
            Statement::Drop {
                object_type: ObjectType::Index,
                table: Some(table),
                ..
            } => self.table(table)?,
            _ => (),
        }
        Ok(())
    }
}
impl Visitor for References {
    type Break = Error;
    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Error> {
        let mut scope = Vec::new();
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                // Non-recursive CTEs become visible after their definition.
                let start = if with.recursive {
                    cte.alias.name.span.start
                } else {
                    cte.query.span().end
                };
                scope.push((simple_lowercase(&cte.alias.name.value).into_owned(), start));
            }
        }
        self.ctes.push(scope);
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<Error> {
        self.ctes.pop();
        ControlFlow::Continue(())
    }
    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<Error> {
        for item in &select.projection {
            if let SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) = item
            {
                if let [schema, table] = name.0.as_slice() {
                    if let (Some(schema), Some(table)) = (schema.as_ident(), table.as_ident()) {
                        self.columns.push(Reference {
                            source: Name::new(&schema.value, &table.value),
                            span: name.span(),
                        });
                    }
                }
            }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Error> {
        if let [name] = relation.0.as_slice() {
            if let Some(ident) = name.as_ident() {
                let normalized = simple_lowercase(&ident.value);
                if self.ctes.iter().flatten().any(|(alias, start)| {
                    alias == normalized.as_ref() && ident.span.start >= *start
                }) {
                    return ControlFlow::Continue(());
                }
            }
        }
        self.table(relation)
            .map_or_else(ControlFlow::Break, |_| ControlFlow::Continue(()))
    }
    fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Error> {
        self.extras(statement)
            .map_or_else(ControlFlow::Break, |_| ControlFlow::Continue(()))
    }
    fn pre_visit_expr(&mut self, expression: &Expr) -> ControlFlow<Error> {
        // Two-part qualifiers may be aliases. Native only rewrites explicitly
        // schema-qualified columns that name a table present in this statement.
        if let Expr::CompoundIdentifier(path) = expression {
            if let [schema, table, _] = path.as_slice() {
                self.columns.push(Reference {
                    source: Name::new(&schema.value, &table.value),
                    span: schema.span.union(&table.span),
                });
            }
        }
        ControlFlow::Continue(())
    }
}

fn tokens(query: &str) -> Result<Vec<TokenWithSpan>> {
    let mut tokens = Tokenizer::new(&MySqlDialect {}, query)
        .tokenize_with_location()
        .map_err(failed)?;
    tokens.retain(|t| !matches!(t.token, Token::Whitespace(_)));
    if tokens.last().is_some_and(|t| t.token == Token::SemiColon) {
        tokens.pop();
    }
    Ok(tokens)
}
fn word(token: Option<&TokenWithSpan>, expected: &str) -> bool {
    matches!(token.map(|t| &t.token), Some(Token::Word(w)) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(expected))
}
fn token_name(tokens: &[TokenWithSpan], at: &mut usize, schema: bool) -> Result<Reference> {
    let first = tokens.get(*at).ok_or_else(|| failed("missing DDL name"))?;
    let Token::Word(first_word) = &first.token else {
        return Err(failed("DDL name is not an identifier"));
    };
    *at += 1;
    let (source, span) = if !schema && tokens.get(*at).is_some_and(|t| t.token == Token::Period) {
        *at += 1;
        let second = tokens
            .get(*at)
            .ok_or_else(|| failed("missing qualified DDL name"))?;
        let Token::Word(second_word) = &second.token else {
            return Err(failed("DDL name is not an identifier"));
        };
        *at += 1;
        (
            Name::new(&first_word.value, &second_word.value),
            first.span.union(&second.span),
        )
    } else if schema {
        (Name::new(&first_word.value, ""), first.span)
    } else {
        (Name::new("", &first_word.value), first.span)
    };
    Ok(Reference { source, span })
}

struct Parsed {
    references: References,
    ddl: bool,
}
fn ast(statement: &Statement) -> Result<Parsed> {
    let schema = match statement {
        Statement::CreateDatabase { db_name, .. } => Some(db_name),
        Statement::CreateSchema {
            schema_name: SchemaName::Simple(name),
            ..
        } => Some(name),
        Statement::Drop {
            object_type: ObjectType::Database | ObjectType::Schema,
            names,
            ..
        } if names.len() == 1 => names.first(),
        _ => None,
    };
    if let Some(schema) = schema {
        let [name] = schema.0.as_slice() else {
            return Err(failed("schema name must have one identifier"));
        };
        let name = name
            .as_ident()
            .ok_or_else(|| failed("invalid schema name"))?;
        return Ok(Parsed {
            references: References {
                tables: vec![Reference {
                    source: Name::new(&name.value, ""),
                    span: name.span,
                }],
                ..Default::default()
            },
            ddl: true,
        });
    }
    let mut references = References::default();
    if let ControlFlow::Break(error) = statement.visit(&mut references) {
        return Err(error);
    }
    references
        .tables
        .sort_by_key(|r| (r.span.start.line, r.span.start.column));
    references
        .tables
        .dedup_by_key(|r| (r.span.start, r.span.end));
    let ddl = matches!(
        statement,
        Statement::CreateTable(_)
            | Statement::AlterTable(_)
            | Statement::CreateView(_)
            | Statement::CreateIndex(_)
            | Statement::RenameTable(_)
            | Statement::Truncate(_)
            | Statement::Drop { .. }
    );
    Ok(Parsed { references, ddl })
}

fn parse(query: &str) -> Result<Parsed> {
    let dialect = crate::view_ddl::ViewDialect::new();
    let error = match Parser::parse_sql(&dialect, query) {
        Ok(statements) if statements.len() == 1 => return ast(&statements[0]),
        Ok(_) => return Err(failed("DDL query must contain one statement")),
        Err(error) => error,
    };
    let tokens = tokens(query)?;
    // MySQL ALTER DATABASE is absent from sqlparser. Its CREATE DATABASE
    // options grammar validates the same charset/collation tail.
    if word(tokens.first(), "ALTER")
        && (word(tokens.get(1), "DATABASE") || word(tokens.get(1), "SCHEMA"))
    {
        let mut at = 2;
        let reference = token_name(&tokens, &mut at, true)?;
        let end = offset(query, tokens[1].span.end)?;
        Parser::parse_sql(&dialect, &format!("CREATE DATABASE{}", &query[end..]))
            .map_err(failed)?;
        return Ok(Parsed {
            references: References {
                tables: vec![reference],
                ..Default::default()
            },
            ddl: true,
        });
    }
    if word(tokens.first(), "CREATE")
        && (word(tokens.get(1), "TABLE")
            || word(tokens.get(1), "TEMPORARY") && word(tokens.get(2), "TABLE"))
    {
        let mut depth = 0_i64;
        for token in &tokens {
            match token.token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                _ => (),
            }
            if depth == 0 && word(Some(token), "PARTITION") {
                let end = offset(query, token.span.start)?;
                let statements = Parser::parse_sql(&dialect, &query[..end]).map_err(failed)?;
                if let [statement @ Statement::CreateTable(_)] = statements.as_slice() {
                    return ast(statement);
                }
                return Err(failed(error));
            }
        }
    }
    if word(tokens.first(), "ALTER") && word(tokens.get(1), "TABLE") {
        let mut at = 2;
        let primary = token_name(&tokens, &mut at, false)?;
        let tail = &tokens[at..];
        if word(tail.first(), "COMMENT") {
            // ALTER TABLE options are absent from sqlparser's ALTER grammar.
            // Validate the same COMMENT option through CREATE TABLE grammar,
            // then patch only the original table span. Preserve literal bytes
            // and TiDB comments instead of regenerating the source statement.
            let start = offset(query, tail[0].span.start)?;
            let validation = format!(
                "CREATE TABLE `_ticdc_rs_comment` (`v` INT) {}",
                &query[start..]
            );
            let statements = Parser::parse_sql(&dialect, &validation).map_err(failed)?;
            if !matches!(statements.as_slice(), [Statement::CreateTable(_)]) {
                return Err(failed(
                    "ALTER TABLE COMMENT must contain one valid option statement",
                ));
            }
            return Ok(Parsed {
                references: References {
                    tables: vec![primary],
                    ..Default::default()
                },
                ddl: true,
            });
        }
        if word(tail.first(), "EXCHANGE") && word(tail.get(1), "PARTITION") {
            if !matches!(tail.get(2).map(|t| &t.token), Some(Token::Word(_)))
                || !word(tail.get(3), "WITH")
                || !word(tail.get(4), "TABLE")
            {
                return Err(failed(error));
            }
            let mut at = 5;
            let extra = token_name(tail, &mut at, false)?;
            let rest = &tail[at..];
            if !rest.is_empty()
                && !(rest.len() == 2
                    && (word(rest.first(), "WITHOUT") || word(rest.first(), "WITH"))
                    && word(rest.get(1), "VALIDATION"))
            {
                return Err(failed(error));
            }
            return Ok(Parsed {
                references: References {
                    tables: vec![primary, extra],
                    ..Default::default()
                },
                ddl: true,
            });
        }
        let partition = (word(tail.first(), "ADD")
            || word(tail.first(), "DROP")
            || word(tail.first(), "TRUNCATE")
            || word(tail.first(), "REORGANIZE")
            || word(tail.first(), "COALESCE"))
            && word(tail.get(1), "PARTITION")
            || word(tail.first(), "REMOVE") && word(tail.get(1), "PARTITIONING")
            || word(tail.first(), "PARTITION") && word(tail.get(1), "BY");
        if partition {
            return Ok(Parsed {
                references: References {
                    tables: vec![primary],
                    ..Default::default()
                },
                ddl: true,
            });
        }
    }
    Err(failed(error))
}

fn offset(query: &str, location: sqlparser::tokenizer::Location) -> Result<usize> {
    crate::sql_timestamp::byte_offset(query, location.line, location.column)
        .ok_or_else(|| failed("invalid DDL identifier span"))
}
fn qualified(name: &Name) -> String {
    if name.schema.is_empty() {
        quote(&name.table)
    } else if name.table.is_empty() {
        quote(&name.schema)
    } else {
        format!("{}.{}", quote(&name.schema), quote(&name.table))
    }
}
fn normalized(name: &Name) -> (String, String) {
    (
        simple_lowercase(&name.schema).into_owned(),
        simple_lowercase(&name.table).into_owned(),
    )
}

pub(super) fn rewrite(router: &Router, query: &str, default_schema: &str) -> Result<String> {
    rewrite_input(router, query, default_schema, false)
}

pub(super) fn rewrite_select(router: &Router, query: &str, default_schema: &str) -> Result<String> {
    let statements =
        Parser::parse_sql(&crate::view_ddl::ViewDialect::new(), query).map_err(failed)?;
    if !matches!(statements.as_slice(), [Statement::Query(_)]) {
        return Err(failed("view definition must be one SELECT"));
    }
    rewrite_input(router, query, default_schema, true)
}

fn rewrite_input(
    router: &Router,
    query: &str,
    default_schema: &str,
    view_select: bool,
) -> Result<String> {
    if router.0.is_empty() {
        return Ok(query.into());
    }
    let tokenized = Tokenizer::new(&MySqlDialect {}, query)
        .tokenize_with_location()
        .map_err(failed)?;
    let mut ranges = Vec::new();
    let mut start = 0;
    for token in tokenized {
        if token.token == Token::SemiColon {
            let end = offset(query, token.span.end)?;
            ranges.push(start..end);
            start = end;
        }
    }
    if start < query.len() {
        ranges.push(start..query.len());
    }
    let mut replacements = Vec::new();
    let mut statements = 0;
    for range in ranges {
        let sql = &query[range.clone()];
        if tokens(sql)?.is_empty() {
            continue;
        }
        statements += 1;
        let mut parsed = parse(sql)?;
        let mut routed = false;
        let mut targets = Vec::new();
        let mut columns = HashMap::new();
        for reference in &mut parsed.references.tables {
            if reference.source.schema.is_empty() && !reference.source.table.is_empty() {
                reference.source.schema = default_schema.into();
            }
            let mut target = router.route(&reference.source.schema, &reference.source.table)?;
            if view_select && target == reference.source {
                // Stored view SQL can use a different case from the source identifiers.
                let (schema, table) = normalized(&reference.source);
                let resolved = router.route(&schema, &table)?;
                if resolved.schema != schema || resolved.table != table {
                    target = resolved;
                }
            }
            routed |= reference.source != target;
            if !reference.source.table.is_empty() && !reference.source.schema.is_empty() {
                columns.insert(normalized(&reference.source), target.clone());
            }
            targets.push(target);
        }
        if !routed {
            continue;
        }
        if !parsed.ddl && !view_select {
            return Err(failed("rewrite ddl query got non ddl statement"));
        }
        for (reference, target) in parsed.references.tables.iter().zip(&targets) {
            replacements.push((
                range.start + offset(sql, reference.span.start)?,
                range.start + offset(sql, reference.span.end)?,
                qualified(target),
            ));
        }
        for reference in &parsed.references.columns {
            if let Some(target) = columns.get(&normalized(&reference.source)) {
                replacements.push((
                    range.start + offset(sql, reference.span.start)?,
                    range.start + offset(sql, reference.span.end)?,
                    qualified(target),
                ));
            }
        }
    }
    if statements == 0 {
        return Err(failed("DDL query is empty"));
    }
    replacements.sort_by_key(|(start, end, _)| (*start, *end));
    replacements.dedup();
    if replacements.windows(2).any(|p| p[0].1 > p[1].0) {
        return Err(failed("overlapping DDL identifier spans"));
    }
    let mut result = query.to_owned();
    for (start, end, target) in replacements.into_iter().rev() {
        result.replace_range(start..end, &target);
    }
    Ok(result)
}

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
