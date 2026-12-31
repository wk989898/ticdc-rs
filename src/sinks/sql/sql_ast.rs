//! Native SQL statement restoration and source relation traversal.
use crate::compat::collections::BTreeSet;
use anyhow::Result;
use sqlparser::{
    ast::{Expr, Ident, ObjectName, Statement, Visit, VisitMut, Visitor, VisitorMut},
    dialect::MySqlDialect,
    tokenizer::{Token, Tokenizer},
};
use std::ops::ControlFlow;

#[derive(Default)]
struct Quote {
    prefixes: usize,
    functions: Vec<ObjectName>,
    function_names: BTreeSet<String>,
}
impl VisitorMut for Quote {
    type Break = ();
    fn post_visit_ident(&mut self, ident: &mut Ident) -> ControlFlow<()> {
        ident.quote_style = Some('`');
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Prefixed { .. } => self.prefixes += 1,
            Expr::Function(function) => self.functions.push(function.name.clone()),
            _ => (),
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Prefixed { prefix, .. } => {
                self.prefixes -= 1;
                prefix.quote_style = None;
                prefix.value = prefix.value.to_ascii_uppercase();
            }
            Expr::Function(function) => {
                // Function identifiers have a different role from table and
                // column identifiers. Preserve the caller's function spelling.
                function.name = self.functions.pop().unwrap();
                if let Some(name) = function.name.0.last().and_then(|part| part.as_ident()) {
                    self.function_names.insert(name.value.to_ascii_uppercase());
                }
            }
            Expr::Value(value)
                if self.prefixes == 0
                    && matches!(value.value, sqlparser::ast::Value::SingleQuotedString(_)) =>
            {
                *expr = Expr::Prefixed {
                    prefix: Ident::new("_UTF8MB4"),
                    value: Box::new(expr.clone()),
                };
            }
            _ => (),
        }
        ControlFlow::Continue(())
    }
}

pub(crate) fn restore_statement(statement: &Statement) -> Result<String> {
    let mut statement = statement.clone();
    let mut quote = Quote::default();
    let _ = VisitMut::visit(&mut statement, &mut quote);
    let formatted = statement.to_string();
    // AST display has already escaped literal contents. Keep those bytes when
    // adjusting token separators instead of unescaping and displaying again.
    let tokens = Tokenizer::new(&MySqlDialect {}, &formatted)
        .with_unescape(false)
        .tokenize()?;
    let mut result = String::new();
    let mut parens = Vec::new();
    let mut previous: Option<&Token> = None;
    let mut compact = false;
    for token in &tokens {
        if matches!(token, Token::Whitespace(_)) {
            if !compact {
                result += &token.to_string();
            }
            continue;
        }
        match token {
            Token::LParen => {
                let function = matches!(previous, Some(Token::Word(word))
                    if word.quote_style.is_none() && quote.function_names.contains(&word.value.to_ascii_uppercase()));
                parens.push(function);
            }
            Token::RParen => {
                parens.pop();
            }
            _ => (),
        }
        compact = token == &Token::Comma && parens.last() != Some(&true)
            || matches!(token,Token::Word(word) if word.quote_style.is_none() && word.value.starts_with('_'));
        result += &token.to_string();
        previous = Some(token);
    }
    Ok(result)
}

#[cfg(test)]
pub(crate) fn split_queries(sql: &str) -> Result<Vec<String>> {
    sqlparser::parser::Parser::parse_sql(&MySqlDialect {}, sql)?
        .iter()
        .map(|statement| {
            restore_statement(statement).map(|mut text| {
                text.push(';');
                text
            })
        })
        .collect()
}

pub(crate) fn relations<T: Visit>(node: &T) -> Vec<ObjectName> {
    #[derive(Default)]
    struct Relations(Vec<ObjectName>);
    impl Visitor for Relations {
        type Break = ();
        fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
            self.0.push(relation.clone());
            ControlFlow::Continue(())
        }
    }
    let mut visitor = Relations::default();
    let _ = node.visit(&mut visitor);
    visitor.0
}

#[cfg(test)]
pub(crate) fn table_schemas(statement: Option<&Statement>) -> Vec<String> {
    statement
        .map(|statement| {
            relations(statement)
                .into_iter()
                .map(|relation| {
                    relation
                        .0
                        .iter()
                        .rev()
                        .nth(1)
                        .and_then(|part| part.as_ident())
                        .map(|ident| ident.value.clone())
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// TiDB's ALTER constraint restoration uses a space after each comma and no
/// space between an index name (or PRIMARY KEY) and its column list.
pub(crate) fn restore_index_ddl(statement: &Statement) -> Result<String> {
    let mut statement = statement.clone();
    let mut quote = Quote::default();
    let _ = VisitMut::visit(&mut statement, &mut quote);
    let tokens = Tokenizer::new(&MySqlDialect {}, &statement.to_string())
        .with_unescape(false)
        .tokenize()?;
    let mut result = String::new();
    let mut previous: Option<&Token> = None;
    for token in &tokens {
        match token {
            Token::Comma => {
                while result.ends_with(char::is_whitespace) {
                    result.pop();
                }
                result.push_str(", ");
            }
            Token::Whitespace(_) => {
                if !result.ends_with(' ') {
                    result.push(' ');
                }
                continue;
            }
            Token::LParen => {
                if matches!(previous, Some(Token::Word(word)) if word.quote_style.is_some()
                    || ["KEY","INDEX","UNIQUE","FULLTEXT"].iter().any(|name| word.value.eq_ignore_ascii_case(name)))
                {
                    while result.ends_with(char::is_whitespace) {
                        result.pop();
                    }
                }
                result.push('(');
            }
            _ => result.push_str(&token.to_string()),
        }
        previous = Some(token);
    }
    Ok(result.trim_end().to_owned())
}
