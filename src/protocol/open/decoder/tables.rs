//! Consumer-local synthetic IDs and DDL barriers, following the reference
//! tableIDAllocator and codec/common.GetBlockedTables contracts.
use super::Column;
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{bail, ensure, Context, Result};
use serde::Serialize;
use sqlparser::{
    ast::Statement,
    dialect::MySqlDialect,
    tokenizer::{Token, Tokenizer},
};
use std::sync::{Arc, Mutex};

pub type SharedTables = Arc<Mutex<Tables>>;
#[derive(Default)]
pub struct Tables {
    next: i64,
    ids: BTreeMap<(String, String), i64>,
    blocked: BTreeMap<(String, String), BTreeSet<i64>>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Influence {
    Normal,
    Database,
    All,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Blocked {
    pub influence: Influence,
    pub table_ids: Vec<i64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct IndexColumn {
    pub name: String,
    pub offset: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Index {
    pub id: i64,
    pub name: String,
    pub primary: bool,
    pub unique: bool,
    pub columns: Vec<IndexColumn>,
}

fn key(schema: &str, table: &str) -> (String, String) {
    (
        crate::filter::simple_lowercase(schema).into_owned(),
        crate::filter::simple_lowercase(table).into_owned(),
    )
}
impl Tables {
    pub(crate) fn register_physical(&mut self, schema: &str, table: &str, id: i64) {
        let name = key(schema, table);
        self.ids.insert(name.clone(), id);
        self.blocked.entry(name).or_default().insert(id);
    }
    pub(super) fn reset(&mut self) {
        *self = Self::default();
    }
    pub fn allocate(&mut self, schema: &str, table: &str) -> Result<i64> {
        let key = key(schema, table);
        if let Some(id) = self.ids.get(&key) {
            return Ok(*id);
        }
        self.next = self.next.checked_add(1).context("Open table ID overflow")?;
        self.ids.insert(key, self.next);
        Ok(self.next)
    }
    pub fn blocked(&self, schema: &str, table: &str) -> Vec<i64> {
        self.blocked
            .get(&key(schema, table))
            .map(|ids| ids.iter().copied().collect())
            .unwrap_or_default()
    }
    pub(crate) fn track(&mut self, schema: &str, table: &str) -> Result<i64> {
        let id = self.allocate(schema, table)?;
        self.blocked
            .entry(key(schema, table))
            .or_default()
            .insert(id);
        Ok(id)
    }
    pub(crate) fn ddl(
        &mut self,
        schema: &str,
        table: &str,
        action: u64,
        query: &str,
    ) -> Result<(Blocked, Option<(String, String)>)> {
        // TiCDC registers the header's target name before computing the barrier.
        self.track(schema, table)?;
        let mut old = None;
        let mut ids = self.blocked(schema, table);
        if action == 14 {
            let Statement::RenameTable(pairs) =
                crate::sql_timestamp::parse(query).context("invalid Open rename DDL")?
            else {
                bail!("Open rename action requires RENAME TABLE");
            };
            let pair = pairs.first().context("Open rename DDL has no table")?;
            let parts = pair
                .old_name
                .0
                .iter()
                .map(|p| {
                    p.as_ident()
                        .map(|v| v.value.clone())
                        .context("invalid Open rename identifier")
                })
                .collect::<Result<Vec<_>>>()?;
            let name = match parts.as_slice() {
                [table] => (schema.to_owned(), table.clone()),
                [schema, table] => (schema.clone(), table.clone()),
                _ => bail!("invalid Open rename name"),
            };
            ids = self.blocked(&name.0, &name.1);
            old = Some(name);
        } else if action == 42 {
            let (source, exchanged) = exchange(query, schema)?;
            ids = self.blocked(&source.0, &source.1);
            ids.extend(self.blocked(&exchanged.0, &exchanged.1));
        }
        let (influence, table_ids) = match action {
            1 | 3 | 63 => (Influence::Normal, Vec::new()),
            2 | 26 => (Influence::Database, Vec::new()),
            21 => (Influence::All, Vec::new()),
            4..=15 | 18..=20 | 22..=25 | 32 | 33 | 41 | 42 | 61 | 64 | 65 | 67 | 71 | 72 => {
                (Influence::Normal, ids)
            }
            other => bail!("unsupported Open DDL barrier action {other}"),
        };
        Ok((
            Blocked {
                influence,
                table_ids,
            },
            old,
        ))
    }
}

pub(super) fn indices(columns: &[Column]) -> Vec<Index> {
    let mut out = Vec::new();
    for (offset, column) in columns.iter().enumerate() {
        let primary = column.flags & (8 | 2) != 0;
        if primary || column.flags & 16 != 0 {
            out.push(Index {
                id: if primary { 1 } else { out.len() as i64 + 1 },
                name: if primary {
                    "primary".into()
                } else {
                    format!("{}_idx", column.name)
                },
                primary,
                unique: true,
                columns: vec![IndexColumn {
                    name: column.name.clone(),
                    offset,
                }],
            });
        }
    }
    out
}

fn exchange(query: &str, schema: &str) -> Result<((String, String), (String, String))> {
    // sqlparser does not cover this TiDB operation; tokenize its exact grammar
    // so quoted names and dots inside quoted identifiers remain intact.
    let mut tokens = Tokenizer::new(&MySqlDialect {}, query).tokenize()?;
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    if tokens.last() == Some(&Token::SemiColon) {
        tokens.pop();
    }
    let mut at = 0;
    fn word(tokens: &[Token], at: &mut usize, expected: &str) -> Result<()> {
        ensure!(
            matches!(tokens.get(*at),Some(Token::Word(w)) if w.quote_style.is_none()&&w.value.eq_ignore_ascii_case(expected)),
            "invalid Open EXCHANGE PARTITION grammar: expected {expected}"
        );
        *at += 1;
        Ok(())
    }
    fn ident(tokens: &[Token], at: &mut usize) -> Result<String> {
        let Some(Token::Word(w)) = tokens.get(*at) else {
            bail!("missing Open exchange identifier");
        };
        *at += 1;
        Ok(w.value.clone())
    }
    fn name(tokens: &[Token], at: &mut usize, schema: &str) -> Result<(String, String)> {
        let first = ident(tokens, at)?;
        if tokens.get(*at) == Some(&Token::Period) {
            *at += 1;
            Ok((first, ident(tokens, at)?))
        } else {
            Ok((schema.into(), first))
        }
    }
    word(&tokens, &mut at, "alter")?;
    word(&tokens, &mut at, "table")?;
    let source = name(&tokens, &mut at, schema)?;
    word(&tokens, &mut at, "exchange")?;
    word(&tokens, &mut at, "partition")?;
    ident(&tokens, &mut at)?;
    word(&tokens, &mut at, "with")?;
    word(&tokens, &mut at, "table")?;
    let target = name(&tokens, &mut at, schema)?;
    if at < tokens.len() {
        let without = matches!(tokens.get(at),Some(Token::Word(w)) if w.quote_style.is_none()&&w.value.eq_ignore_ascii_case("without"));
        word(&tokens, &mut at, if without { "without" } else { "with" })?;
        word(&tokens, &mut at, "validation")?;
    }
    ensure!(at == tokens.len(), "unexpected Open exchange DDL suffix");
    Ok((source, target))
}
