//! Import a running target index without acquiring submission ownership.
use super::*;
use crate::codec::Table;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlparser::{
    ast::{AlterTableOperation, Expr, Statement, TableConstraint},
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer, Whitespace},
};

#[derive(Serialize, Deserialize, PartialEq)]
pub(super) struct Proof {
    pub table_id: u64,
    pub schema: Value,
}

// Before 8.5, information_schema.ddl_jobs can omit another client's active
// job (TiDB #55725). ADMIN includes the running queue as well as history.
fn legacy(version: &str) -> bool {
    let Some((_, suffix)) = version.split_once("TiDB-v") else {
        return true;
    };
    let numbers = suffix
        .split('.')
        .take(3)
        .map(|p| {
            p.chars()
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse::<u64>()
        })
        .collect::<std::result::Result<Vec<_>, _>>();
    match numbers.as_deref() {
        Ok([major, minor, patch]) => {
            (*major, *minor, *patch) < (8, 5, 0)
                || (*major, *minor, *patch) == (8, 5, 0) && suffix.contains('-')
        }
        _ => true,
    }
}

pub(super) fn can_bundle_index_jobs(version: &str) -> bool {
    version.contains("TiDB") && !legacy(version)
}

pub(super) fn active_query(version: &str) -> &'static str {
    if legacy(version) {
        "ADMIN SHOW DDL JOBS 1 WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing')"
    } else {
        "SELECT CAST(JOB_ID AS UNSIGNED) AS id,CAST(TABLE_ID AS UNSIGNED) AS table_id,CAST(QUERY AS CHAR) AS query FROM information_schema.ddl_jobs WHERE DB_NAME=? AND TABLE_NAME=? AND JOB_TYPE LIKE 'add index%' AND STATE IN ('running','queueing')"
    }
}

pub(super) async fn has_active(
    down: &mut MySqlConnection,
    db: &str,
    table: &str,
    version: &str,
) -> Result<bool> {
    Ok(sqlx::query(active_query(version))
        .bind(db)
        .bind(table)
        .fetch_optional(down)
        .await?
        .is_some())
}

pub(super) async fn active(
    down: &mut MySqlConnection,
    db: &str,
    table: &str,
    version: &str,
) -> Result<Vec<(u64, u64, String)>> {
    if legacy(version) {
        let rows = sqlx::query(active_query(version))
            .bind(db).bind(table).fetch_all(&mut *down).await?;
        let mut result = Vec::new();
        for r in rows {
            let id = admin_id(&r, "JOB_ID")?;
            result.push((
                id,
                admin_id(&r, "TABLE_ID")?,
                admin_query(down, &r, id).await?,
            ));
        }
        return Ok(result);
    }
    sqlx::query(active_query(version))
        .bind(db).bind(table).fetch_all(down).await?.into_iter().map(|r| Ok((r.try_get("id")?,r.try_get("table_id")?,r.try_get("query")?))).collect()
}

fn admin_id(row: &sqlx::mysql::MySqlRow, name: &str) -> Result<u64> {
    match row.try_get::<u64, _>(name) {
        Ok(id) => Ok(id),
        Err(sqlx::Error::ColumnDecode { .. }) => Ok(u64::try_from(row.try_get::<i64, _>(name)?)?),
        Err(error) => Err(error.into()),
    }
}

async fn admin_query(
    down: &mut MySqlConnection,
    row: &sqlx::mysql::MySqlRow,
    id: u64,
) -> Result<String> {
    match row.try_get("QUERY") {
        Ok(query) => Ok(query),
        Err(sqlx::Error::ColumnNotFound(_)) => {
            // 7.5's SHOW DDL JOBS has no QUERY column. IDs are parsed numeric
            // values; this ADMIN grammar does not accept parameter markers.
            let rows = sqlx::query(&format!("ADMIN SHOW DDL JOB QUERIES {id}"))
                .fetch_all(down)
                .await?;
            ensure!(rows.len() == 1, "missing or ambiguous external job query");
            Ok(rows[0].try_get("QUERY")?)
        }
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn legacy_state(
    down: &mut MySqlConnection,
    job: &Job,
) -> Result<Vec<(u64, String, String, String)>> {
    let proof = job
        .adoption
        .as_ref()
        .context("missing imported job proof")?;
    let rows = sqlx::query(
        "ADMIN SHOW DDL JOBS 1 WHERE JOB_ID=? AND TABLE_ID=? AND DB_NAME=? AND TABLE_NAME=?",
    )
    .bind(job.id.context("missing imported job ID")?)
    .bind(proof.table_id)
    .bind(&job.db)
    .bind(&job.table)
    .fetch_all(&mut *down)
    .await?;
    let mut result = Vec::new();
    for r in rows {
        let id = admin_id(&r, "JOB_ID")?;
        result.push((
            id,
            r.try_get("JOB_TYPE")?,
            r.try_get("STATE")?,
            admin_query(down, &r, id).await?,
        ));
    }
    Ok(result)
}

#[derive(Clone, Debug, PartialEq)]
struct Definition {
    name: Option<String>,
    unique: bool,
    invisible: bool,
    global: bool,
    predicate: Option<Expr>,
    columns: Vec<Expr>,
}
fn definition(
    constraint: TableConstraint,
    invisible: bool,
    predicate: Option<Expr>,
    global: bool,
) -> Result<Definition> {
    let (name, unique, columns) = match constraint {
        TableConstraint::Index(i) => (i.name, false, i.columns),
        TableConstraint::Unique(i) => (i.index_name.or(i.name), true, i.columns),
        _ => bail!("external DDL is not an add-index"),
    };
    Ok(Definition {
        name: name.map(|n| n.value.to_ascii_lowercase()),
        unique,
        invisible,
        global,
        predicate,
        columns: columns
            .into_iter()
            .map(|c| crate::expression::parse(&c.column.expr.to_string()))
            .collect::<Result<_>>()?,
    })
}
// TiDB/MySQL index visibility is absent from sqlparser's index AST. Keep
// the option per top-level operation while parsing the rest of the statement.
struct IndexTokens {
    tokens: Vec<Token>,
    visibility: Vec<bool>,
    globals: Vec<bool>,
    predicates: Vec<Option<Expr>>,
}
fn index_tokens(sql: &str) -> Result<IndexTokens> {
    let mut raw = Vec::new();
    for token in Tokenizer::new(&MySqlDialect {}, sql).tokenize()? {
        match token {
            Token::Whitespace(Whitespace::MultiLineComment(comment)) => {
                let comment = comment.as_str();
                let body = if let Some(body) = comment.strip_prefix('!') {
                    Some(
                        body.trim_start_matches(|c: char| c.is_ascii_digit())
                            .trim_start(),
                    )
                } else if let Some(body) = comment.strip_prefix("T!") {
                    Some(if body.starts_with('[') {
                        body.split_once(']')
                            .context("invalid TiDB executable comment")?
                            .1
                            .trim_start()
                    } else {
                        body.trim_start()
                    })
                } else {
                    None
                };
                if let Some(body) = body {
                    raw.extend(
                        Tokenizer::new(&MySqlDialect {}, body)
                            .tokenize()?
                            .into_iter()
                            .filter(|t| !matches!(t, Token::Whitespace(_))),
                    );
                }
            }
            Token::Whitespace(_) => (),
            other => raw.push(other),
        }
    }
    let mut clean = Vec::new();
    let mut invisible = vec![false];
    let mut globals = vec![false];
    let mut conditions: Vec<Vec<Token>> = vec![Vec::new()];
    let mut where_seen = vec![false];
    let (mut depth, mut closed, mut predicate) = (0usize, false, false);
    for token in raw {
        match &token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth = depth.checked_sub(1).context("unbalanced index DDL")?;
                if depth == 0 {
                    closed = true;
                }
            }
            Token::Comma if depth == 0 => {
                invisible.push(false);
                globals.push(false);
                conditions.push(Vec::new());
                where_seen.push(false);
                closed = false;
                predicate = false;
            }
            Token::SemiColon if depth == 0 => predicate = false,
            Token::Word(w) if depth == 0 && closed && !predicate && w.quote_style.is_none() => {
                if w.value.eq_ignore_ascii_case("INVISIBLE")
                    || w.value.eq_ignore_ascii_case("VISIBLE")
                {
                    *invisible.last_mut().unwrap() = w.value.eq_ignore_ascii_case("INVISIBLE");
                    continue;
                }
                if w.value.eq_ignore_ascii_case("GLOBAL") {
                    *globals.last_mut().unwrap() = true;
                    continue;
                }
                if w.value.eq_ignore_ascii_case("WHERE") {
                    predicate = true;
                    *where_seen.last_mut().unwrap() = true;
                    closed = false;
                    continue;
                }
            }
            _ => (),
        }
        if predicate {
            conditions.last_mut().unwrap().push(token);
        } else {
            clean.push(token);
        }
    }
    ensure!(depth == 0, "unbalanced index DDL");
    let mut predicates = Vec::new();
    for (i, condition) in conditions.into_iter().enumerate() {
        if condition.is_empty() {
            ensure!(!where_seen[i], "missing external index predicate");
            predicates.push(None);
            continue;
        }
        let mut parser = Parser::new(&MySqlDialect {}).with_tokens(condition);
        let expression = parser.parse_expr()?;
        loop {
            let Token::Word(w) = parser.peek_token().token else {
                break;
            };
            if w.quote_style.is_some()
                || !(w.value.eq_ignore_ascii_case("INVISIBLE")
                    || w.value.eq_ignore_ascii_case("VISIBLE")
                    || w.value.eq_ignore_ascii_case("GLOBAL"))
            {
                break;
            }
            if w.value.eq_ignore_ascii_case("GLOBAL") {
                globals[i] = true;
            } else {
                invisible[i] = w.value.eq_ignore_ascii_case("INVISIBLE");
            }
            parser.next_token();
        }
        ensure!(
            parser.peek_token().token == Token::EOF,
            "trailing external index predicate tokens"
        );
        predicates.push(Some(crate::expression::parse(&expression.to_string())?));
    }
    Ok(IndexTokens {
        tokens: clean,
        visibility: invisible,
        globals,
        predicates,
    })
}

fn added(query: &str) -> Result<Vec<Definition>> {
    let IndexTokens {
        tokens,
        visibility,
        globals,
        predicates,
    } = index_tokens(query)?;
    let mut statements = Parser::new(&MySqlDialect {})
        .with_tokens(tokens)
        .parse_statements()?;
    ensure!(statements.len() == 1, "multiple external DDL statements");
    match statements.remove(0) {
        Statement::AlterTable(a) => {
            let mut result = Vec::new();
            for (i, op) in a.operations.into_iter().enumerate() {
                match op {
                    AlterTableOperation::AddConstraint { constraint, .. } => {
                        result.push(definition(
                            constraint,
                            visibility.get(i).copied().unwrap_or(false),
                            predicates.get(i).cloned().flatten(),
                            globals.get(i).copied().unwrap_or(false),
                        )?)
                    }
                    AlterTableOperation::Algorithm { .. } | AlterTableOperation::Lock { .. } => (),
                    _ => bail!("external job mixes add-index with other DDL"),
                }
            }
            Ok(result)
        }
        Statement::CreateIndex(i) => {
            ensure!(
                i.predicate.is_none() && i.include.is_empty() && i.with.is_empty(),
                "unsupported external index predicate or included columns"
            );
            Ok(vec![Definition {
                name: i
                    .name
                    .map(|n| n.to_string().trim_matches('`').to_ascii_lowercase()),
                unique: i.unique,
                invisible: visibility[0],
                global: globals[0],
                predicate: predicates[0].clone(),
                columns: i
                    .columns
                    .into_iter()
                    .map(|c| crate::expression::parse(&c.column.expr.to_string()))
                    .collect::<Result<_>>()?,
            }])
        }
        _ => bail!("external DDL is not an index statement"),
    }
}
fn expected(table: &Table) -> Result<Vec<Definition>> {
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["is_primary"] != true)
        .map(|index| {
            let columns = index["idx_cols"]
                .as_array()
                .context("missing source index columns")?
                .iter()
                .map(|key| {
                    let raw = crate::codec::index_column(&schema, key)?;
                    let mut sql = if raw["hidden"] == true {
                        crate::expression::render_index(raw, 0)?
                    } else {
                        crate::codec::quote(
                            key["name"]["O"]
                                .as_str()
                                .context("missing source index column")?,
                        )
                    };
                    if let Some(length) = key["length"].as_i64().filter(|n| *n > 0) {
                        ensure!(
                            raw["hidden"] != true,
                            "expression index cannot have a prefix"
                        );
                        sql += &format!("({length})");
                    }
                    crate::expression::parse(&sql)
                })
                .collect::<Result<_>>()?;
            Ok(Definition {
                name: Some(
                    index["idx_name"]["O"]
                        .as_str()
                        .context("missing source index name")?
                        .to_ascii_lowercase(),
                ),
                unique: index["is_unique"] == true,
                invisible: index["is_invisible"] == true,
                global: index["is_global"] == true,
                predicate: index["partial_condition_expr_string"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(crate::expression::parse)
                    .transpose()?,
                columns,
            })
        })
        .collect()
}
pub(super) fn matching(
    table: &Table,
    query: &str,
    missing: &HashSet<String>,
) -> Result<Vec<String>> {
    let expected = expected(table)?;
    let mut result = Vec::new();
    for actual in added(query)? {
        let candidates = expected
            .iter()
            .filter(|e| {
                e.name.as_ref().is_some_and(|n| missing.contains(n))
                    && e.unique == actual.unique
                    && e.invisible == actual.invisible
                    && e.global == actual.global
                    && e.predicate == actual.predicate
                    && e.columns == actual.columns
                    && actual
                        .name
                        .as_ref()
                        .is_none_or(|n| e.name.as_ref() == Some(n))
            })
            .collect::<Vec<_>>();
        ensure!(
            candidates.len() == 1,
            "missing or ambiguous source index for external job"
        );
        let name = candidates[0].name.clone().unwrap();
        ensure!(!result.contains(&name), "external job repeats an index");
        result.push(name);
    }
    ensure!(!result.is_empty(), "empty external add-index");
    Ok(result)
}

fn tracked(known: &[(Option<u64>, String)], id: u64, query: &str) -> Result<bool> {
    let query = normalized(query)?;
    Ok(known.iter().any(|(known_id, known_query)| {
        *known_id == Some(id) || known_id.is_none() && *known_query == query
    }))
}

pub(super) struct Candidates {
    schema: Value,
    wanted: HashSet<String>,
}

pub(super) fn candidates(table: &Table, ignored: &HashSet<String>) -> Result<Option<Candidates>> {
    if !table.present() {
        return Ok(None);
    }
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let wanted = schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["is_primary"] != true)
        .filter_map(|i| i["idx_name"]["O"].as_str())
        .map(str::to_ascii_lowercase)
        .filter(|n| !ignored.contains(n))
        .collect::<HashSet<_>>();
    Ok((!wanted.is_empty()).then_some(Candidates { schema, wanted }))
}

pub(super) async fn discover(
    down: &mut MySqlConnection,
    feed: &str,
    table: &Table,
    ignored: &HashSet<String>,
    known: &[(Option<u64>, String)],
    candidates: Candidates,
    observation: crate::ddl::IndexObservation,
) -> Result<bool> {
    let Candidates { schema, wanted } = candidates;
    // The schema check and this probe use the same physical connection.
    // A failed snapshot may not have yielded a version.
    let fetched: String;
    let version = if let Some(version) = observation.version.as_deref() {
        version
    } else {
        fetched = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut *down)
            .await?;
        &fetched
    };
    if !version.contains("TiDB") {
        return Ok(false);
    }
    let rows = match observation.active_jobs {
        Some(jobs) if can_bundle_index_jobs(version) => jobs,
        _ => active(down, table.target_db(), table.target_name(), version).await?,
    };
    let mut imports = Vec::new();
    let mut allowances = ignored.clone();
    for (id, table_id, query) in rows {
        if tracked(known, id, &query)? {
            continue;
        }
        let names = matching(table, &query, &wanted).map_err(|error| {
            Pending(format!(
                "external DDL job {id} still running without a matching source index: {error:#}"
            ))
        })?;
        ensure!(
            names.iter().all(|n| !allowances.contains(n)),
            "ambiguous external index jobs"
        );
        allowances.extend(names.iter().cloned());
        imports.push((id, table_id, query, names));
    }
    if imports.is_empty() {
        return Ok(false);
    }
    crate::ddl::validate_indexes(down, table, &allowances).await?;
    let target_id: u64 = sqlx::query_scalar("SELECT CAST(TIDB_TABLE_ID AS UNSIGNED) FROM information_schema.tables WHERE table_schema=? AND table_name=?").bind(table.target_db()).bind(table.target_name()).fetch_one(&mut *down).await?;
    let checkpoint: u64 = sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=?")
        .bind(feed)
        .fetch_one(&mut *down)
        .await?;
    for (id, table_id, query, names) in imports {
        ensure!(
            table_id == target_id,
            "external job belongs to a replaced target table"
        );
        let proof = Proof {
            table_id,
            schema: schema.clone(),
        };
        sqlx::query("INSERT INTO tidb_cdc.ddl_adoptions(feed,ts,query_hash,query_text,db_name,table_name,job_id,index_names,proof_json) VALUES(?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE job_id=VALUES(job_id)")
            .bind(feed).bind(checkpoint).bind(Sha256::digest(query.as_bytes()).to_vec()).bind(&query).bind(table.target_db()).bind(table.target_name()).bind(id).bind(serde_json::to_string(&names)?).bind(serde_json::to_string(&proof)?).execute(&mut *down).await?;
        let stored = sqlx::query("SELECT query_text,db_name,table_name,index_names,proof_json FROM tidb_cdc.ddl_adoptions WHERE feed=? AND job_id=?")
            .bind(feed).bind(id).fetch_one(&mut *down).await?;
        ensure!(
            stored.try_get::<String, _>("query_text")? == query
                && stored.try_get::<String, _>("db_name")? == table.target_db()
                && stored.try_get::<String, _>("table_name")? == table.target_name()
                && serde_json::from_str::<Vec<String>>(
                    &stored.try_get::<String, _>("index_names")?
                )? == names
                && serde_json::from_str::<Proof>(&stored.try_get::<String, _>("proof_json")?)?
                    == proof,
            "persisted external DDL identity differs from the observed job"
        );
        log::info!("adopt running downstream index feed={feed} job={id} target_table={table_id} indexes={names:?}");
    }
    Ok(true)
}

#[cfg(test)]
#[path = "adoption/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "adoption/global_index_tests.rs"]
mod global_index_tests;
