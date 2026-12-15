//! DDL jobs share the CDC frontier with DML. A durable intent bridges MySQL's
//! implicit DDL commit and our transactional checkpoint/schema-history commit.
use crate::{
    cdcpb::event::Row,
    codec::{job_meta, quote, Table},
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::{Connection, Executor, MySqlConnection, Row as _};
use std::fmt;

mod create_tables;
pub(crate) mod schema_store_options;
#[cfg(test)]
mod snapshot_test;
#[cfg(test)]
mod pinned_mysql_writer_tests;
mod validation_snapshot;

#[derive(Debug)]
pub struct Fatal(pub String);
impl fmt::Display for Fatal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
impl std::error::Error for Fatal {}

/// A failed metadata read does not prove schema drift. Retain its I/O cause so
/// the owner can reconnect and reconcile the durable DDL intent.
pub(crate) fn validation_error(context: &str, error: anyhow::Error) -> anyhow::Error {
    if matches!(
        error.downcast_ref::<sqlx::Error>(),
        Some(sqlx::Error::Io(_))
    ) || error.is::<crate::ddl_job::Pending>()
        || error.is::<crate::bdr::Catchup>()
    {
        error.context(context.to_owned())
    } else {
        Fatal(format!("{context}: {error:#}")).into()
    }
}

fn retryable_number(number: u16) -> bool {
    !matches!(
        number,
        1044 | 1045 | 1046 | 1049 | 1064 | 1066 | 1072 | 1082 | 1146 | 1149 | 1166 | 1505 | 3750
    )
}
fn retryable(error: &anyhow::Error) -> bool {
    if error.is::<Fatal>()
        || error.is::<crate::worker::Stopped>()
        || crate::sql_timeout::terminal(error)
    {
        return false;
    }
    if error.is::<crate::ddl_job::Pending>() {
        return true;
    }
    match error.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::Database(database)) => database
            .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .is_some_and(|database| retryable_number(database.number())),
        Some(_) => true,
        None => false,
    }
}
pub(crate) fn ignorable(error: &sqlx::Error, replay: bool) -> Option<u16> {
    error
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number())
        .filter(|n| ignorable_number(*n, replay))
}

fn ignorable_number(number: u16, replay: bool) -> bool {
    matches!(number, 1007 | 1008 | 1050 | 1051 | 1054 | 1060 | 1061 | 1068 | 1091 | 1176 | 1507 | 1517 | 1831)
        // Legacy Rust RENAME recovery also proves the new table and old absence.
        || replay && number == 1146
}

#[derive(Clone)]
pub struct Ddl {
    pub ts: u64,
    pub job: Value,
    // Only object result validation uses this projection. Source jobs retain
    // their original names, references and IDs for catalog/recovery decisions.
    pub(crate) target_job: Option<Value>,
    pub table: Table,
    pub query: String,
    pub(crate) sql_mode: u64,
    pub(crate) renamed_from: Option<(String, String)>,
}

struct Intent<'a> {
    feed: &'a str,
    ts: u64,
    before: &'a Table,
    json: &'a str,
    rows: Option<(&'a mut crate::pipeline::Pipeline, &'a Table)>,
    replay: bool,
}
#[async_trait::async_trait]
impl crate::sql_writer::Batch for Intent<'_> {
    async fn has_dml(
        &mut self,
        _down: &mut MySqlConnection,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<bool> {
        let Some((pipeline, jobs)) = self.rows.as_mut() else {
            return Ok(false);
        };
        crate::sql_writer::has_rows(
            pipeline,
            &[self.before],
            jobs,
            self.ts - 1,
            self.ts,
            control,
            pd,
        )
        .await
    }
    async fn execute(
        &mut self,
        tx: &mut MySqlConnection,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<u64> {
        let pending: Option<(u64, String)> =
            sqlx::query_as("SELECT ts,job_json FROM tidb_cdc.pending_ddl WHERE feed=?")
                .bind(self.feed)
                .fetch_optional(&mut *tx)
                .await?;
        self.replay = pending.is_some();
        if let Some(pending) = pending {
            ensure!(
                pending == (self.ts, self.json.to_owned()),
                "a different DDL intent is pending"
            );
            return Ok(0);
        }
        sqlx::query("INSERT INTO tidb_cdc.pending_ddl VALUES (?,?,?)")
            .bind(self.feed)
            .bind(self.ts)
            .bind(self.json)
            .execute(&mut *tx)
            .await?;
        let Some((pipeline, jobs)) = self.rows.as_mut() else {
            return Ok(0);
        };
        let rows =
            crate::delivery::stream_rows(tx, &[self.before], jobs, pipeline, self.ts, control, pd).await?;
        if rows > 0 {
            log::info!(
                "stage {rows} DML rows at DDL timestamp {} with the intent for {}",
                self.ts,
                self.feed
            );
        }
        Ok(rows)
    }
}

/// Source SQL is separate from the metadata-derived SQL actually sent to the
/// target. Keep native-readable source diagnostics without changing delivery.
fn source_query(job: &Value) -> Result<String> {
    use sqlparser::{
        dialect::MySqlDialect,
        keywords::Keyword,
        parser::Parser,
        tokenizer::{Token, Tokenizer},
    };
    let query = job["query"].as_str().context("missing source DDL query")?;
    let dialect = MySqlDialect {};
    let mut tail = Vec::new();
    let statements = match Parser::parse_sql(&dialect, query) {
        Ok(statements) => statements,
        Err(error) if job["type"] == 3 => {
            // sqlparser does not parse MySQL partition definitions. Parse the
            // CREATE prefix as an AST and retain the partition grammar tokens.
            let tokens = Tokenizer::new(&dialect, query)
                .with_unescape(false)
                .tokenize()?
                .into_iter()
                .filter(|t| !matches!(t, Token::Whitespace(_)))
                .collect::<Vec<_>>();
            let mut depth = 0;
            let at=tokens.iter().position(|token| {
                match token {Token::LParen=>depth+=1,Token::RParen=>depth-=1,_=>()}
                depth==0 && matches!(token,Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("PARTITION"))
            });
            let Some(at) = at else {
                return Err(error.into());
            };
            let prefix = tokens[..at]
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ");
            tail = tokens[at..].to_vec();
            Parser::parse_sql(&dialect, &prefix)?
        }
        Err(error) => return Err(error.into()),
    };
    ensure!(statements.len() == 1, "source DDL has multiple statements");
    let mut result = crate::sql_ast::restore_statement(&statements[0])?;
    for (i, token) in tail.iter().enumerate() {
        if matches!(token, Token::SemiColon) {
            continue;
        }
        let syntax = |word: &str| {
            matches!(
                word.to_ascii_uppercase().as_str(),
                "PARTITION"
                    | "BY"
                    | "RANGE"
                    | "HASH"
                    | "LIST"
                    | "KEY"
                    | "COLUMNS"
                    | "VALUES"
                    | "LESS"
                    | "THAN"
                    | "IN"
                    | "MAXVALUE"
                    | "PARTITIONS"
                    | "COMMENT"
                    | "ENGINE"
                    | "ALGORITHM"
            )
        };
        let function = matches!(token,Token::Word(w) if w.quote_style.is_none() && !syntax(&w.value))
            && tail.get(i + 1) == Some(&Token::LParen);
        let previous = i.checked_sub(1).and_then(|n| tail.get(n));
        let operator = |t: &Token| {
            matches!(
                t,
                Token::Eq | Token::Plus | Token::Minus | Token::Mul | Token::Div | Token::Mod
            )
        };
        let previous_function =
            matches!(previous,Some(Token::Word(w)) if w.quote_style.is_none() && !syntax(&w.value));
        let compact = matches!(token, Token::RParen | Token::Comma | Token::Period)
            || matches!(previous, Some(Token::LParen | Token::Comma | Token::Period))
            || operator(token)
            || previous.is_some_and(operator)
            || token == &Token::LParen && previous_function;
        if !compact {
            result.push(' ');
        }
        result += &match token {
            Token::Word(word) if word.quote_style.is_some() => quote(&word.value),
            Token::Word(word) if syntax(&word.value) => word.value.to_ascii_uppercase(),
            Token::Word(word) if word.keyword != Keyword::NoKeyword || function => {
                word.value.to_ascii_uppercase()
            }
            Token::Word(word) => quote(&word.value),
            _ => token.to_string(),
        };
    }
    Ok(result)
}

fn infos(job: &Value) -> impl Iterator<Item = &Value> {
    job["binlog"]["MultipleTableInfos"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(std::iter::once(&job["binlog"]["TableInfo"]))
}

/// Source table names, before renames/truncates, determine the async-index
/// barrier. CREATE LIKE additionally depends on its source, even though SQL
/// delivery reconstructs the resulting definition from TableInfo.
pub(crate) fn blocked_tables(job: &Value, before: &[&Table]) -> Result<Vec<(String, String)>> {
    let mut names = before
        .iter()
        .filter(|t| t.present())
        .map(|t| (t.db.clone(), t.name.clone()))
        .collect::<Vec<_>>();
    if job["type"] == 3 {
        names.clear();
        use sqlparser::{
            dialect::MySqlDialect,
            parser::Parser,
            tokenizer::{Token, Tokenizer},
        };
        let query = job["query"].as_str().context("missing CREATE query")?;
        let tokens = Tokenizer::new(&MySqlDialect {}, query)
            .tokenize()?
            .into_iter()
            .filter(|t| !matches!(t, Token::Whitespace(_)))
            .collect::<Vec<_>>();
        let mut depth = 0;
        let mut like_at = None;
        for (i, token) in tokens.iter().enumerate() {
            match token {
                Token::LParen => depth += 1,
                Token::RParen => depth -= 1,
                Token::Word(word)
                    if depth == 0
                        && word.quote_style.is_none()
                        && (word.value.eq_ignore_ascii_case("AS")
                            || word.value.eq_ignore_ascii_case("SELECT")) =>
                {
                    break
                }
                Token::Word(word)
                    if word.quote_style.is_none()
                        && word.value.eq_ignore_ascii_case("LIKE")
                        && (depth == 0
                            || depth == 1 && i > 0 && tokens[i - 1] == Token::LParen) =>
                {
                    like_at = Some(i + 1);
                    break;
                }
                _ => (),
            }
        }
        // Do not require the generic SQL parser to understand TiDB extensions
        // in an ordinary CREATE's columns or table options.
        if let Some(start) = like_at {
            let like = Parser::new(&MySqlDialect {})
                .with_tokens(tokens[start..].to_vec())
                .parse_object_name(true)?;
            let parts = like
                .0
                .iter()
                .map(|p| {
                    p.as_ident()
                        .map(|i| i.value.clone())
                        .context("invalid CREATE LIKE identifier")
                })
                .collect::<Result<Vec<_>>>()?;
            let (db, name) = match parts.as_slice() {
                [name] => {
                    let shared = job["involving_schema_info"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|i| {
                            i["mode"] == 1
                                && i["table"]
                                    .as_str()
                                    .is_some_and(|n| n.to_lowercase() == name.to_lowercase())
                        })
                        .filter_map(|i| i["database"].as_str())
                        .filter(|s| !s.is_empty())
                        .collect::<std::collections::HashSet<_>>();
                    ensure!(shared.len() <= 1, "ambiguous CREATE LIKE source database");
                    (
                        shared
                            .into_iter()
                            .next()
                            .or_else(|| job["schema_name"].as_str())
                            .context("missing CREATE LIKE database")?
                            .to_owned(),
                        name.clone(),
                    )
                }
                [db, name] => (db.clone(), name.clone()),
                _ => anyhow::bail!("invalid CREATE LIKE source name"),
            };
            names.push((db, name));
        }
    }
    names.sort();
    names.dedup();
    Ok(names)
}

/// Resolve an unqualified LIKE source using TiDB's shared involving table
/// before sink routing. The CREATE destination is not the session's source DB.
fn source_create_query(job: &Value) -> Result<String> {
    let query = job["query"].as_str().context("missing CREATE query")?;
    let dependencies = blocked_tables(job, &[])?;
    let Some((schema, _)) = dependencies.first() else {
        return Ok(query.into());
    };
    let destination = job["schema_name"]
        .as_str()
        .context("missing CREATE database")?;
    if schema.eq_ignore_ascii_case(destination) {
        return Ok(query.into());
    }
    use sqlparser::{
        dialect::MySqlDialect,
        tokenizer::{Token, Tokenizer},
    };
    let tokens = Tokenizer::new(&MySqlDialect {}, query)
        .tokenize_with_location()?
        .into_iter()
        .filter(|t| !matches!(t.token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let at = tokens
        .iter()
        .position(|t| {
            matches!(&t.token, Token::Word(w)
        if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("LIKE"))
        })
        .context("CREATE LIKE dependency has no LIKE clause")?;
    if tokens.get(at + 2).is_some_and(|t| t.token == Token::Period) {
        return Ok(query.into());
    }
    let reference = tokens.get(at + 1).context("CREATE LIKE has no reference")?;
    ensure!(
        matches!(reference.token, Token::Word(_)),
        "CREATE LIKE reference is not an identifier"
    );
    let start = crate::sql_timestamp::byte_offset(
        query,
        reference.span.start.line,
        reference.span.start.column,
    )
    .context("invalid CREATE LIKE source span")?;
    Ok(format!(
        "{}{}.{}",
        &query[..start],
        quote(schema),
        &query[start..]
    ))
}

pub fn relevant(job: &Value, table: &Table) -> bool {
    if !table.present() {
        return matches!(job["type"].as_u64(), Some(3 | 25 | 60))
            && job["schema_name"]
                .as_str()
                .is_some_and(|db| db.eq_ignore_ascii_case(&table.db))
            && infos(job).any(|info| {
                info["name"]["O"]
                    .as_str()
                    .is_some_and(|name| name.eq_ignore_ascii_case(&table.name))
            });
    }
    job["table_id"].as_i64() == Some(table.id)
        || matches!(job["type"].as_u64(), Some(42 | 47))
            && infos(job).any(|info| info["id"].as_i64() == Some(table.id))
}

fn supported(kind: u64) -> bool {
    matches!(kind, 5 | 6 | 7 | 8 | 12 | 15 | 17 | 18 | 22 | 33)
}

fn column_lineage(job: &Value, old: &Table, next: &Table) -> Result<Vec<(u64, u64)>> {
    let mut lineage = Vec::new();
    for job in std::iter::once(job).chain(
        job["multi_schema_info"]["sub_jobs"]
            .as_array()
            .into_iter()
            .flatten(),
    ) {
        if job["type"] != 12 {
            continue;
        }
        let args = &job["raw_args"];
        let before = args["old_column_name"]["O"]
            .as_str()
            .or_else(|| args[1]["O"].as_str());
        let after = args["column"]["name"]["O"]
            .as_str()
            .or_else(|| args[0]["name"]["O"].as_str());
        if let (Some(before), Some(after)) = (before, after) {
            let before = old
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(before))
                .context("missing old MODIFY column")?;
            let after = next
                .columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(after))
                .context("missing new MODIFY column")?;
            lineage.push((after.id, before.id));
        } else {
            ensure!(
                old.columns
                    .iter()
                    .all(|c| next.columns.iter().any(|n| n.id == c.id)),
                "MODIFY changed column IDs without lineage metadata"
            );
        }
    }
    Ok(lineage)
}

pub(crate) fn sql_mode(bits: u64) -> String {
    // Expand primitive TiDB/MySQL mode bits; obsolete composite flags and
    // NO_AUTO_CREATE_USER have no effect on the table DDL handled here.
    let names = [
        (0, "REAL_AS_FLOAT"),
        (1, "PIPES_AS_CONCAT"),
        (2, "ANSI_QUOTES"),
        (3, "IGNORE_SPACE"),
        (5, "ONLY_FULL_GROUP_BY"),
        (6, "NO_UNSIGNED_SUBTRACTION"),
        (7, "NO_DIR_IN_CREATE"),
        (19, "NO_AUTO_VALUE_ON_ZERO"),
        (20, "NO_BACKSLASH_ESCAPES"),
        (21, "STRICT_TRANS_TABLES"),
        (22, "STRICT_ALL_TABLES"),
        (23, "NO_ZERO_IN_DATE"),
        (24, "NO_ZERO_DATE"),
        (25, "ALLOW_INVALID_DATES"),
        (26, "ERROR_FOR_DIVISION_BY_ZERO"),
        (29, "HIGH_NOT_PRECEDENCE"),
        (30, "NO_ENGINE_SUBSTITUTION"),
        (31, "PAD_CHAR_TO_FULL_LENGTH"),
        (32, "ALLOW_INVALID_DATES"),
    ];
    names
        .into_iter()
        .filter(|(bit, _)| bits & (1u64 << bit) != 0)
        .map(|(_, name)| name)
        .collect::<Vec<_>>()
        .join(",")
}

pub fn read_job(row: &Row, jobs: &Table) -> Result<Option<Value>> {
    read_job_with_schema_store(row, jobs, schema_store_options::configured())
}

pub(crate) fn read_job_with_schema_store(row: &Row, jobs: &Table, options: &schema_store_options::Spec) -> Result<Option<Value>> {
    if row.op_type == 2 {
        return Ok(None);
    }
    let meta_id = jobs
        .columns
        .iter()
        .find(|c| c.name == "job_meta")
        .context("missing job_meta column")?
        .id;
    let meta = job_meta(&row.value, meta_id)?;
    let mut job: Value = serde_json::from_slice(meta)?;
    // v8.5.8 normalizes all successful jobs to Done in tidb_ddl_job.
    if job["state"] != 4 {
        return Ok(None);
    }
    let kind = job["type"].as_u64().context("missing DDL type")?;
    ensure!(
        kind <= u8::MAX as u64,
        "DDL type overflows native ActionType"
    );
    if !crate::filter::ddl_allowed(kind) {
        return Ok(None);
    }
    // TiDB publishes Done jobs before their history FinishedTS is filled.
    // The MVCC entry owns both timestamps, matching the upstream mounter.
    job["start_ts"] = Value::from(row.start_ts);
    job["binlog"]["FinishedTS"] = Value::from(row.commit_ts);
    // Native schema store discards this completed job before it enters the
    // unsorted schema-event cache. Do the same before any catalog, scheduling,
    // redo, blackhole, or sink DDL consumer can observe the decoded job.
    if options.ignores(row.commit_ts) {
        log::info!("ignore ddl job by commit ts={}", row.commit_ts);
        return Ok(None);
    }
    Ok(Some(job))
}

impl Ddl {
    pub(crate) fn parse_job(job: Value, ts: u64, table: &Table) -> Result<Option<Self>> {
        if job["type"] == 2
            && job["schema_name"]
                .as_str()
                .is_some_and(|db| db.eq_ignore_ascii_case(&table.db))
        {
            return Err(Fatal("DROP DATABASE replication is not implemented".into()).into());
        }
        if !relevant(&job, table) {
            return Ok(None);
        }
        Self::from_job(job, ts, table)
            .map(Some)
            .map_err(|e| Fatal(format!("cannot replicate DDL at {ts}: {e:#}")).into())
    }

    pub fn from_job(job: Value, ts: u64, table: &Table) -> Result<Self> {
        Self::from_job_inner(job, ts, table, true)
    }

    pub(crate) fn from_source_job(job: Value, ts: u64, table: &Table) -> Result<Self> {
        Self::from_job_inner(job, ts, table, false)
    }

    fn from_job_inner(job: Value, ts: u64, table: &Table, render_sql: bool) -> Result<Self> {
        // DDL names are projected once after the full source query is built.
        // Existing target overlays must not leak into a source ALTER/CREATE
        // and then pass through the routing rules a second time.
        let source_table = table.source_table()?;
        let table = source_table.as_ref();
        let kind = job["type"].as_u64().context("missing DDL type")?;
        let allowed = supported(kind)
            || matches!(
                kind,
                3 | 4
                    | 9
                    | 10
                    | 11
                    | 13
                    | 14
                    | 19
                    | 20
                    | 23
                    | 25
                    | 32
                    | 41
                    | 42
                    | 47
                    | 60
                    | 64
                    | 65
                    | 67
                    | 71
                    | 72
            )
            || kind == 61
                && job["multi_schema_info"]["sub_jobs"]
                    .as_array()
                    .is_some_and(|sub| {
                        !sub.is_empty()
                            && sub
                                .iter()
                                .all(|s| s["type"].as_u64().is_some_and(|kind| supported(kind) || kind == 32))
                    });
        ensure!(allowed, "unsupported DDL type {kind}: {}", job["query"]);
        ensure!(
            job["query"].as_str().is_some_and(|q| !q.is_empty()),
            "missing DDL query"
        );
        if render_sql && kind == 25 {
            use sqlparser::{
                dialect::MySqlDialect,
                tokenizer::{Token, Tokenizer},
            };
            let tokens =
                Tokenizer::new(&MySqlDialect {}, job["query"].as_str().unwrap()).tokenize()?;
            let words = tokens
                .iter()
                .filter(|t| !matches!(t, Token::Whitespace(_)))
                .take(4)
                .map(|t| match t {
                    Token::Word(w) if w.quote_style.is_none() => w.value.to_ascii_uppercase(),
                    _ => String::new(),
                })
                .collect::<Vec<_>>();
            ensure!(
                words != ["RECOVER", "TABLE", "BY", "JOB"],
                "RECOVER TABLE BY JOB requires a source-to-target DDL job mapping"
            );
        }
        let mut renamed_from = None;
        let mut mode = job["sql_mode"].as_u64().unwrap_or(0);
        let (next, query) = match kind {
            42 => {
                let mut exchange = crate::exchange::Exchange::from_job(&job)?;
                exchange.resolve(table)?;
                (exchange.after(table)?, exchange.query())
            }
            4 => (
                Table::absent_mode(&table.db, &table.name, table.force_replicate),
                format!("DROP TABLE {}", table.qualified),
            ),
            3 | 25 | 60 => {
                ensure!(
                    !table.present(),
                    "CREATE cannot replace a live tracked table"
                );
                let info = infos(&job)
                    .find(|info| {
                        info["name"]["O"]
                            .as_str()
                            .is_some_and(|name| name.eq_ignore_ascii_case(&table.name))
                    })
                    .context("missing CREATE table info")?;
                let next = Table::from_value_mode(
                    info,
                    job["schema_name"]
                        .as_str()
                        .context("missing CREATE database")?,
                    info["name"]["O"].as_str().unwrap(),
                    table.force_replicate,
                )?;
                if (render_sql || !info["ttl_info"].is_null())
                    && kind != 25
                    && next.has_generated()?
                {
                    mode &= !(1 << 20);
                }
                // TTL must be disabled before any downstream consumes CREATE,
                // including MQ/storage consumers of otherwise source SQL.
                let query = if !info["ttl_info"].is_null() && kind != 25 {
                    next.create_sql(mode)?
                } else if !render_sql && kind == 60 {
                    create_tables::source_query(&job, next.id)?
                } else if !render_sql && kind == 3 {
                    source_create_query(&job)?
                } else if !render_sql || kind == 25 {
                    job["query"].as_str().unwrap().to_owned()
                } else {
                    next.create_sql(mode)?
                };
                (next, query)
            }
            14 | 47 => {
                let info = infos(&job)
                    .filter(|info| info["id"].as_i64() == Some(table.id))
                    .last()
                    .context("missing RENAME table info")?;
                let db = if kind == 14 {
                    job["schema_name"]
                        .as_str()
                        .context("missing RENAME database")?
                } else {
                    let i = job["binlog"]["MultipleTableInfos"]
                        .as_array()
                        .context("missing RENAME tables")?
                        .iter()
                        .rposition(|info| info["id"].as_i64() == Some(table.id))
                        .context("missing RENAME table position")?;
                    job["involving_schema_info"][2 * i + 1]["database"]
                        .as_str()
                        .context("missing RENAME destination database")?
                };
                let db = if db.eq_ignore_ascii_case(&table.db) {
                    &table.db
                } else {
                    db
                };
                let next = Table::from_value_mode(
                    info,
                    db,
                    info["name"]["O"]
                        .as_str()
                        .context("missing RENAME table name")?,
                    table.force_replicate,
                )?;
                ensure!(next.id == table.id, "RENAME changed table ID");
                let query = format!("RENAME TABLE {} TO {}", table.qualified, next.qualified);
                renamed_from = Some((table.db.clone(), table.name.clone()));
                (next, query)
            }
            _ => {
                let next = Table::from_value_mode(
                    &job["binlog"]["TableInfo"],
                    &table.db,
                    &table.name,
                    table.force_replicate,
                )?;
                ensure!(
                    matches!(kind, 11 | 71 | 72) || next.id == table.id,
                    "unexpected table ID change"
                );
                let query = if matches!(kind, 65 | 67) {
                    // An ALTER TTL_ENABLE='ON' source job must never re-enable
                    // downstream expiration. Preserve its resulting definition
                    // and interval while projecting the enabled bit to OFF.
                    crate::ttl::alter_sql(&next, mode)?
                } else if !render_sql {
                    // Source consumers need the post-DDL schema, including
                    // lossy conversions, without replaying it on a SQL target.
                    job["query"].as_str().unwrap().into()
                } else if kind == 11 {
                    format!("TRUNCATE TABLE {}", table.qualified)
                } else if (supported(kind) || kind == 61)
                    && (matches!(kind, 7 | 61)
                        || table.has_generated()?
                        || next.has_generated()?
                        || table
                            .columns
                            .iter()
                            .chain(&next.columns)
                            .any(|c| matches!(c.tp, 7 | 10 | 11 | 12)))
                {
                    // MySQL can reparse generated expressions without the
                    // original NBE mode. Metadata SQL uses ordinary escaping.
                    if table.has_generated()? || next.has_generated()? {
                        mode &= !(1 << 20);
                    }
                    let restored = if matches!(kind, 7 | 61) {
                        let before: Value = serde_json::from_str(&table.fingerprint)?;
                        let after: Value = serde_json::from_str(&next.fingerprint)?;
                        match crate::sql_index::for_job(job["query"].as_str().unwrap(), &before, &after, mode) {
                            Ok(query) => query,
                            Err(error) => {
                                log::warn!("cannot restore anonymous source index name, retain metadata DDL: {error:#}");
                                None
                            }
                        }
                    } else {
                        None
                    };
                    if let Some(query) = restored {
                        query
                    } else {
                        table.alter_sql(&next, mode, &column_lineage(&job, table, &next)?)?
                    }
                } else {
                    job["query"].as_str().unwrap().into()
                };
                (next, query)
            }
        };
        Ok(Self {
            ts,
            job,
            target_job: None,
            table: next,
            query,
            sql_mode: mode,
            renamed_from,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn apply(
        mut self,
        down: &mut MySqlConnection,
        feed: &str,
        old: u64,
        before: &Table,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
        mut rows: Option<(&mut crate::pipeline::Pipeline, &Table)>,
    ) -> Result<Table> {
        let ddl_started = std::time::Instant::now();
        let ignored = control
            .event_filter
            .ddl(&before.db, &before.name, &self.job)?;
        self.table.delivery(
            ignored,
            ignored
                || before.filtered_data
                || control.event_filter.divergent(before)
                || control.event_filter.divergent(&self.table),
        )?;
        let native_kind = self.job["type"].as_u64().context("missing DDL type")?;
        let recovery_plan =
            crate::ddl_ts::Plan::tables(&[(before, &self.table, false)], native_kind);
        let historical = control
            .recovery
            .historical(&recovery_plan, self.ts, rows.is_none());
        let native_replay = control.recovery.replaying(&recovery_plan, self.ts);
        if historical {
            self.job["ticdc_rs_native_history"] = serde_json::json!(true);
        }
        let mq = control.mq.clone();
        let mut index_only = false;
        let mut native = None;
        ensure!(
            old == self.ts - 1,
            "DDL must follow a checkpoint at its barrier - 1"
        );
        if mq.is_none() {
            if self.job["type"] == 42 {
                return Err(Fatal("EXCHANGE SQL delivery requires both participating tables in the same filtered feed".into()).into());
            }
            let blocked = blocked_tables(&self.job, &[before])?;
            if !historical {
                crate::ddl_job::refresh(down, feed, self.ts, Some(&blocked), &[before], control)
                    .await?;
            }
            if !ignored && !historical {
                self.preflight(down).await?;
            }
            crate::worker::track_table(
                down,
                feed,
                self.table.target_db(),
                self.table.target_name(),
            )
            .await?;
            let json = self.job.to_string();
            let mut intent = Intent {
                feed,
                ts: self.ts,
                before,
                json: &json,
                rows: rows.take(),
                replay: false,
            };
            crate::sql_writer::transact(
                down,
                &mut intent,
                crate::sql_writer::Session {
                    child_hash: None,
                    feed,
                    checkpoint: old,
                    end: None,
                },
                control,
                pd,
            )
            .await?;
            let replay = intent.replay;

            if !ignored {
                let kind = self.job["type"].as_u64().context("missing DDL type")?;
                let mut plan = crate::ddl_ts::Plan::tables(&[(before, &self.table, false)], kind);
                if matches!(kind, 65 | 67) {
                    let version: String = sqlx::query_scalar("SELECT VERSION()")
                        .fetch_one(&mut *down)
                        .await?;
                    if !version.contains("TiDB") {
                        plan = Default::default();
                    }
                }
                native = crate::ddl_ts::pre(control, feed, self.ts, plan, replay).await?;
            }

            if native.as_ref().is_some_and(|n| n.completed) {
                if !historical {
                    crate::ddl_job::validate(down, feed, &self.table)
                        .await
                        .map_err(|e| validation_error("completed native table DDL", e))?;
                } else if !control.recovery.deferred(&self.table, self.ts) {
                    crate::ddl_job::validate(down, feed, &self.table).await?;
                }
                index_only = self.job["type"] == 7;
            } else if !ignored {
                control
                    .mysql_delay(
                        "ticdc-rs/sql/MySQLSinkExecDDLDelay",
                        pd,
                        feed,
                        old,
                    )
                    .await?;
                index_only = self
                    .execute_controlled(
                        down,
                        feed,
                        replay || native_replay || control.checkpoint_override,
                        control,
                        pd,
                    )
                    .await?;
            }
        }
        crate::ddl_ts::post(control, feed, self.ts, native).await?;
        let mut tx = down.begin().await?;
        let actual: u64 =
            sqlx::query_scalar("SELECT ts FROM tidb_cdc.checkpoints WHERE feed=? FOR UPDATE")
                .bind(feed)
                .fetch_one(&mut *tx)
                .await?;
        ensure!(
            actual == old,
            "another process advanced this feed during DDL"
        );
        if mq.is_none() && !historical && !index_only && !ignored && !self.table.filtered_data {
            crate::ddl_audit::live(&mut tx, before, &self.table, self.ts, feed, control, pd)
                .await?;
        }
        if let Some(mq) = &mq {
            if let Some((pipeline, jobs)) = rows.as_mut() {
                crate::delivery::stream_rows(&mut tx, &[before], jobs, pipeline, self.ts, control, pd)
                    .await?;
            }
            let mut names = vec![(self.table.db.clone(), self.table.name.clone())];
            if let Some(old) = &self.renamed_from {
                names.push(old.clone());
            }
            if !ignored {
                mq.ddl(
                    &names,
                    self.job["start_ts"].as_u64().unwrap_or(0),
                    self.ts,
                    self.job["type"].as_u64().context("missing DDL type")?,
                    &self.query,
                    &[&self.table],
                )
                .await?;
            } else {
                mq.observe_schema(&self.table, self.ts).await?;
            }
            let dropped_schema = (self.job["type"] == 2).then(|| {
                self.job["schema_name"].as_str().filter(|name| !name.is_empty())
                    .unwrap_or(&before.db)
            });
            let names = crate::mq::checkpoint::after_ddl(&[before], &[&self.table], dropped_schema);
            mq.resolved(self.ts, &names).await?;
        }
        sqlx::query("INSERT INTO tidb_cdc.schema_history VALUES (?,?,?)")
            .bind(feed)
            .bind(self.ts)
            .bind(&self.table.fingerprint)
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE tidb_cdc.checkpoints SET ts=?,schema_json=? WHERE feed=?")
            .bind(self.ts)
            .bind(&self.table.fingerprint)
            .bind(feed)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM tidb_cdc.pending_ddl WHERE feed=?")
            .bind(feed)
            .execute(&mut *tx)
            .await?;
        let completed = if !ignored {
            crate::synced_status::record_ddl(&mut tx, feed, self.ts).await?;
            true
        } else {
            false
        };
        tx.commit().await?;
        if completed {
            crate::ticdc_metrics::sink::record_ddl(control, feed, ddl_started.elapsed());
            control.synced_ts = control.synced_ts.max(self.ts);
            control
                .stats
                .last_synced_ts
                .fetch_max(self.ts, std::sync::atomic::Ordering::Relaxed);
        }
        log::info!(
            "ddl job={} checkpoint={} query={}",
            self.job["id"],
            self.ts,
            self.query
        );
        control.deferred_tables.remove(&before.qualified);
        if ignored {
            control.deferred_tables.insert(self.table.qualified.clone());
        }
        Ok(self.table)
    }
    /// The exact generated single-table rename converges on retry: either
    /// this statement succeeds, or the complete new schema and old absence
    /// must already be proven. Swaps, cross-schema and case-only renames keep
    /// their existing atomic witness path.
    pub(crate) fn single_rename(&self) -> bool {
        let Some((db, name)) = &self.renamed_from else {
            return false;
        };
        matches!(self.job["type"].as_u64(), Some(14 | 47))
            && self.table.present()
            && self.table.id > 0
            && db == self.table.target_db()
            && !name.eq_ignore_ascii_case(self.table.target_name())
            && self.query
                == format!(
                    "RENAME TABLE {}.{} TO {}",
                    quote(db),
                    quote(name),
                    self.table.target_qualified()
                )
    }

    pub async fn preflight(&self, down: &mut MySqlConnection) -> Result<()> {
        // TiDB KEY uses CRC32, unlike MySQL KEY. The same partition name can
        // contain different rows; replaying TRUNCATE would silently lose data.
        if self.job["type"] == 23 && self.job["binlog"]["TableInfo"]["partition"]["type"] == 4 {
            let version: String = sqlx::query_scalar("SELECT VERSION()")
                .fetch_one(&mut *down)
                .await?;
            if !version.contains("TiDB") {
                return Err(Fatal("KEY partition TRUNCATE requires TiDB downstream: MySQL uses a different partition hash".into()).into());
            }
        }
        Ok(())
    }
    pub async fn execute(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        replay: bool,
    ) -> Result<()> {
        crate::sql_timestamp::project(down, self)
            .await?
            .execute_sql(down, feed, replay)
            .await
    }

    async fn execute_sql(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        replay: bool,
    ) -> Result<()> {
        if crate::schema_ddl::is_object(&self.job) {
            if self.job["type"] == 21 {
                down.execute(
                    format!(
                        "CREATE DATABASE IF NOT EXISTS {}",
                        quote(self.table.target_db())
                    )
                    .as_str(),
                )
                .await?;
            }
            let previous_mode: String = sqlx::query_scalar("SELECT @@SESSION.sql_mode")
                .fetch_one(&mut *down)
                .await?;
            sqlx::query("SET SESSION sql_mode=?")
                .bind(sql_mode((self.sql_mode & !(3 << 23)) | (1 << 25)))
                .execute(&mut *down)
                .await?;
            let result = crate::sql_timestamp::execute(down, self, feed).await;
            sqlx::query("SET SESSION sql_mode=?")
                .bind(previous_mode)
                .execute(&mut *down)
                .await?;
            let result = result?;
            let ignored = if let Err(error) = result {
                let code = ignorable(&error, false);
                if code.is_none() {
                    let error = anyhow::Error::from(error);
                    if retryable(&error) {
                        return Err(error);
                    }
                    return Err(
                        Fatal(format!("schema DDL failed: {error}; query={}", self.query)).into(),
                    );
                }
                code
            } else {
                None
            };
            self.validate_result(down)
                .await
                .map_err(|e| validation_error("schema DDL result", e))?;
            self.executed(ignored);
            return Ok(());
        }
        ensure!(
            self.job["type"] != 42,
            "EXCHANGE requires a durable physical identity witness"
        );
        self.preflight(down).await?;
        if matches!(self.job["type"].as_u64(), Some(65 | 67)) {
            let version: String = sqlx::query_scalar("SELECT VERSION()")
                .fetch_one(&mut *down)
                .await?;
            if !version.contains("TiDB") {
                // Native TTL alterations are TiDBOnly events. MySQL ignores
                // TTL comments in CREATE and must not receive an empty ALTER.
                return validate(down, &self.table).await;
            }
        }
        if matches!(self.job["type"].as_u64(), Some(3 | 14 | 21 | 25 | 47 | 60)) {
            down.execute(
                format!(
                    "CREATE DATABASE IF NOT EXISTS {}",
                    quote(self.table.target_db())
                )
                .as_str(),
            )
            .await?;
        }
        down.execute(format!("USE {}", quote(self.table.target_db())).as_str())
            .await?;
        let previous_mode: String = sqlx::query_scalar("SELECT @@SESSION.sql_mode")
            .fetch_one(&mut *down)
            .await?;
        // Structural partition DDL is not safely repeatable (ADD/DROP/REORGANIZE).
        // A durable intent plus the complete resulting definition proves it ran.
        // TRUNCATE must execute again: identical bounds do not prove empty data.
        let already_applied = replay
            && matches!(
                self.job["type"].as_u64(),
                Some(9 | 10 | 19 | 20 | 25 | 64 | 71 | 72)
            )
            && validate(down, &self.table).await.is_ok();
        sqlx::query("SET SESSION sql_mode=?")
            .bind(sql_mode((self.sql_mode & !(3 << 23)) | (1 << 25)))
            .execute(&mut *down)
            .await?;
        let query = &self.query;
        let mut ignored = None;
        let result = if already_applied {
            Ok(())
        } else {
            crate::sql_timestamp::execute(down, self, feed)
                .await?
                .map(|_| ())
        };
        sqlx::query("SET SESSION sql_mode=?")
            .bind(previous_mode)
            .execute(&mut *down)
            .await?;
        if let Err(error) = result {
            // DatabaseError::code() is the SQLSTATE, not MySQL's errno.
            let code = error
                .as_database_error()
                .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
                .map(|e| e.number());
            // A different feed can already have delivered this source DDL.
            // Native ignorable errors still require the resulting schema below.
            if ignorable(&error, replay).is_none() {
                let error = anyhow::Error::from(error);
                if !retryable(&error) {
                    return Err(Fatal(format!("DDL failed: {error}; query={query}")).into());
                }
                return Err(error);
            }
            ignored = code;
        }
        validate(down, &self.table)
            .await
            .map_err(|e| validation_error("DDL result does not match source schema", e))?;
        if let Some((db, name)) = &self.renamed_from {
            ensure!(
                table_engine(down, db, name).await?.is_none(),
                "old table still exists after RENAME"
            );
        }
        if !already_applied {
            self.executed(ignored);
        }
        Ok(())
    }

    pub(crate) async fn validate_result(&self, down: &mut MySqlConnection) -> Result<()> {
        if crate::schema_ddl::is_object(&self.job) {
            crate::schema_ddl::validate(down, self.target_job.as_ref().unwrap_or(&self.job)).await
        } else {
            validate(down, &self.table).await
        }
    }

    pub(crate) fn executed(&self, ignored: Option<u16>) {
        let source = if self.job["type"] == 60 {
            // One fast-create job contains many statements; logging its full
            // source batch for each member would grow quadratically.
            self.query.clone()
        } else {
            source_query(&self.job)
                .unwrap_or_else(|_| self.job["query"].as_str().unwrap_or("").to_owned())
        };
        if let Some(code) = ignored {
            log::info!("Execute DDL failed, but error can be ignored commitTs={} query={} sourceQuery={} mysql_errno={code}",self.ts,self.query,source);
        } else {
            log::info!(
                "Execute DDL succeeded commitTs={} query={} sourceQuery={}",
                self.ts,
                self.query,
                source
            );
        }
    }

    /// Returns true for TiDB add-index, which changes no user row values and
    /// may finish in the background. Its full schema is checked on completion.
    pub(crate) async fn execute_controlled(
        &self,
        down: &mut MySqlConnection,
        feed: &str,
        replay: bool,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<bool> {
        if control.downstream.is_empty() {
            let ddl = crate::sql_timestamp::project(down, self).await?;
            if matches!(ddl.job["type"].as_u64(), Some(3 | 14 | 21 | 25 | 47 | 60)) {
                if let Some(database) = crate::schema_ddl::bootstrap_names_query(
                    down,
                    pd.clone(),
                    ddl.ts,
                    &ddl.table.db,
                    ddl.table.target_db(),
                )
                .await?
                {
                    down.execute(database.as_str()).await?;
                }
            }
            ddl.execute_sql(down, feed, replay).await?;
            return Ok(false);
        }
        use sha2::Digest;
        let pool = control.control_pool().await?;
        let role = format!(
            "{feed}/ddl/{}/{:x}",
            self.ts,
            sha2::Sha256::digest(self.query.as_bytes())
        );
        let mut connection =
            crate::sql_control::Session::open(pool, control.authority.as_ref(), feed, role).await?;
        let result = crate::sql_timestamp::project(&mut connection, self)
            .await?
            .execute_controlled_sql(&mut connection, feed, replay, control, pd)
            .await;
        if result.is_ok() {
            connection.finish().await?;
        }
        result
    }

    async fn execute_controlled_sql(
        &self,
        down: &mut crate::sql_control::Session,
        feed: &str,
        replay: bool,
        control: &mut crate::worker::Control,
        pd: &mut crate::source::Pd,
    ) -> Result<bool> {
        let database = if matches!(self.job["type"].as_u64(), Some(3 | 14 | 21 | 25 | 47 | 60)) {
            crate::schema_ddl::bootstrap_names_query(
                down,
                pd.clone(),
                self.ts,
                &self.table.db,
                self.table.target_db(),
            )
            .await?
        } else {
            None
        };
        if !control.downstream.is_empty() {
            let version: String = sqlx::query_scalar("SELECT VERSION()")
                .fetch_one(&mut **down)
                .await?;
            if version.contains("TiDB") {
                self.preflight(down).await?;
                let tracked: u64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS UNSIGNED) FROM tidb_cdc.ddl_jobs WHERE feed=? AND ts=?")
                    .bind(feed).bind(self.ts).fetch_one(&mut **down).await?;
                // An intent written by an older binary has no target job
                // identity. Preserve its existing structural replay proof.
                if replay
                    && tracked == 0
                    && matches!(
                        self.job["type"].as_u64(),
                        Some(7 | 9 | 10 | 19 | 20 | 25 | 61 | 64 | 71 | 72)
                    )
                    && validate(down, &self.table).await.is_ok()
                {
                    return Ok(self.job["type"] == 7);
                }
                crate::ddl_job::execute(self, down, feed, replay, control, pd, database.as_deref())
                    .await?;
                let result = if crate::schema_ddl::is_object(&self.job) {
                    self.validate_result(down).await
                } else {
                    crate::ddl_job::validate(down, feed, &self.table).await
                };
                result
                    .map_err(|e| validation_error("DDL result does not match source schema", e))?;
                if let Some((db, name)) = &self.renamed_from {
                    ensure!(
                        table_engine(down, db, name).await?.is_none(),
                        "old table still exists after RENAME"
                    );
                }
                return Ok(self.job["type"] == 7);
            }
        }
        down.release_gate().await?;
        if let Some(database) = database {
            if let Some(authority) = &control.authority {
                authority.check().await?;
            }
            down.execute(database.as_str()).await?;
        }
        self.execute_sql(down, feed, replay).await?;
        Ok(false)
    }
}
#[cfg(test)]
include!("inline_tests.rs");


/// Validate the result of a replay before acknowledging a DDL. The target is
/// exclusively owned by this feed; schema drift is an error, not a retry hint.
pub async fn validate(down: &mut MySqlConnection, table: &Table) -> Result<()> {
    validate_indexes(down, table, &std::collections::HashSet::new()).await
}

pub(crate) async fn validate_indexes(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &std::collections::HashSet<String>,
) -> Result<()> {
    validate_indexes_with_jobs(down, table, ignored, false)
        .await
        .1
}

pub(crate) type ActiveIndexJobs = Vec<(u64, u64, String)>;

#[derive(Default)]
pub(crate) struct IndexObservation {
    pub(crate) version: Option<String>,
    pub(crate) active_jobs: Option<ActiveIndexJobs>,
}

#[cfg(test)]
include!("inline_tests_2.rs");

pub(crate) async fn validate_indexes_with_jobs(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &std::collections::HashSet<String>,
    with_jobs: bool,
) -> (IndexObservation, Result<()>) {
    if !table.present() {
        let result = table_engine(down, table.target_db(), table.target_name())
            .await
            .and_then(|engine| {
                ensure!(
                    engine.is_none(),
                    "dropped/waiting table still exists downstream"
                );
                Ok(())
            });
        return (IndexObservation::default(), result);
    }
    let (version, metadata, active_jobs) =
        match validation_snapshot::read(down, table, with_jobs).await {
            Ok(snapshot) => snapshot,
            Err(error) => return (IndexObservation::default(), Err(error)),
        };
    let result = validate_snapshot(down, table, ignored, metadata, &version).await;
    (
        IndexObservation {
            version: Some(version),
            active_jobs,
        },
        result,
    )
}

async fn validate_snapshot(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &std::collections::HashSet<String>,
    metadata: validation_snapshot::Metadata,
    version: &str,
) -> Result<()> {
    let engine = metadata.engine;
    ensure!(
        engine.is_some_and(|v| v.eq_ignore_ascii_case("innodb")),
        "target must be an InnoDB table"
    );
    let actual = metadata.partitions;
    let actual = actual
        .into_iter()
        .map(|(name, method, expr, bounds)| {
            (
                name,
                method,
                crate::expression::canonical(&expr),
                crate::expression::canonical(&bounds),
            )
        })
        .collect::<Vec<_>>();
    let expected = table
        .partition
        .as_ref()
        .map(|p| p.signature())
        .unwrap_or_default();
    ensure!(
        actual == expected,
        "partition definition mismatch: expected {expected:?}, actual {actual:?}"
    );
    let rows = metadata.columns;
    ensure!(rows.len() == table.columns.len(), "column count mismatch");
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let has_expression_indexes = schema["cols"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|c| c["hidden"] == true);
    let has_secondary_indexes = schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|i| i["is_primary"] != true);
    let show_create = if table.columns.iter().any(|c| c.generated())
        || has_expression_indexes
        || has_secondary_indexes
        || schema.get("ttl_info").is_some() && version.contains("TiDB")
    {
        let row = sqlx::query(&format!("SHOW CREATE TABLE {}", table.target_qualified()))
            // TiDB retains the prepared statement's table ID across RENAME.
            // Reprepare metadata reads after a later DROP/recreate of the name.
            .persistent(false)
            .fetch_one(&mut *down)
            .await?;
        row.try_get::<String, _>(1)?
    } else {
        String::new()
    };
    let generated = if table.columns.iter().any(|c| c.generated()) {
        crate::expression::generated_columns(&show_create)?
    } else {
        std::collections::HashMap::new()
    };
    let index_expressions = if has_expression_indexes {
        crate::expression::index_expressions(&show_create)?
    } else {
        std::collections::HashMap::new()
    };
    let char_casts = schema["cols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            c["generated_expr_string"]
                .as_str()
                .filter(|s| !s.is_empty())
        })
        .try_fold(false, |found, sql| -> Result<bool> {
            Ok(found || crate::expression::has_char_cast(sql)?)
        })?;
    let target_tidb = char_casts && version.contains("TiDB");
    // Unlike INFORMATION_SCHEMA.COLUMNS, SHOW EXTENDED includes the actual
    // functional-index columns. Their persisted collation can differ from the
    // server/session default used to display or evaluate the same SQL text.
    let mut hidden_collations = std::collections::HashMap::new();
    if char_casts && has_expression_indexes {
        for row in sqlx::query(&format!(
            "SHOW EXTENDED FULL COLUMNS FROM {}",
            table.target_qualified()
        ))
        .fetch_all(&mut *down)
        .await?
        {
            let name: String = row.try_get("Field")?;
            if table
                .columns
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(&name))
            {
                continue;
            }
            if let Some(collation) = row.try_get::<Option<String>, _>("Collation")? {
                hidden_collations.insert(
                    name.to_ascii_lowercase(),
                    crate::expression::collation_name(&collation),
                );
            }
        }
    }
    let vector_fallback =
        table.columns.iter().any(|c| c.tp == 225) && crate::vector::fallback(down).await?;
    for (i, (row, col)) in rows.iter().zip(&table.columns).enumerate() {
        let projected_vector = vector_fallback && col.tp == 225;
        let extra = &row.extra;
        let actual_generated =
            extra.contains("VIRTUAL GENERATED") || extra.contains("STORED GENERATED");
        ensure!(
            actual_generated == (col.generated() && !projected_vector),
            "generated column kind mismatch for {}",
            col.name
        );
        if col.generated() && !projected_vector {
            let (expr, stored) = generated
                .get(&col.name.to_ascii_lowercase())
                .context("missing target generated expression")?;
            ensure!(
                *stored != col.virtual_generated(),
                "generated column storage mismatch for {}",
                col.name
            );
            let rendered = crate::expression::parse(&crate::expression::render_generated(
                col.generated_expr(),
                0,
            )?)?;
            ensure!(
                *expr == rendered
                    || target_tidb && *expr == crate::expression::parse(col.generated_expr())?,
                "generated expression mismatch for {}",
                col.name
            );
        }
        ensure!(
            row.name == col.name
                && row.data_type
                    == if projected_vector {
                        "longtext"
                    } else {
                        col.kind()
                    },
            "column name/type mismatch for {}",
            col.name
        );
        ensure!(
            (row.nullable == "YES") == (projected_vector || col.flag & 1 == 0),
            "nullability mismatch for {}",
            col.name
        );
        if matches!(col.tp, 1 | 2 | 3 | 8 | 9 | 4 | 5 | 246) {
            ensure!(
                row.column_type.contains("unsigned") == (col.flag & 32 != 0),
                "signedness mismatch for {}",
                col.name
            );
        }
        if col.tp == 246 {
            let (precision, scale) = col.decimal_spec()?;
            ensure!(
                row.precision == Some(precision) && row.scale == Some(scale),
                "decimal precision/scale mismatch for {}",
                col.name
            );
        }
        if matches!(col.tp, 7 | 11 | 12) {
            ensure!(
                row.fsp == Some(u64::from(col.fsp()?)),
                "temporal precision mismatch for {}",
                col.name
            );
        }
        if col.tp == 225 && !projected_vector {
            let expected = col.canal_type(true)?;
            ensure!(
                row.column_type == expected,
                "VECTOR dimension mismatch for {}",
                col.name
            );
        }
        if let Some(length) = col.length().filter(|_| !matches!(col.tp, 16 | 225)) {
            ensure!(
                row.char_length == Some(length),
                "length mismatch for {}",
                col.name
            );
        }
        if table.keys.iter().any(|(key, _)| *key == i)
            || (table.keyless() && !col.generated())
            || col.generated() && crate::expression::has_char_cast(col.generated_expr())?
        {
            if let Some((charset, collation)) = col.collation() {
                let actual = (&row.charset, &row.collation);
                ensure!(
                    actual.0.as_deref().map(crate::expression::charset_name)
                        == Some(crate::expression::charset_name(charset))
                        && actual.1.as_deref().map(crate::expression::collation_name)
                            == Some(crate::expression::collation_name(collation)),
                    "{} key collation mismatch for {}",
                    if table.keyless() {
                        "row preimage"
                    } else if table.primary {
                        "primary"
                    } else {
                        "unique"
                    },
                    col.name
                );
            }
        }
    }
    let mut expected = table
        .keys
        .iter()
        .filter(|_| table.primary)
        .enumerate()
        .map(|(position, (i, length))| {
            (
                "PRIMARY".to_string(),
                0u64,
                position as u64 + 1,
                Some(table.columns[*i].name.clone()),
                *length,
                None,
            )
        })
        .collect::<Vec<_>>();
    let mut equivalent_index_expressions = std::collections::HashMap::new();
    for index in schema["index_info"].as_array().into_iter().flatten() {
        if index["is_primary"] == true {
            continue;
        }
        if index["idx_name"]["O"]
            .as_str()
            .is_some_and(|n| ignored.contains(&n.to_ascii_lowercase()))
        {
            continue;
        }
        for (position, col) in index["idx_cols"]
            .as_array()
            .context("missing index columns")?
            .iter()
            .enumerate()
        {
            let raw = crate::codec::index_column(&schema, col)?;
            let expression = (raw["hidden"] == true)
                .then(|| crate::expression::parse(&crate::expression::render_index(raw, 0)?))
                .transpose()?;
            if let Some(rendered) = &expression {
                let original = raw["generated_expr_string"]
                    .as_str()
                    .context("missing index expression")?;
                if crate::expression::has_char_cast(original)? {
                    let name = index["idx_name"]["O"]
                        .as_str()
                        .context("missing index name")?;
                    if raw["type"]["Charset"] != "binary" {
                        let mysql_prefix =
                            format!("!hidden!{}!{position}!", name.to_ascii_lowercase());
                        let tidb_name = format!("_v$_{}_{position}", name.to_ascii_lowercase());
                        let candidates = hidden_collations
                            .iter()
                            .filter(|(name, _)| {
                                **name == tidb_name
                                    || name
                                        .strip_prefix(&mysql_prefix)
                                        .is_some_and(|suffix| suffix.parse::<u64>().is_ok())
                            })
                            .collect::<Vec<_>>();
                        ensure!(
                            candidates.len() == 1,
                            "missing or ambiguous target expression column for {name}"
                        );
                        ensure!(
                            *candidates[0].1
                                == crate::expression::collation_name(
                                    raw["type"]["Collate"]
                                        .as_str()
                                        .context("missing expression collation")?
                                ),
                            "index collation mismatch for {name}"
                        );
                    }
                    let original = crate::expression::parse(original)?;
                    if target_tidb
                        || original
                            == crate::expression::parse(&crate::expression::render_generated(
                                raw["generated_expr_string"].as_str().unwrap(),
                                0,
                            )?)?
                    {
                        equivalent_index_expressions.insert(
                            (name.to_ascii_lowercase(), position as u64 + 1),
                            (original, rendered.clone()),
                        );
                    }
                }
            }
            expected.push((
                index["idx_name"]["O"]
                    .as_str()
                    .context("missing index name")?
                    .into(),
                u64::from(index["is_unique"] != true),
                position as u64 + 1,
                if expression.is_some() {
                    None
                } else {
                    Some(
                        col["name"]["O"]
                            .as_str()
                            .context("missing index column name")?
                            .into(),
                    )
                },
                col["length"].as_i64().filter(|v| *v > 0).map(|v| v as u64),
                expression,
            ));
        }
    }
    let rows = metadata.indexes;
    let mut actual = Vec::new();
    let mut visibility = Vec::new();
    for (name, non_unique, position, mut column, sub_part, expression_field, visible) in rows {
        let lowercase = name.to_ascii_lowercase();
        if ignored.contains(&lowercase) {
            continue;
        }
        if lowercase != "primary" {
            visibility.push((lowercase, visible));
        }
        let expression = if expression_field.is_some() {
            let expression = index_expressions
                .get(&(name.to_ascii_lowercase(), position))
                .context("missing target index expression")?
                .clone();
            Some(
                if let Some((_, rendered)) = equivalent_index_expressions
                    .get(&(name.to_ascii_lowercase(), position))
                    .filter(|(original, _)| *original == expression)
                {
                    rendered.clone()
                } else {
                    expression
                },
            )
        } else {
            None
        };
        if expression.is_some() {
            // TiDB v8.5.8 returns the display string "NULL" here, while
            // MySQL returns SQL NULL for a functional key part.
            ensure!(
                column.as_deref().is_none_or(|s| s == "NULL"),
                "expression index has a named target column"
            );
            column = None;
        }
        actual.push((name, non_unique, position, column, sub_part, expression));
    }
    expected.sort_by(|a, b| (&a.0, a.2).cmp(&(&b.0, b.2)));
    actual.sort_by(|a, b| (&a.0, a.2).cmp(&(&b.0, b.2)));
    ensure!(actual == expected, "index definition mismatch");
    validate_index_visibility(
        &schema,
        ignored,
        visibility,
        metadata.index_visibility_available,
    )?;
    let expected_predicates = schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|i| {
            let name = i["idx_name"]["O"].as_str()?;
            if ignored.contains(&name.to_ascii_lowercase()) {
                return None;
            }
            i["partial_condition_expr_string"]
                .as_str()
                .filter(|p| !p.is_empty())
                .map(|p| crate::expression::parse(p).map(|p| (name.to_ascii_lowercase(), p)))
        })
        .collect::<Result<std::collections::HashMap<_, _>>>()?;
    let mut actual_predicates = if show_create.is_empty() {
        std::collections::HashMap::new()
    } else {
        crate::expression::index_predicates(&show_create)?
    };
    actual_predicates.retain(|name, _| !ignored.contains(name));
    ensure!(
        actual_predicates == expected_predicates,
        "index predicate mismatch: expected {expected_predicates:?}, actual {actual_predicates:?}"
    );
    crate::codec::global_index::validate(down, table, ignored, version).await?;
    crate::foreign_key::validate(table, &schema, metadata.foreign_keys)?;
    if schema.get("ttl_info").is_some() {
        crate::ttl::validate(&schema, version, &show_create)?;
    }
    Ok(())
}

fn validate_index_visibility(
    schema: &Value,
    ignored: &std::collections::HashSet<String>,
    rows: Vec<(String, Option<String>)>,
    available: bool,
) -> Result<()> {
    let expected = schema["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["is_primary"] != true)
        .filter_map(|i| {
            i["idx_name"]["O"]
                .as_str()
                .map(|n| (n.to_ascii_lowercase(), i["is_invisible"] != true))
        })
        .filter(|(n, _)| !ignored.contains(n))
        .collect::<std::collections::BTreeMap<_, _>>();
    if expected.is_empty() {
        return Ok(());
    }
    if !available {
        ensure!(
            expected.values().all(|v| *v),
            "target does not support invisible indexes"
        );
        return Ok(());
    }
    let mut actual = std::collections::BTreeMap::new();
    for (name, value) in rows {
        let visible = match value.as_deref() {
            Some("YES") => true,
            Some("NO") => false,
            _ => anyhow::bail!("invalid index visibility"),
        };
        if let Some(previous) = actual.insert(name, visible) {
            ensure!(previous == visible, "inconsistent index visibility");
        }
    }
    ensure!(
        actual == expected,
        "index visibility mismatch: expected {expected:?}, actual {actual:?}"
    );
    Ok(())
}

pub(crate) async fn table_engine(
    down: &mut MySqlConnection,
    db: &str,
    name: &str,
) -> Result<Option<String>> {
    // TiDB extracts plain equality predicates to restrict the virtual table
    // scan. Retain the binary residuals for exact identifier matching.
    Ok(sqlx::query_scalar("SELECT COALESCE(CAST(ENGINE AS CHAR),'VIEW') FROM information_schema.tables WHERE table_schema=? AND table_name=? AND BINARY table_schema=? AND BINARY table_name=?")
        .bind(db).bind(name).bind(db).bind(name).fetch_optional(down).await?)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod pinned_go_error_tests;

#[cfg(test)]
mod pinned_event_metadata_tests;

#[cfg(test)]
mod pinned_go_sql_tests;
