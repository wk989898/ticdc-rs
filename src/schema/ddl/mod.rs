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
mod delivery_filter;
pub(crate) mod schema_store_options;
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
            crate::delivery::stream_rows(tx, &[self.before], jobs, pipeline, self.ts, control, pd)
                .await?;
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

pub(crate) fn read_job_with_schema_store(
    row: &Row,
    jobs: &Table,
    options: &schema_store_options::Spec,
) -> Result<Option<Value>> {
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
                            && sub.iter().all(|s| {
                                s["type"]
                                    .as_u64()
                                    .is_some_and(|kind| supported(kind) || kind == 32)
                            })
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
                        match crate::sql_index::for_job(
                            job["query"].as_str().unwrap(),
                            &before,
                            &after,
                            mode,
                        ) {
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
        let ignored = self.filter_delivery(before, &control.event_filter)?;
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
                    .mysql_delay("ticdc-rs/sql/MySQLSinkExecDDLDelay", pd, feed, old)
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
                crate::delivery::stream_rows(
                    &mut tx,
                    &[before],
                    jobs,
                    pipeline,
                    self.ts,
                    control,
                    pd,
                )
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
                self.job["schema_name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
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
        let ddl = crate::sql_timestamp::project(down, self).await?;
        ddl.execute_sql(down, &crate::worker::ddl_sql(feed, &ddl.query), replay)
            .await
    }

    async fn execute_sql(
        &self,
        down: &mut MySqlConnection,
        statement: &str,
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
            let result = crate::sql_timestamp::execute(down, self, statement).await;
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
            crate::sql_timestamp::execute(down, self, statement)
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
        let async_uri = (self.job["type"] == 7 && !control.downstream.is_empty())
            .then(|| crate::sql_timeout::async_ddl_uri(&control.downstream))
            .transpose()?;
        if control.downstream.is_empty() || control.native_sql() {
            if let Some(owner) = &control.authority {
                owner.check().await?;
            }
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
            if control.native_sql()
                && matches!(ddl.job["type"].as_u64(), Some(7 | 12 | 61))
                && feed.contains(":managed:")
                && crate::sql_batch::tidb(down, control).await
            {
                let statement = crate::ddl_job::native::statement(feed, ddl.ts, &ddl.query);
                if replay
                    && crate::ddl_job::native::reconcile(down, feed, &ddl, &statement, control, pd)
                        .await?
                {
                    return Ok(false);
                }
                if let Some(uri) = async_uri {
                    let mut submit = crate::sql_sink::connect(&uri).await?;
                    ddl.execute_sql(&mut submit, &statement, replay).await?;
                } else {
                    ddl.execute_sql(down, &statement, replay).await?;
                }
                log::info!("DDL replicate success feed={feed} source_ts={}", ddl.ts);
            } else {
                ddl.execute_sql(down, &crate::worker::ddl_sql(feed, &ddl.query), replay)
                    .await?;
            }
            return Ok(false);
        }
        use sha2::Digest;
        let pool = match async_uri {
            Some(uri) => crate::sql_control::open(&uri).await?,
            None => control.control_pool().await?,
        };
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
        self.execute_sql(down, &crate::worker::ddl_sql(feed, &self.query), replay)
            .await?;
        Ok(false)
    }
}

#[cfg(test)]
impl Ddl {
    pub fn parse(row: &Row, jobs: &Table, table: &Table) -> Result<Option<Self>> {
        let Some(job) = read_job(row, jobs)? else {
            return Ok(None);
        };
        Self::parse_job(job, row.commit_ts, table)
    }
}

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
pub(crate) async fn validate_indexes_with_version(
    down: &mut MySqlConnection,
    table: &Table,
    ignored: &std::collections::HashSet<String>,
) -> (Option<String>, Result<()>) {
    let (observed, result) = validate_indexes_with_jobs(down, table, ignored, false).await;
    (observed.version, result)
}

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
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    let columns = delivery_filter::validation_columns(table, &schema, &rows)?;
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
    for (row, (i, col)) in rows.iter().zip(columns) {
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
            crate::codec::index_predicate(i)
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
        .collect::<crate::compat::collections::BTreeMap<_, _>>();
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
    let mut actual = crate::compat::collections::BTreeMap::new();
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
mod snapshot_test {
    use super::*;
    use serde_json::json;

    fn base(fixture: &Value) -> Value {
        let mut schema = fixture["tables"][0].clone();
        let mut text = schema["cols"][0].clone();
        text["id"] = json!(2);
        text["offset"] = json!(1);
        text["name"] = json!({"O":"txt","L":"txt"});
        text["type"]["Tp"] = json!(15);
        text["type"]["Flag"] = json!(0);
        text["type"]["Flen"] = json!(20);
        text["type"]["Charset"] = json!("utf8mb4");
        text["type"]["Collate"] = json!("utf8mb4_bin");
        schema["cols"].as_array_mut().unwrap().push(text);
        schema["max_col_id"] = json!(2);
        schema
    }

    #[tokio::test]
    #[ignore = "requires disposable real SNAPSHOT_VALIDATION_TEST_TARGET"]
    async fn fresh_snapshot_preserves_schema_checks_and_reports_validation_budget() -> Result<()> {
        let target = std::env::var("SNAPSHOT_VALIDATION_TEST_TARGET")?;
        let mut down = crate::sql_sink::connect(&target).await?;
        crate::configure_session(&mut down).await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut down)
            .await?;
        let tidb = version.contains("TiDB");
        let db = format!("snapshot_é_{}", uuid::Uuid::new_v4().simple());
        down.execute(format!("CREATE DATABASE {}", quote(&db)).as_str())
            .await?;
        down.execute(format!("CREATE TABLE {}.parent(id INT PRIMARY KEY)", quote(&db)).as_str())
            .await?;
        down.execute(format!("INSERT INTO {}.parent VALUES(7)", quote(&db)).as_str())
            .await?;
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/preflight-catalog.json"
        ))?;
        let mut weak = base(&fixture);
        weak["pk_is_handle"] = json!(false);
        weak["cols"][0]["type"]["Flag"] = json!(0);
        let mut indexed = base(&fixture);
        indexed["index_info"] = json!([{"id":1,"idx_name":{"O":"idx_txt","L":"idx_txt"},"idx_cols":[{"name":{"O":"txt","L":"txt"},"offset":1,"length":-1},{"name":{"O":"id","L":"id"},"offset":0,"length":-1}],"state":5,"tp":1,"is_unique":false,"is_primary":false,"is_invisible":false}]);
        indexed["max_idx_id"] = json!(1);
        let mut invisible = indexed.clone();
        invisible["index_info"][0]["is_invisible"] = json!(true);
        let mut foreign = base(&fixture);
        foreign["fk_info"] = json!([{"id":1,"state":5,"fk_name":{"O":"fk_parent","L":"fk_parent"},"cols":[{"O":"id","L":"id"}],"ref_cols":[{"O":"id","L":"id"}],"ref_schema":{"O":db,"L":db},"ref_table":{"O":"parent","L":"parent"},"on_delete":2,"on_update":1}]);
        let mut ttl = base(&fixture);
        ttl["cols"][1]["name"] = json!({"O":"created","L":"created"});
        ttl["cols"][1]["type"]["Tp"] = json!(12);
        ttl["cols"][1]["type"]["Flen"] = json!(19);
        ttl["cols"][1]["type"]["Decimal"] = json!(0);
        ttl["cols"][1]["type"]["Charset"] = json!("binary");
        ttl["cols"][1]["type"]["Collate"] = json!("binary");
        // TiDB 6.5 has TTL expressions and enable flags, but predates the job
        // interval option. Keep all five shapes and all drift checks on that target.
        let ttl_job_interval = if version.contains("TiDB-v6.5.") {
            ""
        } else {
            "1h"
        };
        ttl["ttl_info"] = json!({"column":{"O":"created","L":"created"},"interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":ttl_job_interval});
        let part = fixture["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"]["O"] == "part")
            .unwrap()
            .clone();
        let mut tables = Vec::new();
        for (name, schema, force, values) in [
            ("weak", weak.clone(), true, "7,'row'"),
            ("indexed", indexed, false, "7,'row'"),
            ("foreign_child", foreign, false, "7,'row'"),
            ("ttl", ttl, false, "7,'2026-01-01 12:00:00'"),
            ("partitioned", part, false, "7"),
        ] {
            let table = Table::from_value_mode(&schema, &db, name, force)?;
            down.execute(table.create_sql(0)?.as_str()).await?;
            down.execute(
                format!("INSERT INTO {} VALUES({values})", table.target_qualified()).as_str(),
            )
            .await?;
            validate(&mut down, &table)
                .await
                .with_context(|| format!("valid {name} schema rejected"))?;
            tables.push((name.to_owned(), table));
        }
        let weak_table = &tables[0].1;
        let mut drift = weak.clone();
        drift["cols"][1]["type"]["Collate"] = json!("utf8mb4_general_ci");
        let different_collation = Table::from_value_mode(&drift, &db, "weak", true)?;
        ensure!(
            validate(&mut down, &different_collation)
                .await
                .unwrap_err()
                .to_string()
                .contains("collation mismatch"),
            "keyless collation drift admitted"
        );
        drift = weak;
        drift["cols"][0]["type"]["Flag"] = json!(32);
        let different_signedness = Table::from_value_mode(&drift, &db, "weak", true)?;
        ensure!(
            validate(&mut down, &different_signedness)
                .await
                .unwrap_err()
                .to_string()
                .contains("signedness mismatch"),
            "signedness drift admitted"
        );
        let indexed_table = &tables[1].1;
        let visibility_sql = |keyword| {
            format!(
                "ALTER TABLE {} ALTER INDEX idx_txt {keyword}",
                indexed_table.target_qualified()
            )
        };
        down.execute(visibility_sql("INVISIBLE").as_str()).await?;
        let (read_version, drift) =
            validate_indexes_with_version(&mut down, indexed_table, &Default::default()).await;
        ensure!(
            drift
                .unwrap_err()
                .to_string()
                .contains("index visibility mismatch")
                && read_version.as_deref() == Some(version.as_str()),
            "visibility drift or its connection version was lost"
        );
        let invisible_table = Table::from_value(&invisible, &db, "indexed")?;
        validate(&mut down, &invisible_table).await?;
        validate_indexes(
            &mut down,
            indexed_table,
            &std::collections::HashSet::from(["idx_txt".into()]),
        )
        .await?;
        down.execute(visibility_sql("VISIBLE").as_str()).await?;
        validate(&mut down, indexed_table).await?;
        let bundle_jobs = version.contains("TiDB-v8.5.8");
        let (observation, validation) =
            validate_indexes_with_jobs(&mut down, indexed_table, &Default::default(), bundle_jobs)
                .await;
        validation?;
        ensure!(
            observation.version.as_deref() == Some(version.as_str())
                && observation.active_jobs == bundle_jobs.then(Vec::new),
            "snapshot reported unexpected background index jobs"
        );
        crate::worker::metadata(&mut down).await?;
        crate::ddl_job::validate(&mut down, &db, indexed_table).await?;
        down.execute(
            format!(
                "ALTER TABLE {} ADD COLUMN extra INT",
                indexed_table.target_qualified()
            )
            .as_str(),
        )
        .await?;
        ensure!(
            validate(&mut down, indexed_table)
                .await
                .unwrap_err()
                .to_string()
                .contains("column count mismatch"),
            "extra column admitted"
        );
        down.execute(
            format!(
                "ALTER TABLE {} DROP COLUMN extra",
                indexed_table.target_qualified()
            )
            .as_str(),
        )
        .await?;
        let foreign_table = &tables[2].1;
        down.execute(
            format!(
                "ALTER TABLE {} DROP FOREIGN KEY fk_parent",
                foreign_table.target_qualified()
            )
            .as_str(),
        )
        .await?;
        ensure!(
            validate(&mut down, foreign_table)
                .await
                .unwrap_err()
                .to_string()
                .contains("foreign-key definition mismatch"),
            "missing foreign key admitted"
        );
        // Restore the complete expected table, including supporting indexes,
        // after the negative FK mutation rather than assume ALTER ADD is identical.
        down.execute(format!("DROP TABLE {}", foreign_table.target_qualified()).as_str())
            .await?;
        down.execute(foreign_table.create_sql(0)?.as_str()).await?;
        down.execute(
            format!(
                "INSERT INTO {} VALUES(7,'row')",
                foreign_table.target_qualified()
            )
            .as_str(),
        )
        .await?;
        if tidb {
            let ttl_table = &tables[3].1;
            down.execute(
                format!(
                    "ALTER TABLE {} /*T![ttl] REMOVE TTL */",
                    ttl_table.target_qualified()
                )
                .as_str(),
            )
            .await?;
            ensure!(
                validate(&mut down, ttl_table)
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("TTL definition mismatch"),
                "missing TTL admitted"
            );
            let source: Value = serde_json::from_str(&ttl_table.fingerprint)?;
            down.execute(
                format!(
                    "ALTER TABLE {} {}",
                    ttl_table.target_qualified(),
                    crate::ttl::options(&source, 0)?
                )
                .as_str(),
            )
            .await?;
        }
        // The same physical SQL connection must observe a missing and recreated
        // table, including invalidated SHOW plans, rather than retain old facts.
        down.execute(format!("DROP TABLE {}", indexed_table.target_qualified()).as_str())
            .await?;
        ensure!(
            validate(&mut down, indexed_table).await.is_err(),
            "dropped target admitted"
        );
        down.execute(indexed_table.create_sql(0)?.as_str()).await?;
        down.execute(
            format!(
                "INSERT INTO {} VALUES(7,'row')",
                indexed_table.target_qualified()
            )
            .as_str(),
        )
        .await?;
        for (name, table) in &tables {
            validate(&mut down, table)
                .await
                .with_context(|| format!("restored {name} schema rejected"))?;
            let ids: Vec<i64> = sqlx::query_scalar(&format!(
                "SELECT id FROM {} ORDER BY id",
                table.target_qualified()
            ))
            .fetch_all(&mut down)
            .await?;
            ensure!(ids == vec![7], "schema checks changed actual rows");
        }
        let mut samples = Vec::new();
        for sample in 0..6 {
            let started = std::time::Instant::now();
            for _ in 0..25 {
                validate(&mut down, weak_table).await?;
            }
            if sample != 0 {
                samples.push(started.elapsed().as_secs_f64());
            }
        }
        down.execute(format!("DROP DATABASE {}", quote(&db)).as_str())
            .await?;
        down.close().await?;
        println!(
            "TARGET_VALIDATION_BUDGET {}",
            json!({"completed":true,"backend_version":version,"valid_shapes":5,
        "keyless_collation_drift_rejected":true,"signedness_drift_rejected":true,"extra_column_rejected":true,
        "missing_foreign_key_rejected":true,"ttl_drift_checked":tidb,"ttl_job_interval":ttl_job_interval,"drop_recreate_checked":true,
        "rows_preserved":true,"bundled_index_jobs_checked":bundle_jobs,"ddl_job_validation_checked":true,
        "samples":5,"validations_per_sample":25,"sample_seconds":samples,
        "scope":"Actual ddl::validate on real SQL with fresh metadata, Unicode database, FK/partition/index/TTL and negative schema checks; fixed weak-table validation timing only."})
        );
        Ok(())
    }
}

#[cfg(test)]
mod pinned_mysql_writer_tests {
    //! Exercise native writer inputs through the production DDL constructor.
    use super::*;
    use serde_json::json;
    use sqlparser::ast::{AlterTableOperation, TableConstraint};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }

    fn index_job(row: &Value) -> (Value, Value, Value) {
        let args = &row["data"]["arguments"]["items"];
        let query = args[0]["value"].as_str().unwrap();
        let after = args[1]["value"]["table_info"].clone();
        let ids = args[2]["items"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|id| id["value"].as_i64().unwrap())
            .collect::<Vec<_>>();
        let mut before = after.clone();
        before["index_info"]
            .as_array_mut()
            .unwrap()
            .retain(|index| !ids.contains(&index["id"].as_i64().unwrap()));
        let statement = crate::sql_timestamp::parse(query).unwrap();
        let sqlparser::ast::Statement::AlterTable(alter) = statement else {
            panic!("native index input is not ALTER TABLE");
        };
        // The upstream helper captures post metadata and index IDs, rather than its job.
        // This adapter constructs a valid pre-schema and job frame for the Rust
        // constructor; the SQL and all post-column/index definitions stay native.
        let mut jobs = Vec::new();
        for operation in alter.operations {
            let kind = match operation {
                AlterTableOperation::AddConstraint { constraint, .. } => {
                    if matches!(constraint, TableConstraint::PrimaryKey(_)) {
                        before["index_info"]
                            .as_array_mut()
                            .unwrap()
                            .retain(|index| index["is_primary"] != true);
                        before["pk_is_handle"] = json!(false);
                        for column in before["cols"].as_array_mut().unwrap() {
                            let flag = column["type"]["Flag"].as_u64().unwrap();
                            column["type"]["Flag"] = json!(flag & !2);
                        }
                        32
                    } else {
                        7
                    }
                }
                AlterTableOperation::AddColumn { column_def, .. } => {
                    before["cols"].as_array_mut().unwrap().retain(|column| {
                        column["name"]["O"].as_str().unwrap() != column_def.name.value
                    });
                    5
                }
                AlterTableOperation::DropIndex { name } => {
                    // Supply a disposable existing secondary index for DROP. Its
                    // historical column is outside the captured helper inputs.
                    let mut index = after["index_info"].as_array().unwrap()[0].clone();
                    index["id"] = json!(1_000_000);
                    index["idx_name"] = json!({"O":name.value,"L":name.value.to_lowercase()});
                    index["is_primary"] = json!(false);
                    index["is_unique"] = json!(false);
                    before["index_info"].as_array_mut().unwrap().push(index);
                    8
                }
                other => panic!("unexpected native operation: {other}"),
            };
            jobs.push(json!({"type":kind}));
        }
        let kind = if jobs.len() == 1 { 7 } else { 61 };
        let job = json!({"type":kind,"query":query,"schema_name":"test",
        "table_id":after["id"],"binlog":{"TableInfo":after},
        "multi_schema_info":{"sub_jobs":jobs}});
        (before, after, job)
    }

    #[test]
    fn native_anonymous_index_sql_is_used_by_the_full_ddl_job_constructor() {
        let native = fixture();
        let mut changed = 0;
        let mut source = 0;
        for row in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
        {
            let (before, after, job) = index_job(row);
            let name = after["name"]["O"].as_str().unwrap();
            let mut table = Table::from_value_mode(&before, "test", name, true).unwrap();
            table
                .set_target(crate::table_route::Name::new("old_target", "old_table"))
                .unwrap();
            let native_source = Ddl::from_source_job(job.clone(), 100, &table).unwrap();
            assert_eq!(native_source.query, job["query"].as_str().unwrap());
            source += 1;
            if row["data"]["returns"]["items"][1]["value"] != true {
                continue;
            }
            let ddl = Ddl::from_job(job, 100, &table).unwrap();
            let expected = row["data"]["returns"]["items"][0]["value"]
                .as_str()
                .unwrap();
            assert_eq!(ddl.query, expected, "{}", row["test"]);
            assert_eq!(ddl.table.id, after["id"].as_i64().unwrap());
            assert_eq!(ddl.table.target_db(), "test");
            assert_eq!(ddl.table.target_name(), name);
            changed += 1;
        }
        assert_eq!(changed, 22);
        assert_eq!(source, 25);
    }

    #[test]
    fn native_current_timestamp_defaults_match_the_writer_session_value() {
        let native = fixture();
        let mut count = 0;
        for row in native["records"].as_array().unwrap().iter().filter(|row| {
            row["kind"] == "operation_Writer.execDDL"
                && row["root"].as_str().unwrap().starts_with("TestExecDDL_")
                && row["root"].as_str().unwrap().contains("Timestamp")
        }) {
            let event = &row["data"]["arguments"]["items"][1]["value"];
            let raw = &event["event"];
            let table = Table::from_value_mode(
                &event["table_info"]["table_info"],
                raw["schema_name"].as_str().unwrap(),
                raw["table_name"].as_str().unwrap(),
                true,
            )
            .unwrap();
            let ddl = Ddl {
                ts: raw["finished_ts"].as_u64().unwrap(),
                job: json!({"type":raw["type"],"_ticdc_rs_ddl_timezone":"UTC"}),
                target_job: None,
                table,
                query: raw["query"].as_str().unwrap().to_owned(),
                sql_mode: 0,
                renamed_from: None,
            };
            let expected = native["records"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|record| {
                    record["root"] == row["root"]
                        && record["kind"] == "sqlmock_driver_begin"
                        && record["data"]["operation"] == "ExecContext"
                })
                .filter_map(|record| record["data"]["arguments"]["items"][1]["value"].as_str())
                .find_map(|query| {
                    query
                        .strip_prefix("SET TIMESTAMP = ")
                        .filter(|v| *v != "DEFAULT")
                });
            assert_eq!(
                crate::sql_timestamp::origin(&ddl, chrono_tz::UTC).as_deref(),
                expected
            );
            assert_eq!(
                expected.is_some(),
                row["root"].as_str().unwrap().contains("UsesOrigin")
            );
            count += 1;
        }
        assert_eq!(count, 2);
    }

    fn secondary_names(info: &Value) -> Vec<String> {
        let mut names = info["index_info"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|index| index["is_primary"] != true)
            .map(|index| index["idx_name"]["O"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    async fn actual_secondary_names(
        down: &mut MySqlConnection,
        table: &str,
    ) -> Result<Vec<String>> {
        let names: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT DISTINCT CAST(INDEX_NAME AS BINARY) FROM information_schema.statistics \
         WHERE TABLE_SCHEMA='test' AND TABLE_NAME=? AND INDEX_NAME<>'PRIMARY' \
         ORDER BY 1",
        )
        .bind(table)
        .fetch_all(down)
        .await?;
        Ok(names
            .into_iter()
            .map(String::from_utf8)
            .collect::<std::result::Result<_, _>>()?)
    }

    fn native_wire_commands(path: &std::path::Path, skip: usize) -> Result<Vec<String>> {
        let rows = std::fs::read(path)?;
        rows.split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .skip(skip)
            .map(serde_json::from_slice::<Value>)
            .filter_map(|row| match row {
                Ok(row) if row["kind"] == "request" && row["command"] == 3 => {
                    let sql = row["sql"].as_str().unwrap();
                    Some(Ok(sql
                        .strip_prefix("/*")
                        .and_then(|body| body.split_once("*/"))
                        .map_or(sql, |(_, body)| body.trim_start())
                        .to_owned()))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error.into())),
            })
            .collect()
    }

    #[tokio::test]
    #[ignore = "requires owned MYSQL_WRITER_INDEX_TARGET and WIRE"]
    async fn original_index_and_timestamp_ddl_execute_native_sql_and_preserve_like_names(
    ) -> Result<()> {
        let uri = std::env::var("MYSQL_WRITER_INDEX_TARGET")?;
        let wire = std::path::PathBuf::from(std::env::var("MYSQL_WRITER_INDEX_WIRE")?);
        let native = fixture();
        let records = native["records"].as_array().unwrap();
        let resume_first = std::env::var("MYSQL_WRITER_INDEX_RESUME_FIRST").as_deref() == Ok("1");
        let mut down = crate::sql_sink::connect(&uri).await?;
        down.execute("CREATE DATABASE IF NOT EXISTS test").await?;
        down.execute("USE test").await?;
        let mut indexes = Vec::new();
        for (position, call) in records
            .iter()
            .filter(|row| {
                row["kind"] == "operation_restoreAnonymousIndexToNamedIndex"
                    && row["data"]["returns"]["items"][1]["value"] == true
            })
            .enumerate()
        {
            let (before, after, job) = index_job(call);
            let name = after["name"]["O"].as_str().unwrap();
            let table = Table::from_value_mode(&before, "test", name, true)?;
            let ddl = Ddl::from_job(job, 100, &table)?;
            let query = call["data"]["returns"]["items"][0]["value"]
                .as_str()
                .unwrap();
            assert_eq!(ddl.query, query);
            let resumed = position == 0 && resume_first;
            if resumed {
                // The predecessor completed this DDL and its full schema check.
                // Re-read the retained database; do not submit that event twice.
                validate(&mut down, &ddl.table).await?;
            } else {
                down.execute(format!("DROP TABLE IF EXISTS {}", table.qualified).as_str())
                    .await?;
                down.execute(table.create_sql(0)?.as_str()).await?;
                ddl.execute(&mut down, "native-index", false).await?;
            }
            let names = actual_secondary_names(&mut down, name).await?;
            assert_eq!(names, secondary_names(&after));
            let observation = json!({"root":call["root"],"test":call["test"],"site":call["site"],
            "sequence":call["sequence"],"query":ddl.query,"secondary_names":names,
            "resumed_from_retained_postcondition":resumed});
            if resumed {
                println!("MYSQL_WRITER_NATIVE_INDEX_RESUMED_FIRST {observation}");
            }
            indexes.push(observation);
        }
        assert_eq!(indexes.len(), 22);
        // Both metadata objects are the unchanged native arguments to the original
        // final assertions, after the original nine-call index sequence.
        let metadata = |site: &str| -> &Value {
            &records
                .iter()
                .find(|row| {
                    row["root"] == "TestCreateTableLikeKeepsAnonymousIndexNamesAfterDDLWaitCases"
                        && row["kind"] == "assertion"
                        && row["site"] == site
                })
                .unwrap()["data"]["arguments"]["items"][0]["value"]["table_info"]
        };
        let source_info = metadata("mysql_writer_ddl_index_rewrite_test.go:506:10");
        let like_info = metadata("mysql_writer_ddl_index_rewrite_test.go:507:10");
        let source = Table::from_value(source_info, "test", "t_anon_idx")?;
        down.execute("DROP TABLE IF EXISTS test.t_anon_idx_like")
            .await?;
        // The preceding loop also executes another root after this table's final
        // operation; validate the retained source independently before CREATE LIKE.
        let source_names = actual_secondary_names(&mut down, "t_anon_idx").await?;
        assert_eq!(source_names, secondary_names(source_info));
        let query = "create table t_anon_idx_like like t_anon_idx";
        let job =
            json!({"type":3,"query":query,"schema_name":"test", "binlog":{"TableInfo":like_info}});
        let ddl = Ddl::from_source_job(job, 101, &Table::absent("test", "t_anon_idx_like"))?;
        ddl.execute(&mut down, "native-like", false).await?;
        let like_names = actual_secondary_names(&mut down, "t_anon_idx_like").await?;
        assert_eq!(like_names, secondary_names(like_info));
        assert_eq!(like_names, source_names);
        assert_eq!(source.id, source_info["id"].as_i64().unwrap());
        let mut timestamps = Vec::new();
        for call in records.iter().filter(|row| {
            row["kind"] == "operation_Writer.execDDL"
                && row["root"].as_str().unwrap().contains("Timestamp")
        }) {
            let value = &call["data"]["arguments"]["items"][1]["value"];
            let event = &value["event"];
            down.execute("DROP TABLE IF EXISTS test.t").await?;
            down.execute("create table test.t (id int primary key)")
                .await?;
            down.execute("INSERT INTO test.t VALUES (1)").await?;
            let table = Table::from_value(&value["table_info"]["table_info"], "test", "t")?;
            let ddl = Ddl {
                ts: event["finished_ts"].as_u64().unwrap(),
                job: json!({"type":event["type"],"_ticdc_rs_ddl_timezone":"UTC"}),
                target_job: None,
                table,
                query: event["query"].as_str().unwrap().to_owned(),
                sql_mode: 0,
                renamed_from: None,
            };
            let start = std::fs::read(&wire)?
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .count();
            ddl.execute(&mut down, "native-timestamp", false).await?;
            let commands = native_wire_commands(&wire, start)?;
            let expected = records
                .iter()
                .filter(|row| {
                    row["root"] == call["root"]
                        && row["kind"] == "sqlmock_driver_begin"
                        && row["data"]["operation"] == "ExecContext"
                })
                .filter_map(|row| row["data"]["arguments"]["items"][1]["value"].as_str())
                .filter(|sql| sql.starts_with("SET TIMESTAMP") || *sql == ddl.query)
                .map(str::to_owned)
                .collect::<Vec<_>>();
            let actual = commands
                .iter()
                .filter(|sql| sql.starts_with("SET TIMESTAMP") || **sql == ddl.query)
                .cloned()
                .collect::<Vec<_>>();
            assert_eq!(actual, expected);
            let current = call["root"].as_str().unwrap().contains("UsesOrigin");
            let row_value: Vec<u8> = sqlx::query_scalar(if current {
                "SELECT CAST(updatetime AS BINARY) FROM test.t WHERE id=1"
            } else {
                "SELECT CAST(age AS BINARY) FROM test.t WHERE id=1"
            })
            .fetch_one(&mut down)
            .await?;
            let row_value = String::from_utf8(row_value)?;
            let expected_value = if current {
                "2024-07-03 09:46:40.123456"
            } else {
                "1"
            };
            assert_eq!(row_value, expected_value);
            timestamps.push(
                json!({"root":call["root"],"site":call["site"],"sequence":call["sequence"],
            "commands":actual,"existing_row_value":row_value,"source_input_unchanged":true}),
            );
        }
        assert_eq!(timestamps.len(), 2);
        println!(
            "MYSQL_WRITER_NATIVE_INDEX_SESSION {}",
            json!({"completed":true,
        "indexes":indexes,"timestamps":timestamps,"source_secondary_names":source_names,
        "like_secondary_names":like_names,"create_like_query":query,
        "source_inputs_are_native_metadata_not_KV":true})
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn actual_index_visibility_jobs_preserve_rows_keys_and_other_indexes() {
        let jobs: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/index-visibility-jobs.json"
        ))
        .unwrap();
        let invisible = |table: &Table, name: &str| {
            let schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
            schema["index_info"]
                .as_array()
                .unwrap()
                .iter()
                .find(|index| index["idx_name"]["O"] == name)
                .unwrap()["is_invisible"]
                .as_bool()
                .unwrap()
        };
        for render_sql in [false, true] {
            let mut before =
                Table::from_value_mode(&jobs[0]["binlog"]["TableInfo"], "test", "t3", true)
                    .unwrap();
            assert!(invisible(&before, "i_idx"));
            for (job, expected) in jobs[1..].iter().zip([false, true]) {
                let ddl = Ddl::from_job_inner(job.clone(), 100, &before, render_sql).unwrap();
                assert_eq!(ddl.table.id, before.id);
                assert_eq!(ddl.table.keys, before.keys);
                assert_eq!(ddl.table.spans(), before.spans());
                assert_eq!(ddl.query, job["query"].as_str().unwrap());
                assert_eq!(invisible(&ddl.table, "i_idx"), expected);
                assert!(invisible(&ddl.table, "j_idx"));
                assert!(invisible(&ddl.table, "k_idx"));
                before = ddl.table;
            }
        }
    }

    #[test]
    fn actual_rebase_auto_id_job_preserves_keys_and_replays_the_source_statement() {
        let jobs: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rebase-auto-id-jobs.json"
        ))
        .unwrap();
        let before =
            Table::from_value(&jobs[0]["binlog"]["TableInfo"], "test", "products").unwrap();
        assert_eq!(jobs[0]["binlog"]["TableInfo"]["auto_inc_id"], 0);
        for render_sql in [false, true] {
            let ddl = Ddl::from_job_inner(jobs[1].clone(), 470244170169057286, &before, render_sql)
                .unwrap();
            assert_eq!(ddl.table.id, before.id);
            assert_eq!(ddl.table.keys, before.keys);
            assert_eq!(ddl.table.primary, before.primary);
            assert_eq!(ddl.job["binlog"]["TableInfo"]["auto_inc_id"], 101);
            assert_eq!(ddl.query, "ALTER TABLE products AUTO_INCREMENT = 101;");
            assert_eq!(
                blocked_tables(&ddl.job, &[&before]).unwrap(),
                vec![("test".into(), "products".into())]
            );
        }
    }

    #[test]
    fn actual_add_primary_key_job_updates_source_and_sql_schemas() {
        let jobs: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/add-primary-key-jobs.json"
        ))
        .unwrap();
        let before =
            Table::from_value_mode(&jobs[0]["binlog"]["TableInfo"], "test", "TX_SQL", true)
                .unwrap();
        assert!(before.keys.is_empty());
        for render_sql in [false, true] {
            let ddl = Ddl::from_job_inner(jobs[1].clone(), 470242525030383630, &before, render_sql)
                .unwrap();
            assert_eq!(ddl.table.id, before.id);
            assert!(ddl.table.primary);
            assert_eq!(ddl.table.keys.len(), 1);
            assert_eq!(ddl.table.columns[ddl.table.keys[0].0].name, "SQL_ID");
            assert_eq!(ddl.query, jobs[1]["query"].as_str().unwrap());
            assert_eq!(
                blocked_tables(&ddl.job, &[&before]).unwrap(),
                vec![("test".into(), "TX_SQL".into())]
            );
        }
        // ADD PRIMARY KEY must replay its source statement even when another
        // column would normally select metadata-based ALTER rendering.
        let mut jobs = jobs;
        for job in &mut jobs {
            job["binlog"]["TableInfo"]["cols"][1]["type"] = serde_json::json!({
                "Tp":12,"Flag":128,"Flen":26,"Decimal":6,
                "Charset":"binary","Collate":"binary"
            });
        }
        let before =
            Table::from_value_mode(&jobs[0]["binlog"]["TableInfo"], "test", "TX_SQL", true)
                .unwrap();
        let ddl = Ddl::from_job(jobs[1].clone(), 470242525030383630, &before).unwrap();
        assert_eq!(ddl.query, jobs[1]["query"].as_str().unwrap());
        assert!(ddl.table.primary);
    }

    #[test]
    fn validation_transport_failures_preserve_cause_and_schema_drift_is_fatal() {
        let transport = sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "metadata read timed out",
        ));
        let error = validation_error(
            "DDL result",
            anyhow::Error::from(transport).context("metadata"),
        );
        assert!(!error.is::<Fatal>());
        assert!(matches!(
            error.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut
        ));
        assert!(format!("{error:#}").contains("DDL result: metadata"));
        let pending = validation_error(
            "DDL result",
            crate::ddl_job::Pending("external job 7 still running".into()).into(),
        );
        assert!(!pending.is::<Fatal>());
        assert!(pending.is::<crate::ddl_job::Pending>());
        let error = validation_error("DDL result", anyhow::anyhow!("column type changed"));
        assert!(error.is::<Fatal>());
        assert!(error.to_string().contains("column type changed"));
    }

    #[test]
    fn ignorable_ddl_errors_match_reference() {
        let native: Vec<u16> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/shared-sql-native.json"
        ))
        .unwrap();
        let actual = (0..=u16::MAX)
            .filter(|n| ignorable_number(*n, false))
            .collect::<Vec<_>>();
        assert_eq!(actual, native);
        assert!(!ignorable_number(1146, false));
        assert!(ignorable_number(1146, true));
    }

    #[test]
    fn source_diagnostics_match_native_restore_without_rewriting_string_values() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/ddl-replay-native.json"
        ))
        .unwrap();
        for case in cases {
            let job = serde_json::json!({"type":case["kind"],"query":case["sql"]});
            assert_eq!(
                source_query(&job).unwrap(),
                case["restored"].as_str().unwrap(),
                "{}",
                case["sql"]
            );
        }
    }

    #[test]
    fn async_ddl_dependencies_keep_old_names_and_resolve_like_shared_schema() {
        let table =
            Table::from_value(&fixture()["binlog"]["TableInfo"], "Source", "items").unwrap();
        for kind in [7, 11, 14, 42, 47, 61] {
            assert_eq!(
                blocked_tables(
                    &serde_json::json!({"type":kind,"schema_name":"New","table_name":"renamed"}),
                    &[&table]
                )
                .unwrap(),
                vec![("Source".into(), "items".into())]
            );
        }
        for (query, expected) in [
            ("CREATE TABLE target LIKE `src`.`items`", ("src", "items")),
            ("CREATE TABLE target LIKE items", ("Source", "items")),
            (
                "CREATE TABLE target (LIKE `s``rc`.`li.ke`)",
                ("s`rc", "li.ke"),
            ),
        ] {
            let job = serde_json::json!({"type":3,"query":query,"schema_name":"Dest","involving_schema_info":[{"database":"Dest","table":"items","mode":0},{"database":"Source","table":"items","mode":1}]});
            assert_eq!(
                blocked_tables(&job, &[]).unwrap(),
                vec![(expected.0.into(), expected.1.into())]
            );
        }
        let fallback = serde_json::json!({"type":3,"schema_name":"Default","query":"CREATE TABLE target LIKE items"});
        assert_eq!(
            blocked_tables(&fallback, &[]).unwrap(),
            vec![("Default".into(), "items".into())]
        );
    }

    #[test]
    fn source_create_like_qualifies_shared_reference_before_target_routing() {
        for (query, source, expected) in [
            (
                "CREATE TABLE `extra`.`copy` LIKE users",
                "source",
                "CREATE TABLE `extra`.`copy` LIKE `source`.users",
            ),
            (
                "CREATE TABLE copy (LIKE `u``sers`)",
                "源库",
                "CREATE TABLE copy (LIKE `源库`.`u``sers`)",
            ),
            (
                "/* 源注释 */ CREATE TABLE copy\nLIKE /* 保留 */ users; -- 原样",
                "源`库",
                "/* 源注释 */ CREATE TABLE copy\nLIKE /* 保留 */ `源``库`.users; -- 原样",
            ),
            (
                "CREATE TABLE copy LIKE `source`.`users`",
                "ignored",
                "CREATE TABLE copy LIKE `source`.`users`",
            ),
            (
                "CREATE TABLE copy LIKE users",
                "extra",
                "CREATE TABLE copy LIKE users",
            ),
        ] {
            let name = if query.contains("u``sers") {
                "u`sers"
            } else {
                "users"
            };
            let job = serde_json::json!({"type":3,"schema_name":"extra","query":query,
                "involving_schema_info":[{"database":"extra","table":name,"mode":0},
                    {"database":source,"table":name,"mode":1}]});
            assert_eq!(source_create_query(&job).unwrap(), expected);
        }
        let job = serde_json::json!({"type":3,"schema_name":"source_extra_db",
            "query":"CREATE TABLE `source_extra_db`.`external_users_from_default` LIKE `users`",
            "involving_schema_info":[{"database":"source_extra_db","table":"external_users_from_default","mode":0},
              {"database":"source_db","table":"users","mode":1}]});
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[
          {"matcher":["source_db.*"],"target-schema":"target_db","target-table":"{table}_routed"},
          {"matcher":["source_extra_db.*"],"target-schema":"target_extra_db","target-table":"{table}_routed"}
        ]}})).unwrap();
        let projected = rules
            .compile()
            .unwrap()
            .rewrite_ddl(&source_create_query(&job).unwrap(), "source_extra_db", 3)
            .unwrap();
        assert_eq!(projected, "CREATE TABLE `target_extra_db`.`external_users_from_default_routed` LIKE `target_db`.`users_routed`");
        let mut ambiguous = job.clone();
        ambiguous["involving_schema_info"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({"database":"other","table":"users","mode":1}));
        assert!(source_create_query(&ambiguous).is_err());
    }

    #[test]
    fn ordinary_create_does_not_parse_tidb_extensions_or_expression_like_as_a_dependency() {
        for query in [
            "CREATE TABLE target (n INT, g INT AS (n LIKE 'a%'))",
            "CREATE TABLE target (v VECTOR(3)) /*T![clustered_index] CLUSTERED */",
            "CREATE TABLE target AS SELECT * FROM source WHERE n LIKE 'a%'",
        ] {
            assert!(blocked_tables(
                &serde_json::json!({"type":3,"schema_name":"db","query":query}),
                &[]
            )
            .unwrap()
            .is_empty());
        }
        assert!(blocked_tables(
            &serde_json::json!({"type":3,"query":"CREATE TABLE x LIKE ?"}),
            &[]
        )
        .is_err());
    }

    #[test]
    fn completed_generated_jobs_preserve_definitions_through_history() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/generated-jobs.json"))
                .unwrap();
        let mut table = Table::absent("test", "generated_fixture");
        for job in fixtures["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|j| j["table_name"] == "generated_fixture")
        {
            assert!(relevant(job, &table));
            let ddl = Ddl::from_job(job.clone(), 100, &table).unwrap();
            let saved: Value = serde_json::from_str(&ddl.table.fingerprint).unwrap();
            table = Table::from_value(&saved, "test", "generated_fixture").unwrap();
            assert!(table.create_sql(0).unwrap().contains("GENERATED ALWAYS AS"));
        }
        let g = table.columns.iter().find(|c| c.name == "g").unwrap();
        assert!(g.virtual_generated());
        assert_eq!(
            crate::expression::parse(g.generated_expr()).unwrap(),
            crate::expression::parse("(n+1)*2").unwrap()
        );
        assert!(table
            .columns
            .iter()
            .any(|c| c.name == "addv" && c.virtual_generated()));
        let job = fixtures["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|j| j["table_name"] == "mysql_gen_mode")
            .unwrap();
        let old = Table::absent("test", "mysql_gen_mode");
        let ddl = Ddl::from_job(job.clone(), 101, &old).unwrap();
        assert_ne!(ddl.job["sql_mode"].as_u64().unwrap() & (1 << 20), 0);
        assert_eq!(ddl.sql_mode & (1 << 20), 0);
        let replay = Ddl::from_job(ddl.job.clone(), 101, &old).unwrap();
        assert_eq!(replay.sql_mode, ddl.sql_mode);
        assert_eq!(replay.query, ddl.query);
    }

    #[test]
    fn real_partition_jobs_switch_physical_spans_even_when_logical_id_stays() {
        let fixtures: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/partition-jobs.json"))
                .unwrap();
        let mut table = Table::absent("test", "partition_fixture");
        for job in fixtures["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|j| j["table_name"] == "partition_fixture")
        {
            assert!(relevant(job, &table));
            let previous = table.physical.clone();
            let id = table.id;
            let ddl = Ddl::from_job(job.clone(), 100, &table).unwrap();
            let kind = job["type"].as_u64().unwrap();
            if matches!(kind, 19 | 20 | 23 | 64) {
                assert_eq!(ddl.table.id, id);
                assert_ne!(ddl.table.physical, previous);
            }
            if matches!(kind, 71 | 72) {
                assert_ne!(ddl.table.id, id);
            }
            table = ddl.table;
        }
        assert_eq!(table.physical.len(), 2); // HASH after COALESCE.
    }
    fn fixture() -> Value {
        serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json")).unwrap()
    }

    fn ttl_fixture() -> Value {
        let mut info = fixture()["binlog"]["TableInfo"].clone();
        info["cols"].as_array_mut().unwrap().truncate(2);
        info["cols"][1]["name"] = serde_json::json!({"O":"created","L":"created"});
        info["cols"][1]["type"] = serde_json::json!({
            "Tp":12,"Flag":0,"Flen":19,"Decimal":0,
            "Charset":"binary","Collate":"binary"
        });
        info["ttl_info"] = serde_json::json!({"column":{"O":"created","L":"created"},
            "interval_expr":"1","interval_time_unit":5,"enable":true,"job_interval":"7h"});
        info
    }

    #[test]
    fn source_create_ttl_projection_preserves_native_definition_and_original_job() {
        let info = ttl_fixture();
        for kind in [3, 60] {
            let job = serde_json::json!({"type":kind,"schema_name":"test",
                "query":"CREATE TABLE items(id BIGINT PRIMARY KEY,created DATETIME) TTL=created + INTERVAL 1 DAY TTL_ENABLE='ON' TTL_JOB_INTERVAL='7h'",
                "binlog":{"TableInfo":info,"MultipleTableInfos":[info]}});
            let ddl =
                Ddl::from_source_job(job.clone(), 100, &Table::absent("test", "items")).unwrap();
            assert_eq!(ddl.job, job, "source job remains available for recovery");
            assert_eq!(
                serde_json::from_str::<Value>(&ddl.table.fingerprint).unwrap()["ttl_info"],
                info["ttl_info"]
            );
            crate::ttl::validate(&info, "TiDB", &ddl.query).unwrap();
            assert!(ddl.query.starts_with("CREATE TABLE `test`.`items`"));
            assert!(ddl.query.contains("TTL_ENABLE='OFF'"));
            assert!(ddl.query.contains("TTL_JOB_INTERVAL='7h'"));
        }
        let mut ordinary = info;
        ordinary["ttl_info"] = Value::Null;
        let query = "CREATE TABLE items(id BIGINT PRIMARY KEY, note TEXT COMMENT 'TTL_ENABLE=ON')";
        let job = serde_json::json!({"type":3,"schema_name":"test","query":query,
            "binlog":{"TableInfo":ordinary}});
        assert_eq!(
            Ddl::from_source_job(job, 100, &Table::absent("test", "items"))
                .unwrap()
                .query,
            query
        );
    }

    #[test]
    fn source_alter_ttl_projection_cannot_enable_downstream_expiration() {
        let info = ttl_fixture();
        let mut before = info.clone();
        before["ttl_info"] = Value::Null;
        let mut table = Table::from_value(&before, "test", "items").unwrap();
        for query in [
            "ALTER TABLE items TTL=created + INTERVAL 1 DAY",
            "ALTER TABLE items TTL_ENABLE='ON'",
            "ALTER TABLE items TTL_JOB_INTERVAL='7h'",
        ] {
            let job = serde_json::json!({"type":65,"query":query,"binlog":{"TableInfo":info}});
            let ddl = Ddl::from_source_job(job.clone(), 100, &table).unwrap();
            assert_eq!(ddl.job, job);
            crate::ttl::validate(&info, "TiDB", &ddl.query).unwrap();
            assert!(ddl.query.starts_with("ALTER TABLE `test`.`items`"));
            assert!(ddl.query.contains("TTL_ENABLE='OFF'"));
            assert!(ddl.query.contains("TTL_JOB_INTERVAL='7h'"));
            table = ddl.table;
        }
        let job = serde_json::json!({"type":67,"query":"ALTER TABLE items REMOVE TTL",
            "binlog":{"TableInfo":before}});
        let ddl = Ddl::from_source_job(job.clone(), 101, &table).unwrap();
        assert_eq!(ddl.job, job);
        assert_eq!(
            ddl.query,
            "ALTER TABLE `test`.`items` /*T![ttl] REMOVE TTL */"
        );
        assert!(
            serde_json::from_str::<Value>(&ddl.table.fingerprint).unwrap()["ttl_info"].is_null()
        );
    }

    fn row(job: &Value) -> Row {
        let data = job.to_string();
        let mut value = vec![128, 0, 1, 0, 0, 0, 5];
        value.extend_from_slice(&(data.len() as u16).to_le_bytes());
        value.extend_from_slice(data.as_bytes());
        Row {
            commit_ts: 100,
            op_type: 1,
            value,
            ..Row::default()
        }
    }

    #[test]
    fn timestamp_column_ddl_uses_utc_metadata_and_preserves_on_update() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json"))
                .unwrap();
        let mut old = fixture["table_info"].clone();
        old["cols"].as_array_mut().unwrap().pop();
        let table = Table::from_value(&old, "test", "temporal_fixture").unwrap();
        let add = Ddl::from_job(fixture["jobs"]["5"].clone(), 100, &table).unwrap();
        assert!(add.query.contains(
            "ADD COLUMN `added` timestamp(6) NOT NULL DEFAULT '2002-03-03 21:06:07.123456'"
        ));
        assert!(!add.query.contains("CHANGE COLUMN `created`"));
        assert!(add
            .table
            .create_sql(0)
            .unwrap()
            .contains("DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)"));
        let change = Ddl::from_job(fixture["jobs"]["15"].clone(), 200, &add.table).unwrap();
        assert!(change
            .query
            .contains("DEFAULT '2003-04-04 22:07:08.654321'"));
        let mut job = fixture["jobs"]["15"].clone();
        job["type"] = Value::from(12);
        job["binlog"]["TableInfo"]["cols"][3]["type"]["Tp"] = Value::from(12);
        assert!(Ddl::from_job(job, 300, &change.table).is_err());
    }

    #[test]
    fn temporal_reorg_keeps_data_when_modify_changes_the_column_id() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/temporal-rows.json"))
                .unwrap();
        let mut job = fixture["jobs"]["12"].clone();
        let mut schema = job["binlog"]["TableInfo"].clone();
        let cols = schema["cols"].as_array_mut().unwrap();
        let mut col = cols.remove(2);
        col["id"] = Value::from(5);
        col["name"] = serde_json::json!({"O":"duration","L":"duration"});
        col["type"]["Decimal"] = Value::from(6);
        cols.insert(5, col);
        let old = Table::from_value(&schema, "test", "temporal_items").unwrap();
        for _ in 0..2 {
            let ddl = Ddl::from_job(job.clone(), 100, &old).unwrap();
            assert!(ddl
                .query
                .contains("CHANGE COLUMN `duration` `span` time(3) NULL AFTER `d`"));
            assert!(!ddl.query.contains("DROP COLUMN"));
            assert_eq!(ddl.table.columns[2].id, 11);
            job["raw_args"] = serde_json::json!([
                job["raw_args"]["column"],
                job["raw_args"]["old_column_name"]
            ]);
        }
        job["raw_args"] = Value::Null;
        assert!(Ddl::from_job(job, 100, &old).is_err());
    }

    #[test]
    fn parses_only_successful_target_jobs_and_retains_event_commit_ts() {
        let mut job = fixture();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "items").unwrap();
        let mut jobs_schema = job["binlog"]["TableInfo"].clone();
        jobs_schema["cols"][1]["name"]["O"] = Value::from("job_meta");
        jobs_schema["cols"][1]["id"] = Value::from(5);
        let jobs = Table::from_value(&jobs_schema, "mysql", "tidb_ddl_job").unwrap();
        for state in [0, 1, 2, 3, 5, 6] {
            job["state"] = Value::from(state);
            assert!(Ddl::parse(&row(&job), &jobs, &table).unwrap().is_none());
        }
        job["state"] = Value::from(4);
        let ddl = Ddl::parse(&row(&job), &jobs, &table).unwrap().unwrap();
        assert_eq!(ddl.ts, 100); // Binlog FinishedTS is zero at the Done transition.
        assert_eq!(ddl.table.columns.len(), 3);
        job["table_id"] = Value::from(999);
        assert!(Ddl::parse(&row(&job), &jobs, &table).unwrap().is_none());
        let mut delete = row(&Value::Null);
        delete.op_type = 2;
        assert!(Ddl::parse(&delete, &jobs, &table).unwrap().is_none());
    }

    #[test]
    fn unsupported_or_partially_supported_multi_schema_jobs_fail() {
        let mut job = fixture();
        let table = Table::from_value(&job["binlog"]["TableInfo"], "test", "items").unwrap();
        job["type"] = Value::from(34);
        assert!(Ddl::from_job(job.clone(), 100, &table).is_err());
        job["type"] = Value::from(61);
        job["multi_schema_info"] = serde_json::json!({"sub_jobs":[{"type":5},{"type":6}]});
        assert!(Ddl::from_job(job.clone(), 100, &table).is_ok());
        job["multi_schema_info"]["sub_jobs"][1]["type"] = Value::from(34);
        assert!(Ddl::from_job(job, 100, &table).is_err());
    }

    #[test]
    fn sql_mode_preserves_ddl_parsing_flags_without_obsolete_user_mode() {
        assert_eq!(
            sql_mode((1 << 2) | (1 << 20) | (1 << 28)),
            "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"
        );
        assert_eq!(sql_mode(0), "");
        assert!(sql_mode(1436549152).contains("STRICT_TRANS_TABLES"));
    }

    #[test]
    fn real_lifecycle_jobs_follow_identity_and_scope_multi_table_rename() {
        let jobs: Vec<Value> = serde_json::from_str(include_str!(
            "../../../tests/fixtures/table-lifecycle-jobs.json"
        ))
        .unwrap();
        let mut internal = jobs[0]["binlog"]["TableInfo"].clone();
        internal["cols"][1]["name"]["O"] = Value::from("job_meta");
        internal["cols"][1]["id"] = Value::from(5);
        let internal = Table::from_value(&internal, "mysql", "tidb_ddl_job").unwrap();
        let mut state = Table::absent("test", "life");
        let expected = [
            (114, "test", "life"),
            (114, "life_dest", "renamed"),
            (117, "life_dest", "renamed"),
            (0, "life_dest", "renamed"),
            (120, "life_dest", "renamed"),
            (120, "life_dest", "final"),
        ];
        for (job, (id, db, name)) in jobs.iter().zip(expected) {
            let ddl = Ddl::parse(&row(job), &internal, &state).unwrap().unwrap();
            assert_eq!(
                (ddl.table.id, ddl.table.db.as_str(), ddl.table.name.as_str()),
                (id, db, name)
            );
            if job["type"] == 47 {
                // This real job's TableID=122 is another table. Replay only our
                // table 120, not the unrelated rename in the original SQL.
                assert_ne!(job["table_id"].as_i64(), Some(state.id));
                assert_eq!(
                    ddl.query,
                    "RENAME TABLE `life_dest`.`renamed` TO `life_dest`.`final`"
                );
                assert!(!ddl.query.contains("other"));
            }
            state = ddl.table;
            state = Table::from_value(
                &serde_json::from_str(&state.fingerprint).unwrap(),
                "wrong",
                "wrong",
            )
            .unwrap();
            assert_eq!((state.db.as_str(), state.name.as_str()), (db, name));
            if !state.present() {
                assert!(!state.matches_key(b"any key"));
            }
        }
        assert!(Ddl::parse(&row(&jobs[0]), &internal, &state)
            .unwrap()
            .is_none());
    }
}

#[cfg(test)]
mod error_tests {
    use super::*;
    use crate::sql_writer::error_tests::{error, fixture};

    #[tokio::test]
    async fn ignorable_mysql_ddl() {
        let data = fixture();
        for row in data["original_roots"]["TestIgnoreMysqlDDLError"]
            .as_array()
            .unwrap()
        {
            let error = error(row).await.unwrap().context("DDL execution");
            let actual = error
                .downcast_ref::<sqlx::Error>()
                .and_then(|e| ignorable(e, false));
            assert_eq!(
                actual.is_some(),
                row["expected"].as_bool().unwrap(),
                "{row}"
            );
        }
    }

    #[tokio::test]
    async fn retryable_ddl() {
        let data = fixture();
        for row in data["original_roots"]["TestIsRetryableDDLError"]
            .as_array()
            .unwrap()
        {
            let error = error(row).await.unwrap();
            let expected = row["expected"].as_bool().unwrap();
            assert_eq!(retryable(&error), expected, "{row}");
            assert_eq!(
                retryable(&error.context("DDL execution")),
                expected,
                "{row}"
            );
        }
    }

    #[test]
    fn ddl_numeric_witnesses() {
        let data = fixture();
        let ignored: Vec<u16> = (0..=u16::MAX)
            .filter(|n| ignorable_number(*n, false))
            .collect();
        assert_eq!(
            serde_json::to_value(ignored).unwrap(),
            data["ignorable_ddl_numbers"]
        );
        let stopped: Vec<u16> = (0..=u16::MAX).filter(|n| !retryable_number(*n)).collect();
        assert_eq!(
            serde_json::to_value(stopped).unwrap(),
            data["nonretryable_ddl_numbers"]
        );
    }
}

#[cfg(test)]
mod pinned_event_metadata_tests {
    use super::*;
    use serde_json::json;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-event-metadata-cases.json"
        ))
        .unwrap()
    }

    fn names(items: impl IntoIterator<Item = (String, String)>) -> Value {
        Value::Array(
            items
                .into_iter()
                .map(|(schema, table)| json!({"SchemaName":schema,"TableName":table}))
                .collect(),
        )
    }

    fn check(root: &str, expected_assertions: usize) {
        let fixture = fixture();
        let case = &fixture["cases"][root];
        let assertions = case["assertions"].as_array().unwrap();
        assert_eq!(assertions.len(), expected_assertions);
        let mut projected = Vec::new();
        for event in case["events"].as_array().unwrap() {
            let job = &event["job"];
            let filter = crate::filter::Spec {
                case_sensitive: true,
                rules: vec!["*.*".into()],
            };
            let mut catalog = crate::catalog::Catalog {
                catalog_version: 1,
                filter: filter.clone(),
                table_route: Default::default(),
                force_replicate: false,
                next_key: 1,
                tables: Vec::new(),
                views: Vec::new(),
            };
            let mut tables = event["before_tables"].as_array().unwrap().clone();
            tables.sort_by_key(|row| {
                (
                    row["schema"].as_str().unwrap().to_owned(),
                    row["table_info"]["name"]["O"].as_str().unwrap().to_owned(),
                )
            });
            for table in tables {
                let info = &table["table_info"];
                if !info["view"].is_null() || !info["sequence"].is_null() {
                    continue;
                }
                let table = Table::from_value(
                    info,
                    table["schema"].as_str().unwrap(),
                    info["name"]["O"].as_str().unwrap(),
                )
                .unwrap();
                catalog.add(&table).unwrap();
            }
            let before = catalog.clone();
            let timestamp = job["binlog"]["FinishedTS"].as_u64().unwrap();
            let changes = crate::catalog::plan_source(
                &mut catalog,
                &filter.compile().unwrap(),
                job,
                timestamp,
            )
            .unwrap();
            if crate::view_ddl::is_view(job) {
                let ddl = crate::view_ddl::prepare(job, timestamp).unwrap();
                projected.push(json!({"query":ddl.query}));
                continue;
            }
            assert!(!changes.is_empty(), "{root}: {job}");
            let old = changes
                .iter()
                .filter_map(|change| before.tables.iter().find(|member| member.key == change.key))
                .map(|member| member.table().unwrap())
                .collect::<Vec<_>>();
            let blocked = blocked_tables(job, &old.iter().collect::<Vec<_>>()).unwrap();
            let mut added = Vec::new();
            let mut dropped = Vec::new();
            let mut multiple = Vec::new();
            for change in &changes {
                let new = &change.ddl.table;
                let old = before
                    .tables
                    .iter()
                    .find(|member| member.key == change.key)
                    .map(|member| member.table().unwrap());
                let old_name = old
                    .as_ref()
                    .filter(|old| old.present())
                    .map(|old| (&old.db, &old.name));
                let new_name = new.present().then_some((&new.db, &new.name));
                if old_name != new_name {
                    if let Some((db, name)) = old_name {
                        dropped.push((db.clone(), name.clone()));
                    }
                    if let Some((db, name)) = new_name {
                        added.push((db.clone(), name.clone()));
                    }
                }
                multiple.push(json!({"schema":new.db,"table":new.name,"present":new.present()}));
            }
            let first = &changes[0].ddl;
            // Project source metadata from the actual plan used by sink delivery.
            // Caller-owned JSON adapts TiCDC's event representation; all decisions
            // about dependencies, names, IDs, and SQL come from production code.
            projected.push(json!({
            "kind":first.job["type"],"schema":first.table.db,"table":first.table.name,
            "query":first.query,"blocked":names(blocked),"added":names(added),"dropped":names(dropped),
            "renamed_from":first.renamed_from,"multiple":multiple,
            "single_present":changes.len()==1 && first.table.present(),
        }));
        }
        for assertion in assertions {
            let index = assertion["stage"].as_u64().unwrap() as usize;
            let actual = &projected[index];
            let expression = assertion["expression"].as_str().unwrap();
            let kind = assertion["kind"].as_str().unwrap();
            let value = if expression.contains("ddlEvent.BlockedTableNames") {
                actual["blocked"].clone()
            } else if expression.contains("ddlEvent.TableNameChange.AddName") {
                actual["added"].clone()
            } else if expression.contains("ddlEvent.TableNameChange.DropName") {
                actual["dropped"].clone()
            } else if expression.contains("ddlEvent.MultipleTableInfos") {
                let items = actual["multiple"].as_array().unwrap();
                if kind == "require.Len" {
                    json!(items.len())
                } else {
                    let index = if expression.contains("[0]") { 0 } else { 1 };
                    let field = if expression.contains("GetSchemaName") {
                        "schema"
                    } else {
                        "table"
                    };
                    items[index][field].clone()
                }
            } else if expression.contains("ddlEvent.TableInfo") {
                match kind {
                    "require.Nil" => json!(!actual["single_present"].as_bool().unwrap()),
                    "require.NotNil" => actual["single_present"].clone(),
                    _ if expression.contains("GetSchemaName") => actual["schema"].clone(),
                    _ if expression.contains("GetTableName") => actual["table"].clone(),
                    _ => panic!("unmapped original table assertion: {expression}"),
                }
            } else if expression.contains("ddlEvent.ExtraSchemaName") {
                actual["renamed_from"][0].clone()
            } else if expression.contains("ddlEvent.ExtraTableName") {
                actual["renamed_from"][1].clone()
            } else if expression.contains("ddlEvent.SchemaName") {
                actual["schema"].clone()
            } else if expression.contains("ddlEvent.TableName") {
                actual["table"].clone()
            } else if expression.contains("ddlEvent.Type") {
                actual["kind"].clone()
            } else if expression.contains("ddlEvent.Query") {
                actual["query"].clone()
            } else {
                panic!("unmapped original assertion: {expression}");
            };
            let expected = &assertion["expected"];
            if kind == "require.Contains" {
                assert!(
                    value.as_str().unwrap().contains(expected.as_str().unwrap()),
                    "{root}: {expression}: {value}"
                );
            } else {
                assert_eq!(&value, expected, "{root}: {expression}");
            }
        }
    }

    #[test]
    fn ddl_single_table_metadata() {
        check("TestDDL2EventFillsSingleTableMetadata", 4);
    }

    #[test]
    fn ddl_add_index_metadata() {
        check("TestDDL2EventFillsAddIndexMetadata", 7);
    }

    #[test]
    fn ddl_create_like_metadata() {
        check("TestDDL2EventFillsCreateTableLikeMetadata", 5);
    }

    #[test]
    fn ddl_cross_schema_view_metadata() {
        check("TestDDL2EventNormalizesCrossSchemaCreateView", 1);
    }

    #[test]
    fn ddl_single_rename_metadata() {
        check("TestDDL2EventFillsRenameTableMetadata", 7);
    }

    #[test]
    fn ddl_multiple_rename_metadata() {
        check("TestDDL2EventFillsRenameTablesMetadata", 8);
    }

    #[test]
    fn ddl_batch_create_metadata() {
        check("TestBatchCreateTableDDLs2EventFillsMetadata", 9);
    }
}

#[cfg(test)]
mod sql_tests {
    use super::*;
    use serde_json::Value;
    fn cases() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/original-sql-utilities-cases.json"
        ))
        .unwrap()
    }
    #[test]
    fn pinned_original_split_queries() {
        let fixture = cases();
        let cases = fixture["split_queries"].as_array().unwrap();
        assert_eq!(cases.len(), 13);
        for case in cases {
            let result = crate::sql_ast::split_queries(case["query"].as_str().unwrap());
            assert_eq!(
                result.is_err(),
                case["expected_error"].as_bool().unwrap(),
                "{}",
                case["name"]
            );
            if let Ok(statements) = result {
                if case["expected"].is_null() {
                    assert!(statements.is_empty());
                } else {
                    assert_eq!(
                        serde_json::to_value(statements).unwrap(),
                        case["expected"],
                        "{}",
                        case["name"]
                    );
                }
            }
        }
    }
    #[test]
    fn pinned_original_table_schemas() {
        let fixture = cases();
        let cases = fixture["table_schemas"].as_array().unwrap();
        assert_eq!(cases.len(), 4);
        for case in cases {
            let actual = if case["nil_ast"] == true {
                crate::sql_ast::table_schemas(None)
            } else {
                let statements = sqlparser::parser::Parser::parse_sql(
                    &sqlparser::dialect::MySqlDialect {},
                    case["query"].as_str().unwrap(),
                )
                .unwrap();
                assert_eq!(statements.len(), 1);
                crate::sql_ast::table_schemas(statements.first())
            };
            if case["expected"].is_null() {
                assert!(actual.is_empty());
            } else {
                assert_eq!(
                    serde_json::to_value(actual).unwrap(),
                    case["expected"],
                    "{}",
                    case["name"]
                );
            }
        }
    }
    #[test]
    fn source_ddl_restore_keeps_quoted_defaults_and_callable_function_names() {
        let query = "CREATE TABLE test (c VARCHAR(100) DEFAULT 'a''b;c')";
        let restored = source_query(&serde_json::json!({"query":query,"type":3})).unwrap();
        assert_eq!(
            restored,
            "CREATE TABLE `test` (`c` VARCHAR(100) DEFAULT _UTF8MB4'a''b;c')"
        );
        let query = "CREATE TABLE test (c VARCHAR(100) DEFAULT (CONCAT('a''b', 'c;d')))";
        let restored = source_query(&serde_json::json!({"query":query,"type":3})).unwrap();
        assert!(
            restored.contains("CONCAT(_UTF8MB4'a''b', _UTF8MB4'c;d')"),
            "{restored}"
        );
        let parsed =
            sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::MySqlDialect {}, &restored)
                .unwrap();
        assert_eq!(parsed.len(), 1);
    }
}
