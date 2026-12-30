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
            .bind(db)
            .bind(table)
            .fetch_all(&mut *down)
            .await?;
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
        .bind(db)
        .bind(table)
        .fetch_all(down)
        .await?
        .into_iter()
        .map(|r| {
            Ok((
                r.try_get("id")?,
                r.try_get("table_id")?,
                r.try_get("query")?,
            ))
        })
        .collect()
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
                predicate: crate::codec::index_predicate(index)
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
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn a_tracked_anonymous_job_cannot_be_imported_as_an_older_same_column_index() {
        let query = "ALTER TABLE test.items ADD INDEX(v)";
        let owned = normalized(&format!("/*ticdc-rs:feed*/ {query}")).unwrap();
        assert!(tracked(&[(Some(7), owned.clone())], 7, query).unwrap());
        assert!(!tracked(&[(Some(7), owned.clone())], 8, query).unwrap());
        assert!(tracked(&[(None, owned.clone())], 7, query).unwrap());
        assert!(!tracked(&[(None, owned)], 7, "ALTER TABLE test.items ADD INDEX(id)").unwrap());
        assert!(!tracked(&[], 7, query).unwrap());
    }
    #[test]
    fn running_queue_uses_admin_before_tidb_8_5() {
        for version in [
            "5.7.25-TiDB-v6.5.12",
            "5.7.25-TiDB-v8.4.9",
            "5.7.25-TiDB-v8.5.0-alpha",
            "5.7.25-TiDB-None",
        ] {
            assert!(legacy(version), "{version}");
        }
        for version in [
            "5.7.25-TiDB-v8.5.0",
            "5.7.25-TiDB-v8.5.8",
            "8.0.11-TiDB-v9.0.0-alpha",
        ] {
            assert!(!legacy(version), "{version}");
        }
    }
    fn table() -> Table {
        let job: Value =
            serde_json::from_str(include_str!("../../../tests/fixtures/add-column-job.json"))
                .unwrap();
        let mut schema = job["binlog"]["TableInfo"].clone();
        schema["index_info"] = json!([{"id":9,"idx_name":{"O":"idx_v","L":"idx_v"},"idx_cols":[{"name":{"O":"v","L":"v"},"offset":1,"length":-1}],"state":5,"is_unique":false,"is_primary":false,"tp":1}]);
        Table::from_value(&schema, "test", "items").unwrap()
    }
    #[test]
    fn unrelated_invisible_indexes_do_not_hide_an_external_job() {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        let mut seed = schema["index_info"][0].clone();
        seed["id"] = 8.into();
        seed["idx_name"] = json!({"O":"seed","L":"seed"});
        seed["is_invisible"] = true.into();
        schema["index_info"].as_array_mut().unwrap().push(seed);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        assert_eq!(
            matching(
                &table,
                "ALTER TABLE test.items ADD INDEX idx_v(v)",
                &HashSet::from(["idx_v".to_owned()])
            )
            .unwrap(),
            ["idx_v"]
        );
    }
    #[test]
    fn index_visibility_is_semantic_and_is_scoped_to_each_operation() {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        schema["index_info"][0]["is_invisible"] = true.into();
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let wanted = HashSet::from(["idx_v".to_owned()]);
        for query in [
            "ALTER TABLE test.items ADD INDEX idx_v(v) INVISIBLE",
            "CREATE INDEX idx_v ON test.items(v) INVISIBLE",
            "ALTER TABLE test.items ADD INDEX idx_v(v) /*!80000 INVISIBLE */",
            "ALTER TABLE test.items ADD INDEX idx_v(v) /*T! INVISIBLE */",
            "ALTER TABLE test.items ADD INDEX idx_v(v) INVISIBLE, ALGORITHM=INPLACE, LOCK=NONE",
        ] {
            assert_eq!(
                matching(&table, query, &wanted).unwrap(),
                ["idx_v"],
                "{query}"
            );
        }
        for query in [
            "ALTER TABLE test.items ADD INDEX idx_v(v)",
            "ALTER TABLE test.items ADD INDEX idx_v(v) VISIBLE",
            "ALTER TABLE test.items ADD INDEX idx_v(v) COMMENT 'INVISIBLE'",
            "ALTER TABLE test.items ADD INDEX idx_v(v), ADD COLUMN c INT INVISIBLE",
        ] {
            assert!(matching(&table, query, &wanted).is_err(), "{query}");
        }
        let indexes = added("ALTER TABLE t ADD KEY a(v) INVISIBLE, ADD KEY b(v) VISIBLE").unwrap();
        assert!(indexes[0].invisible);
        assert!(!indexes[1].invisible);
        assert!(
            !added("ALTER TABLE t ADD KEY `INVISIBLE`(v) COMMENT 'INVISIBLE'").unwrap()[0]
                .invisible
        );
    }
    #[test]
    fn prefix_unique_and_hidden_expression_definitions_use_source_metadata() {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        schema["index_info"][0]["idx_cols"][0]["length"] = 3.into();
        schema["index_info"][0]["is_unique"] = true.into();
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let wanted = HashSet::from(["idx_v".to_owned()]);
        assert_eq!(
            matching(
                &table,
                "ALTER TABLE items ADD UNIQUE KEY idx_v(v(3))",
                &wanted
            )
            .unwrap(),
            ["idx_v"]
        );
        assert!(matching(&table, "ALTER TABLE items ADD KEY idx_v(v(3))", &wanted).is_err());
        assert!(matching(
            &table,
            "ALTER TABLE items ADD UNIQUE KEY idx_v(v(4))",
            &wanted
        )
        .is_err());
        schema["index_info"][0]["is_unique"] = false.into();
        schema["index_info"][0]["idx_cols"][0] =
            json!({"name":{"O":"_V$_idx_v_0","L":"_v$_idx_v_0"},"offset":2,"length":-1});
        let mut hidden = schema["cols"][1].clone();
        hidden["id"] = 99.into();
        hidden["offset"] = 2.into();
        hidden["name"] = json!({"O":"_V$_idx_v_0","L":"_v$_idx_v_0"});
        hidden["hidden"] = true.into();
        hidden["generated_expr_string"] = "lower(`v`)".into();
        schema["cols"].as_array_mut().unwrap().push(hidden);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        assert_eq!(
            matching(&table, "CREATE INDEX idx_v ON items ((LOWER(v)))", &wanted).unwrap(),
            ["idx_v"]
        );
        assert!(matching(&table, "CREATE INDEX idx_v ON items ((UPPER(v)))", &wanted).is_err());
        assert!(!added("ALTER TABLE t ADD KEY a(v) /* !80000 INVISIBLE */").unwrap()[0].invisible);
    }
    #[test]
    fn partial_predicates_survive_snapshot_alter_and_external_job_matching() {
        for field in ["condition_expr_string", "partial_condition_expr_string"] {
            check_partial_predicates(field);
        }
    }

    fn check_partial_predicates(field: &str) {
        let mut schema: Value = serde_json::from_str(&table().fingerprint).unwrap();
        schema["index_info"][0][field] = "`id` > 100".into();
        let table = Table::from_value(&schema, "test", "items").unwrap();
        let wanted = HashSet::from(["idx_v".to_owned()]);
        for query in [
            "ALTER TABLE items ADD INDEX idx_v(v) WHERE id>100",
            "CREATE INDEX idx_v ON items(v) WHERE (id>100)",
            "ALTER TABLE items ADD INDEX idx_v(v) WHERE id>100, ALGORITHM=INPLACE",
        ] {
            assert_eq!(
                matching(&table, query, &wanted).unwrap(),
                ["idx_v"],
                "{query}"
            );
        }
        for query in [
            "ALTER TABLE items ADD INDEX idx_v(v)",
            "ALTER TABLE items ADD INDEX idx_v(v) WHERE id>=100",
        ] {
            assert!(matching(&table, query, &wanted).is_err(), "{query}");
        }
        let create = table.create_sql(0).unwrap();
        assert_eq!(
            crate::expression::index_predicates(&create).unwrap()["idx_v"],
            crate::expression::parse("id>100").unwrap()
        );
        let mut before = schema.clone();
        before["index_info"] = json!([]);
        let before = Table::from_value(&before, "test", "items").unwrap();
        assert_eq!(
            matching(&table, &before.alter_sql(&table, 0, &[]).unwrap(), &wanted).unwrap(),
            ["idx_v"]
        );
        let indexes = added("ALTER TABLE items ADD INDEX a(v) WHERE id>100, ADD INDEX b(v) INVISIBLE WHERE v<>'INVISIBLE'").unwrap();
        assert!(!indexes[0].invisible);
        assert!(indexes[1].invisible);
        assert_eq!(
            indexes[0].predicate,
            Some(crate::expression::parse("id>100").unwrap())
        );
        assert_eq!(
            indexes[1].predicate,
            Some(crate::expression::parse("v<>'INVISIBLE'").unwrap())
        );
    }
    #[test]
    fn truncated_partial_index_sql_cannot_be_admitted_as_an_unconditional_index() {
        assert!(added("ALTER TABLE items ADD INDEX idx_v(v) WHERE").is_err());
        assert!(added("ALTER TABLE items ADD INDEX idx_v(v) WHERE;").is_err());
        assert!(added("ALTER TABLE items ADD INDEX idx_v(v) WHERE id>").is_err());
    }
    #[test]
    fn external_job_must_identify_the_missing_source_index_definition() {
        let table = table();
        let missing = HashSet::from(["idx_v".to_owned()]);
        assert_eq!(
            matching(
                &table,
                "/* old producer */ ALTER TABLE test.items ADD KEY `IDX_V` (`V`)",
                &missing
            )
            .unwrap(),
            ["idx_v"]
        );
        assert_eq!(
            matching(&table, "ALTER TABLE test.items ADD INDEX(v)", &missing).unwrap(),
            ["idx_v"]
        );
        for query in [
            "ALTER TABLE test.items ADD UNIQUE INDEX idx_v(v)",
            "ALTER TABLE test.items ADD INDEX other(v)",
            "ALTER TABLE test.items ADD INDEX idx_v(id)",
            "ALTER TABLE test.items ADD INDEX idx_v(v(3))",
            "ALTER TABLE test.items ADD INDEX idx_v(v), ADD COLUMN other INT",
        ] {
            assert!(matching(&table, query, &missing).is_err(), "{query}");
        }
        assert!(matching(
            &table,
            "ALTER TABLE test.items ADD INDEX idx_v(v)",
            &HashSet::new()
        )
        .is_err());
        let mut schema: Value = serde_json::from_str(&table.fingerprint).unwrap();
        let mut duplicate = schema["index_info"][0].clone();
        duplicate["id"] = 10.into();
        duplicate["idx_name"] = json!({"O":"second","L":"second"});
        schema["index_info"].as_array_mut().unwrap().push(duplicate);
        let table = Table::from_value(&schema, "test", "items").unwrap();
        assert!(matching(
            &table,
            "ALTER TABLE test.items ADD INDEX(v)",
            &HashSet::from(["idx_v".to_owned(), "second".to_owned()])
        )
        .is_err());
    }
    #[test]
    fn index_expression_identity_preserves_literals_and_normalizes_identifiers() {
        let a = added("ALTER TABLE t ADD KEY idx ((LOWER(`V`)))").unwrap();
        let b = added("ALTER TABLE t ADD INDEX idx ((lower(v)))").unwrap();
        assert_eq!(a, b);
        assert_ne!(
            added("CREATE INDEX idx ON t ((concat(v,'A')))").unwrap(),
            added("CREATE INDEX idx ON t ((concat(v,'a')))").unwrap()
        );
    }
}

#[cfg(test)]
mod global_index_tests {
    use super::*;
    #[test]
    fn native_global_adoption_requires_exact_index_scope() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/global-partition-index-cases.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let table =
                Table::from_value(&case["after_info"], "test", case["name"].as_str().unwrap())
                    .unwrap();
            let missing = HashSet::from(["global_v".to_owned()]);
            let query = case["alter"].as_str().unwrap();
            assert_eq!(matching(&table, query, &missing).unwrap(), ["global_v"]);
            let local = query.strip_suffix(" global").unwrap();
            assert!(matching(&table, local, &missing).is_err());
            assert_eq!(
                matching(
                    &table,
                    &format!("{local} /*T![global_index] GLOBAL */"),
                    &missing
                )
                .unwrap(),
                ["global_v"]
            );
        }
        let parsed = added("ALTER TABLE t ADD INDEX gb(b) GLOBAL, ADD INDEX local_b(b)").unwrap();
        assert!(parsed[0].global);
        assert!(!parsed[1].global);
        for query in [
            "ALTER TABLE t ADD INDEX `GLOBAL`(b)",
            "ALTER TABLE t ADD INDEX gb(b) WHERE b>'GLOBAL'",
        ] {
            assert!(!added(query).unwrap()[0].global);
        }
    }
}
