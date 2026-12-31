//! Views carry DDL metadata, but never own row ranges or replication keys.
use crate::compat::collections::{BTreeMap, BTreeSet};
use crate::{
    codec::{quote, Table},
    ddl::Ddl,
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlparser::{
    ast::{
        Expr, Ident, Query, Select, Spanned, Statement, TableFactor, TableWithJoins, VisitMut,
        VisitorMut,
    },
    dialect::MySqlDialect,
    keywords::Keyword,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};
use sqlx::{MySqlConnection, Row};
use std::ops::ControlFlow;

// TiDB's stored SELECT wraps individual table operands as well as joins.
// Delegate all MySQL behavior and retain token spans for name projection.
sqlparser::derive_dialect!(ViewDialect, MySqlDialect, preserve_type_id = true, overrides = {
    supports_parens_around_table_factor = true,
});

pub(crate) fn is_view(job: &Value) -> bool {
    matches!(job["type"].as_u64(), Some(21 | 24))
}

pub(crate) fn baseline(db: &str, info: Value) -> Result<Value> {
    let name = info["name"]["O"]
        .as_str()
        .context("missing baseline view name")?
        .to_owned();
    let mut query =
        "CREATE ALGORITHM=UNDEFINED SQL SECURITY DEFINER VIEW baseline AS SELECT 1".to_owned();
    if info["view"]["view_checkoption"] == 0 {
        query += " WITH LOCAL CHECK OPTION";
    }
    Ok(
        serde_json::json!({"type":21,"schema_name":db,"table_name":name,"_ticdc_rs_baseline_view":true,
        "query":query,
        "binlog":{"TableInfo":info},"sql_mode":0}),
    )
}

pub(crate) fn name(job: &Value) -> Result<(&str, &str)> {
    Ok((
        job["schema_name"]
            .as_str()
            .context("missing view database")?,
        job["table_name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| job["binlog"]["TableInfo"]["name"]["O"].as_str())
            .context("missing view name")?,
    ))
}

fn tokens(sql: &str) -> Result<Vec<Token>> {
    Ok(Tokenizer::new(&MySqlDialect {}, sql)
        .with_unescape(false)
        .tokenize()?
        .into_iter()
        .filter(|t| !matches!(t, Token::Whitespace(_) | Token::SemiColon))
        .collect())
}
fn word(t: &Token, keyword: Keyword) -> bool {
    matches!(t, Token::Word(w) if w.quote_style.is_none() && w.keyword == keyword)
}

fn definer(header: &[Token]) -> Option<bool> {
    header
        .windows(2)
        .position(|w| word(&w[0], Keyword::DEFINER) && w[1] == Token::Eq)
        .map(|i| {
            header
                .get(i + 2)
                .is_some_and(|t| word(t, Keyword::CURRENT_USER))
        })
}

pub(crate) fn query(job: &Value) -> Result<String> {
    let (db, name) = name(job)?;
    let qualified = format!("{}.{}", quote(db), quote(name));
    if job["type"] == 24 {
        return Ok(format!("DROP VIEW {qualified}"));
    }
    ensure!(job["type"] == 21, "not a view DDL");
    let view = &job["binlog"]["TableInfo"]["view"];
    let select = view["view_select"]
        .as_str()
        .filter(|s| !s.is_empty())
        .context("missing stored view SELECT")?;
    let input = tokens(job["query"].as_str().context("missing view DDL query")?)?;
    let boundary = input
        .iter()
        .position(|t| word(t, Keyword::VIEW))
        .context("missing VIEW keyword")?;
    let header = &input[..boundary];
    let mut query = if header.first().is_some_and(|t| word(t, Keyword::ALTER)) {
        "ALTER ".to_owned()
    } else if header
        .windows(2)
        .any(|w| word(&w[0], Keyword::OR) && word(&w[1], Keyword::REPLACE))
    {
        "CREATE OR REPLACE ".to_owned()
    } else {
        "CREATE ".to_owned()
    };
    if header.iter().any(|t| word(t, Keyword::ALGORITHM)) {
        query += match view["view_algorithm"]
            .as_u64()
            .context("missing view algorithm")?
        {
            0 => "ALGORITHM=UNDEFINED ",
            1 => "ALGORITHM=MERGE ",
            2 => "ALGORITHM=TEMPTABLE ",
            _ => anyhow::bail!("invalid view algorithm"),
        };
    }
    if definer(header) == Some(true) {
        query += "DEFINER=CURRENT_USER ";
    } else if definer(header) == Some(false) {
        let definer = &view["view_definer"];
        query += &format!(
            "DEFINER={}@{} ",
            quote(
                definer["Username"]
                    .as_str()
                    .context("missing view definer user")?
            ),
            quote(
                definer["Hostname"]
                    .as_str()
                    .context("missing view definer host")?
            )
        );
    }
    if header
        .windows(2)
        .any(|w| word(&w[0], Keyword::SQL) && word(&w[1], Keyword::SECURITY))
    {
        query += match view["view_security"]
            .as_u64()
            .context("missing view security")?
        {
            0 => "SQL SECURITY DEFINER ",
            1 => "SQL SECURITY INVOKER ",
            _ => anyhow::bail!("invalid view security"),
        };
    }
    query += &format!("VIEW {qualified}");
    if let Some(columns) = view["view_cols"].as_array().filter(|a| !a.is_empty()) {
        let columns = columns
            .iter()
            .map(|c| {
                c["O"]
                    .as_str()
                    .map(quote)
                    .context("missing view column name")
            })
            .collect::<Result<Vec<_>>>()?;
        query += &format!(" ({})", columns.join(","));
    }
    // Stored SELECTs use ordinary MySQL escaping, independently of the source
    // session's NBE mode. Preserve their resolved source references and literals.
    query += &format!(" AS {}", qualify_select(select)?);
    if input.len() >= 3
        && word(&input[input.len() - 2], Keyword::CHECK)
        && word(&input[input.len() - 1], Keyword::OPTION)
    {
        query += match view["view_checkoption"]
            .as_u64()
            .context("missing view check option")?
        {
            0 => " WITH LOCAL CHECK OPTION",
            1 => " WITH CASCADED CHECK OPTION",
            _ => anyhow::bail!("invalid view check option"),
        };
    }
    Ok(query)
}

pub(crate) fn prepare(job: &Value, ts: u64) -> Result<Ddl> {
    let (db, name) = name(job)?;
    Ok(Ddl {
        ts,
        job: job.clone(),
        target_job: None,
        table: Table::absent(db, name),
        query: query(job)?,
        sql_mode: job["sql_mode"].as_u64().unwrap_or(0) & !(1 << 20),
        renamed_from: None,
    })
}

pub(crate) fn ordered(views: &[Value]) -> Result<Vec<&Value>> {
    let keys = views
        .iter()
        .map(|v| name(v).map(|(d, n)| (d.to_lowercase(), n.to_lowercase())))
        .collect::<Result<Vec<_>>>()?;
    let mut pending = Vec::new();
    for (i, view) in views.iter().enumerate() {
        let query = select(
            view["binlog"]["TableInfo"]["view"]["view_select"]
                .as_str()
                .context("missing baseline view SELECT")?,
        )?;
        let references = crate::sql_ast::relations(query.as_ref());
        pending.push((
            i,
            references
                .into_iter()
                .filter_map(|relation| {
                    let [db, name] = relation.0.as_slice() else {
                        return None;
                    };
                    let (Some(db), Some(name)) = (db.as_ident(), name.as_ident()) else {
                        return None;
                    };
                    Some((db.value.to_lowercase(), name.value.to_lowercase()))
                })
                .filter_map(|key| keys.iter().position(|k| k == &key))
                .collect::<Vec<_>>(),
        ));
    }
    let mut result = Vec::new();
    while !pending.is_empty() {
        let next = pending
            .iter()
            .position(|(_, dependencies)| dependencies.iter().all(|d| result.contains(d)))
            .context("cyclic view dependencies")?;
        result.push(pending.remove(next).0);
    }
    Ok(result.into_iter().map(|i| &views[i]).collect())
}

// TiDB's stored SELECT and MySQL SHOW CREATE use different optional column
// qualifiers. Resolve unambiguous columns against target table metadata;
// nested scopes can resolve correlated references to the matching outer input.
type Columns = BTreeMap<Vec<String>, Vec<String>>;
struct Relation {
    path: Vec<Ident>,
    columns: Option<Vec<String>>,
}
#[derive(Default)]
struct Scope {
    bindings: BTreeMap<String, Option<Vec<Ident>>>,
    relations: Vec<Relation>,
}
impl Scope {
    fn table(&mut self, table: &TableFactor, columns: &Columns) {
        let (alias, name) = match table {
            TableFactor::Table { name, alias, .. } => (alias.as_ref(), Some(name)),
            TableFactor::Derived { alias, .. } => (alias.as_ref(), None),
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                self.join(table_with_joins, columns);
                return;
            }
            _ => return,
        };
        let names = name.map(|n| {
            n.0.iter()
                .filter_map(|p| p.as_ident())
                .map(|p| p.value.to_lowercase())
                .collect::<Vec<_>>()
        });
        let owned = names.as_ref().and_then(|n| columns.get(n)).cloned();
        let path = if let Some(alias) = alias {
            vec![alias.name.clone()]
        } else if let Some(name) = name {
            name.0
                .iter()
                .filter_map(|p| p.as_ident().cloned())
                .collect()
        } else {
            return;
        };
        if let Some(last) = path.last() {
            self.bindings
                .entry(last.value.to_lowercase())
                .and_modify(|v| *v = None)
                .or_insert_with(|| Some(path.clone()));
            self.relations.push(Relation {
                path,
                columns: owned,
            });
        }
    }
    fn join(&mut self, table: &TableWithJoins, columns: &Columns) {
        self.table(&table.relation, columns);
        for join in &table.joins {
            self.table(&join.relation, columns);
        }
    }
}
#[derive(Default)]
struct Qualify {
    scopes: Vec<Scope>,
    derived_parents: Vec<Scope>,
    columns: Columns,
    insertions: Vec<(sqlparser::tokenizer::Location, String)>,
}
impl VisitorMut for Qualify {
    type Break = ();
    fn pre_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
        let mut scope = Scope::default();
        for table in &select.from {
            scope.join(table, &self.columns);
        }
        self.scopes.push(scope);
        ControlFlow::Continue(())
    }
    fn post_visit_select(&mut self, _: &mut Select) -> ControlFlow<()> {
        self.scopes.pop();
        ControlFlow::Continue(())
    }
    fn pre_visit_table_factor(&mut self, table: &mut TableFactor) -> ControlFlow<()> {
        if let TableFactor::Derived {
            lateral, subquery, ..
        } = table
        {
            // Derived queries can correlate to outer SELECTs. Only LATERAL
            // can also see inputs to its left in the immediately enclosing FROM.
            if let Some(parent) = self.scopes.pop() {
                let mut visible = Scope::default();
                if *lateral {
                    let start = subquery.span().start;
                    for relation in &parent.relations {
                        if let Some(name) = relation.path.last().filter(|id| id.span.start < start)
                        {
                            visible
                                .bindings
                                .insert(name.value.to_lowercase(), Some(relation.path.clone()));
                            visible.relations.push(Relation {
                                path: relation.path.clone(),
                                columns: relation.columns.clone(),
                            });
                        }
                    }
                }
                self.derived_parents.push(parent);
                self.scopes.push(visible);
            }
        }
        ControlFlow::Continue(())
    }
    fn post_visit_table_factor(&mut self, table: &mut TableFactor) -> ControlFlow<()> {
        if matches!(table, TableFactor::Derived { .. }) {
            if let Some(parent) = self.derived_parents.pop() {
                self.scopes.pop();
                self.scopes.push(parent);
            }
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        match expr {
            Expr::Identifier(column) => {
                for scope in self.scopes.iter().rev() {
                    let name = column.value.to_lowercase();
                    let owners = scope
                        .relations
                        .iter()
                        .filter(|r| r.columns.as_ref().is_some_and(|cols| cols.contains(&name)))
                        .collect::<Vec<_>>();
                    let unknown = scope.relations.iter().any(|r| r.columns.is_none());
                    let owner = if owners.len() == 1 && !unknown {
                        Some(owners[0])
                    } else if unknown && scope.relations.len() == 1 {
                        scope.relations.first()
                    } else {
                        None
                    };
                    if let Some(owner) = owner {
                        let mut path = owner.path.clone();
                        path.push(column.clone());
                        *expr = Expr::CompoundIdentifier(path);
                        break;
                    }
                    if !owners.is_empty() || unknown {
                        break;
                    }
                    // No local input has this column: the next outer SELECT
                    // can own a correlated reference.
                }
            }
            Expr::CompoundIdentifier(path) if path.len() == 2 => {
                for scope in self.scopes.iter().rev() {
                    if let Some(binding) = scope.bindings.get(&path[0].value.to_lowercase()) {
                        if let Some(table) = binding {
                            if table.len() == 2 {
                                self.insertions.push((
                                    path[0].span.start,
                                    format!("{}.", quote(&table[0].value)),
                                ));
                            }
                            let mut full = table.clone();
                            full.push(path[1].clone());
                            *path = full;
                        }
                        break;
                    }
                }
            }
            _ => (),
        }
        ControlFlow::Continue(())
    }
}
fn select(sql: &str) -> Result<Box<Query>> {
    let mut statements = Parser::parse_sql(&ViewDialect::new(), sql)?;
    ensure!(statements.len() == 1, "view definition must be one SELECT");
    let Statement::Query(query) = statements.remove(0) else {
        anyhow::bail!("view definition is not a SELECT");
    };
    Ok(query)
}
pub(crate) fn qualify_select(sql: &str) -> Result<String> {
    let mut query = select(sql)?;
    let mut qualifier = Qualify::default();
    let _ = query.visit(&mut qualifier);
    let mut insertions = Vec::new();
    for (location, text) in qualifier.insertions {
        let (mut line, mut column) = (1, 1);
        let offset = sql
            .char_indices()
            .find_map(|(i, c)| {
                if (line, column) == (location.line, location.column) {
                    return Some(i);
                }
                if c == '\n' {
                    line += 1;
                    column = 1;
                } else {
                    column += 1;
                }
                None
            })
            .context("view column qualifier has an invalid source span")?;
        insertions.push((offset, text));
    }
    insertions.sort();
    insertions.dedup();
    let mut result = sql.to_owned();
    for (offset, text) in insertions.into_iter().rev() {
        result.insert_str(offset, &text);
    }
    Ok(result)
}
fn canonical(sql: &str, charset: &str, columns: Columns) -> Result<Query> {
    struct EnclosingJoin;
    impl VisitorMut for EnclosingJoin {
        type Break = ();
        fn post_visit_table_factor(&mut self, table: &mut TableFactor) -> ControlFlow<()> {
            let alias = match table {
                TableFactor::Table { alias, .. }
                | TableFactor::Derived { alias, .. }
                | TableFactor::NestedJoin { alias, .. } => alias,
                _ => return ControlFlow::Continue(()),
            };
            if let Some(alias) = alias {
                // AS is optional display syntax. Its presence is recorded in
                // the generic AST, independently of the binding's identity.
                alias.explicit = false;
            }
            ControlFlow::Continue(())
        }
        fn post_visit_select(&mut self, select: &mut Select) -> ControlFlow<()> {
            for from in &mut select.from {
                // MySQL wraps the complete FROM join in parentheses. Removing
                // that outer wrapper preserves the join tree; flattening a
                // joined operand could change outer-join semantics or scope.
                while from.joins.is_empty() {
                    let TableFactor::NestedJoin {
                        table_with_joins,
                        alias: None,
                    } = &from.relation
                    else {
                        break;
                    };
                    *from = *table_with_joins.clone();
                }
            }
            ControlFlow::Continue(())
        }
    }
    struct LiteralCharset {
        name: String,
        prefixed: usize,
    }
    impl VisitorMut for LiteralCharset {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if matches!(expr, Expr::Prefixed { .. }) {
                self.prefixed += 1;
            }
            ControlFlow::Continue(())
        }
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if matches!(expr, Expr::Prefixed { .. }) {
                self.prefixed -= 1;
            } else if self.prefixed == 0
                && matches!(expr,Expr::Value(v) if matches!(v.value,sqlparser::ast::Value::SingleQuotedString(_)))
            {
                *expr = Expr::Prefixed {
                    prefix: Ident::new(format!("_{}", self.name)),
                    value: Box::new(expr.clone()),
                };
            }
            ControlFlow::Continue(())
        }
    }
    let mut query = select(sql)?;
    let _ = query.visit(&mut EnclosingJoin);
    let _ = query.visit(&mut Qualify {
        columns,
        ..Default::default()
    });
    // MySQL SHOW CREATE omits the introducer for a literal in the view's
    // recorded client charset. Keep other explicit charsets distinguishable.
    let _ = query.visit(&mut LiteralCharset {
        name: charset.to_ascii_lowercase(),
        prefixed: 0,
    });
    Ok(crate::expression::normalize_query(*query))
}

async fn columns(down: &mut MySqlConnection, definitions: &[&str]) -> Result<Columns> {
    let mut tables = BTreeSet::new();
    for definition in definitions {
        let query = select(definition)?;
        let _ = sqlparser::ast::visit_relations(&query, |name| {
            if let [db, table] = name.0.as_slice() {
                if let (Some(db), Some(table)) = (db.as_ident(), table.as_ident()) {
                    tables.insert(vec![db.value.to_lowercase(), table.value.to_lowercase()]);
                }
            }
            ControlFlow::<()>::Continue(())
        });
    }
    let mut result = Columns::new();
    for table in tables {
        let names: Vec<String>=sqlx::query_scalar("SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns WHERE LOWER(TABLE_SCHEMA)=? AND LOWER(TABLE_NAME)=? ORDER BY ORDINAL_POSITION")
            .bind(&table[0]).bind(&table[1]).fetch_all(&mut *down).await?;
        if !names.is_empty() {
            result.insert(table, names.into_iter().map(|n| n.to_lowercase()).collect());
        }
    }
    Ok(result)
}

pub(crate) async fn validate(down: &mut MySqlConnection, job: &Value) -> Result<()> {
    let (db, name) = name(job)?;
    if job["type"] == 24 {
        let count: u64 = sqlx::query_scalar("SELECT CAST(COUNT(*) AS UNSIGNED) FROM information_schema.tables WHERE BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=?")
            .bind(db).bind(name).fetch_one(down).await?;
        ensure!(count == 0, "dropped view still exists downstream");
    } else {
        let rows = sqlx::query("SELECT CAST(VIEW_DEFINITION AS CHAR) AS definition,CAST(SECURITY_TYPE AS CHAR) AS security,CAST(DEFINER AS CHAR) AS definer,CAST(CHECK_OPTION AS CHAR) AS check_option,CAST(CHARACTER_SET_CLIENT AS CHAR) AS client_charset FROM information_schema.views WHERE BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=?")
            .bind(db).bind(name).fetch_all(&mut *down).await?;
        ensure!(rows.len() == 1, "target view is missing or ambiguous");
        let select = job["binlog"]["TableInfo"]["view"]["view_select"]
            .as_str()
            .context("missing view SELECT")?;
        let actual = rows[0].try_get::<&str, _>("definition")?;
        let columns = columns(down, &[select, actual]).await?;
        ensure!(
            canonical(
                select,
                job["binlog"]["TableInfo"]["charset"]
                    .as_str()
                    .unwrap_or("utf8mb4"),
                columns.clone()
            )? == canonical(
                actual,
                rows[0].try_get::<&str, _>("client_charset")?,
                columns
            )?,
            "view SELECT definition differs from source metadata"
        );
        let expected = if job["binlog"]["TableInfo"]["view"]["view_security"] == 1 {
            "INVOKER"
        } else {
            "DEFINER"
        };
        ensure!(
            rows[0].try_get::<&str, _>("security")? == expected,
            "view security differs from source metadata"
        );
        let expected_query = query(job)?;
        let input = tokens(&expected_query)?;
        let end = input
            .iter()
            .position(|t| word(t, Keyword::VIEW))
            .context("missing view header")?;
        let header = &input[..end];
        if let Some(current) = definer(header) {
            let expected = if current {
                sqlx::query_scalar::<_, String>("SELECT CURRENT_USER()")
                    .fetch_one(&mut *down)
                    .await?
            } else {
                let definer = &job["binlog"]["TableInfo"]["view"]["view_definer"];
                format!(
                    "{}@{}",
                    definer["Username"]
                        .as_str()
                        .context("missing view definer")?,
                    definer["Hostname"]
                        .as_str()
                        .context("missing view definer host")?
                )
            };
            ensure!(
                rows[0].try_get::<&str, _>("definer")? == expected,
                "view definer differs from source DDL"
            );
        }
        if input.len() >= 3 && word(&input[input.len() - 1], Keyword::OPTION) {
            let expected = if job["binlog"]["TableInfo"]["view"]["view_checkoption"] == 0 {
                "LOCAL"
            } else {
                "CASCADED"
            };
            ensure!(
                rows[0].try_get::<&str, _>("check_option")? == expected,
                "view check option differs from source DDL"
            );
        }
        if header.iter().any(|t| word(t, Keyword::ALGORITHM)) {
            let actual = sqlx::query(&format!("SHOW CREATE VIEW {}.{}", quote(db), quote(name)))
                .fetch_one(&mut *down)
                .await?;
            let actual = tokens(actual.try_get::<&str, _>(1)?)?;
            let algorithm = |tokens: &[Token]| {
                tokens
                    .windows(3)
                    .find(|w| word(&w[0], Keyword::ALGORITHM) && w[1] == Token::Eq)
                    .map(|w| w[2].to_string().to_ascii_uppercase())
            };
            ensure!(
                algorithm(header) == algorithm(&actual),
                "view algorithm differs from source DDL"
            );
        }
    }
    Ok(())
}

pub(crate) async fn validate_catalog(
    down: &mut MySqlConnection,
    job: &Value,
    snapshot: bool,
    rules: &crate::table_route::Spec,
) -> Result<()> {
    // Native preloaded mode does not copy or require an existing source view.
    // Once a live view DDL is observed, its result is always validated.
    if snapshot || job["_ticdc_rs_baseline_view"] != true {
        crate::schema_ddl::prepare_routed(job, 1, rules)?
            .validate_result(down)
            .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn canonical(sql: &str) -> Result<Query> {
        super::canonical(sql, "utf8mb4", Columns::new())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_deep_union_views_parse_on_a_runtime_worker_stack() {
        tokio::spawn(async {
            let jobs: Vec<Value> = serde_json::from_str(include_str!(
                "../../tests/fixtures/view-deep-union-jobs.json"
            ))
            .unwrap();
            assert_eq!(jobs.len(), 2);
            let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst"}]}})).unwrap();
            for job in &jobs {
                let ddl = prepare(job, 100).unwrap();
                assert!(ddl.query.contains("UNION ALL"));
                let packet = crate::debezium::ddl(
                    &ddl.table.db,
                    &ddl.table.name,
                    100,
                    21,
                    crate::schema_ddl::mq_query(&ddl),
                    Some(&job["binlog"]["TableInfo"]),
                    None,
                    &crate::debezium::Config::default(),
                    0,
                )
                .unwrap();
                assert!(packet.is_some());
                let projected = crate::schema_ddl::prepare_routed(job, 100, &rules).unwrap();
                assert!(projected.query.contains("`test_dst`."));
                assert!(!projected.query.contains("`test`."));
            }
            assert_eq!(ordered(&jobs).unwrap().len(), 2);
        })
        .await
        .unwrap();
    }

    #[test]
    fn real_stored_union_view_keeps_parenthesized_table_operands_and_routes() {
        let job: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/view-parenthesized-job.json"
        ))
        .unwrap();
        let stored = job["binlog"]["TableInfo"]["view"]["view_select"]
            .as_str()
            .unwrap();
        let unwrapped = stored
            .replace("(`test`.`MBR_POL_PERMS`)", "`test`.`MBR_POL_PERMS`")
            .replace("(`test`.`MBR_ENTRIES`)", "`test`.`MBR_ENTRIES`");
        assert_ne!(stored, unwrapped);
        assert_eq!(canonical(stored).unwrap(), canonical(&unwrapped).unwrap());
        let ddl = prepare(&job, 100).unwrap();
        assert!(ddl.query.contains("((`test`.`MBR_POL_PERMS`) JOIN"));
        assert!(ddl.query.contains("`test`.`MBR_POL_PERMS`.`ENTRY_ID_P1`"));
        assert!(ddl.query.contains("UNION ALL"));
        assert_eq!(ordered(std::slice::from_ref(&job)).unwrap().len(), 1);
        let native: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/debezium-primary-native.json"
        ))
        .unwrap();
        let native = native["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["label"] == "actual-parenthesized-union-view")
            .unwrap();
        let native_select = native["query"]
            .as_str()
            .unwrap()
            .split_once(" AS ")
            .unwrap()
            .1;
        assert_eq!(
            canonical(&qualify_select(stored).unwrap()).unwrap(),
            canonical(native_select).unwrap()
        );
        let rules = crate::table_route::Spec::from_replica(&serde_json::json!({"sink":{"dispatchers":[{"matcher":["*.*"],"target-schema":"{schema}_dst","target-table":"{table}_r"}]}})).unwrap();
        let projected = crate::schema_ddl::prepare_routed(&job, 100, &rules).unwrap();
        assert!(projected.query.contains("`test_dst`.`MBR_POL_PERMS_r`"));
        assert!(projected.query.contains("`test_dst`.`MBR_ENTRIES_r`"));
        assert!(!projected.query.contains("`test`."));
        assert_eq!(projected.job, job);
    }
    #[test]
    fn real_cross_schema_jobs_use_stored_select_without_rebinding_to_the_view_database() {
        let jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        for job in jobs {
            let ddl = prepare(&job, 100).unwrap();
            assert!(ddl.query.contains("`common_1`."));
            assert!(!ddl.query.contains("DEFINER="));
            assert!(canonical(
                job["binlog"]["TableInfo"]["view"]["view_select"]
                    .as_str()
                    .unwrap()
            )
            .is_ok());
        }
    }
    #[test]
    fn qualifiers_are_scoped_and_do_not_hide_predicate_or_join_drift() {
        assert_eq!(
            canonical("SELECT id AS id FROM source.users WHERE id>2").unwrap(),
            canonical("SELECT source.users.id AS id FROM source.users WHERE source.users.id>2")
                .unwrap()
        );
        let q = "SELECT a.id AS id FROM s.users a JOIN s.users b ON a.id=b.id WHERE a.id>2";
        assert_ne!(
            canonical(q).unwrap(),
            canonical(&q.replace("a.id>2", "b.id>2")).unwrap()
        );
        let q =
            "SELECT a.id AS id FROM s.users a WHERE EXISTS(SELECT 1 FROM s.users a WHERE a.id>2)";
        assert_ne!(
            canonical(q).unwrap(),
            canonical(&q.replace("a.id>2", "a.id>3")).unwrap()
        );
    }

    #[test]
    fn mysql_complete_join_wrappers_preserve_operands_aliases_and_predicates() {
        let source = "SELECT a.id AS id,b.v AS v FROM dst.a AS a JOIN extra.b AS b ON a.id=b.id";
        let mysql = "select a.id AS id,b.v AS v from (dst.a a join extra.b b on((a.id=b.id)))";
        assert_eq!(canonical(source).unwrap(), canonical(mysql).unwrap());
        assert_eq!(
            canonical("SELECT q.id AS id FROM (SELECT id AS id FROM s.a) AS q").unwrap(),
            canonical("SELECT q.id AS id FROM (SELECT id AS id FROM s.a) q").unwrap()
        );
        assert_ne!(
            canonical(source).unwrap(),
            canonical(&mysql.replace("a.id=b.id", "a.id=b.v")).unwrap()
        );
        let right =
            "SELECT a.id AS id FROM s.a a LEFT JOIN (s.b b JOIN s.c c ON b.id=c.id) ON a.id=b.id";
        let left =
            "SELECT a.id AS id FROM (s.a a LEFT JOIN s.b b ON a.id=b.id) JOIN s.c c ON b.id=c.id";
        assert_ne!(canonical(right).unwrap(), canonical(left).unwrap());
        assert_ne!(
            canonical("SELECT a.id AS id FROM (s.a a JOIN s.b b ON a.id=b.id) AS q").unwrap(),
            canonical("SELECT a.id AS id FROM s.a a JOIN s.b b ON a.id=b.id").unwrap()
        );
    }

    #[test]
    fn explicit_options_and_current_user_survive_metadata_projection() {
        let mut jobs: Vec<Value> =
            serde_json::from_str(include_str!("../../tests/fixtures/view-ddl-jobs.json")).unwrap();
        let job = &mut jobs[1];
        job["query"] = serde_json::json!("CREATE OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER VIEW unused AS SELECT 1 WITH LOCAL CHECK OPTION");
        let view = &mut job["binlog"]["TableInfo"]["view"];
        view["view_algorithm"] = serde_json::json!(1);
        view["view_security"] = serde_json::json!(1);
        view["view_checkoption"] = serde_json::json!(0);
        let query = query(job).unwrap();
        assert!(query.starts_with("CREATE OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER VIEW `common`.`v`"));
        assert!(query.contains("FROM `common_1`.`users`"));
        assert!(query.ends_with("WITH LOCAL CHECK OPTION"));
        let snapshot = baseline("common", job["binlog"]["TableInfo"].clone()).unwrap();
        assert!(super::query(&snapshot)
            .unwrap()
            .ends_with("WITH LOCAL CHECK OPTION"));
    }

    #[test]
    fn literal_charset_canonicalization_preserves_charset_sensitive_differences() {
        assert_eq!(
            canonical(r"SELECT _utf8mb4'quote''s\\tail' AS v").unwrap(),
            canonical(r"SELECT 'quote\'s\\tail' AS v").unwrap()
        );
        assert_ne!(
            canonical("SELECT CHARSET(_latin1'a') AS v").unwrap(),
            canonical("SELECT CHARSET('a') AS v").unwrap()
        );
        assert_ne!(
            canonical("SELECT _binary'a' AS v").unwrap(),
            canonical("SELECT 'a' AS v").unwrap()
        );
    }
}
