//! DML transport within the checkpoint owner's existing SQL transaction.
use crate::{
    codec::{Column, Table},
    sql_batch::{Kind, Row},
};
use anyhow::{ensure, Context, Result};
use sqlx::{Arguments, MySqlConnection, Row as _};

#[cfg(test)]
include!("inline_tests.rs");

#[cfg(test)]
#[path = "native_writer_observer.rs"]
pub(crate) mod native_writer_observer;

pub(crate) const MAX_TRANSACTION_DISPATCHERS: u32 = 4;

const OPTIONS: [(&str, &str); 2] = [
    ("multi-stmt-enable", "enable_multi_statement"),
    ("cache-prep-stmts", "enable_cache_prepared_statement"),
];
pub(crate) fn option(key: &str) -> bool {
    matches!(key, "worker-count" | "transaction-dispatcher-count")
        || OPTIONS.iter().any(|(k, _)| *k == key)
}
pub(crate) fn native_key(key: &str) -> bool {
    key == "worker_count" || OPTIONS.iter().any(|(_, k)| *k == key)
}
pub(crate) fn project(
    url: &mut reqwest::Url,
    raw: &crate::go_uri::Uri,
    replica: &serde_json::Value,
) {
    if raw.get("worker-count").is_empty() {
        if let Some(value) = replica["sink"]["mysql_config"]["worker_count"].as_i64() {
            // Native URI values are clamped, while an explicit replica pointer
            // retains its value and suppresses the downstream default.
            url.query_pairs_mut()
                .append_pair("__ticdc_rs_mysql_worker-count", &value.to_string());
        }
    }
    for (key, field) in OPTIONS {
        if raw.get(key).is_empty() {
            if let Some(value) = replica["sink"]["mysql_config"][field].as_bool() {
                // URL.Values.Get uses the first occurrence. An empty URI
                // option leaves the merged replica value in force.
                let pairs = url
                    .query_pairs()
                    .filter(|(name, _)| name != key)
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect::<Vec<_>>();
                url.set_query(None);
                url.query_pairs_mut().extend_pairs(pairs);
                url.query_pairs_mut()
                    .append_pair(key, if value { "true" } else { "false" });
            }
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Spec {
    pub multi: bool,
    pub cache: bool,
    pub(crate) workers: Option<u64>,
    pub(crate) transaction_dispatchers: u32,
    deadlines: crate::sql_timeout::Spec,
}
impl Default for Spec {
    fn default() -> Self {
        Self {
            multi: true,
            cache: true,
            workers: None,
            transaction_dispatchers: MAX_TRANSACTION_DISPATCHERS,
            deadlines: crate::sql_timeout::Spec::default(),
        }
    }
}
impl Spec {
    pub fn parse(uri: &str) -> Result<Self> {
        let deadlines = crate::sql_timeout::Spec::parse(uri)?;
        let uri = crate::go_uri::Uri::parse(uri)?;
        fn boolean(raw: &[u8]) -> Result<bool> {
            match raw {
                b"" | b"1" | b"t" | b"T" | b"TRUE" | b"true" | b"True" => Ok(true),
                b"0" | b"f" | b"F" | b"FALSE" | b"false" | b"False" => Ok(false),
                _ => anyhow::bail!("invalid SQL transport boolean"),
            }
        }
        let workers = if uri.get("worker-count").is_empty() {
            let value = uri.get("__ticdc_rs_mysql_worker-count");
            if value.is_empty() {
                None
            } else {
                let value = std::str::from_utf8(value)?.parse::<i64>()?;
                ensure!(value > 0, "invalid configured SQL worker-count");
                Some(value as u64)
            }
        } else {
            let value = std::str::from_utf8(uri.get("worker-count"))?.parse::<i64>()?;
            ensure!(value > 0, "invalid SQL worker-count");
            Some(value.min(1024) as u64)
        };
        let transaction_dispatchers = match uri.get("transaction-dispatcher-count") {
            b"" => MAX_TRANSACTION_DISPATCHERS,
            value => {
                ensure!(
                    crate::sorter::SORTER_TXN,
                    "transaction-dispatcher-count requires sorter-txn"
                );
                let count = std::str::from_utf8(value)?
                    .parse::<u32>()
                    .context("invalid transaction-dispatcher-count")?;
                ensure!(
                    (1..=MAX_TRANSACTION_DISPATCHERS).contains(&count),
                    "transaction-dispatcher-count must be between 1 and {MAX_TRANSACTION_DISPATCHERS}"
                );
                count
            }
        };
        Ok(Self {
            transaction_dispatchers,
            multi: boolean(uri.get("multi-stmt-enable"))?,
            cache: boolean(uri.get("cache-prep-stmts"))?,
            workers,
            deadlines,
        })
    }
    pub(crate) fn dml_connections(&self, tidb: bool) -> u64 {
        self.workers.unwrap_or(if tidb { 64 } else { 16 }) + 1
    }
    pub(crate) async fn connections(&self, down: &mut MySqlConnection) -> u64 {
        let tidb = self.workers.is_none()
            && sqlx::query_scalar::<_, String>("SELECT TIDB_VERSION()")
                .fetch_one(down)
                .await
                .is_ok();
        self.dml_connections(tidb)
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Arg {
    Null,
    Signed(i64),
    Unsigned(u64),
    Float(f32),
    Double(f64),
    Text(String),
    Bytes(Vec<u8>),
    TextBytes(Vec<u8>),
}
impl Arg {
    fn bytes(&self) -> usize {
        match self {
            Self::Text(v) => v.len(),
            Self::Bytes(v) | Self::TextBytes(v) => v.len(),
            _ => 8,
        }
    }
    fn numeric(value: &str) -> Result<Self> {
        if value.contains(['e', 'E', '.']) {
            let n = value.parse::<f64>()?;
            ensure!(n.is_finite(), "non-finite SQL argument");
            Ok(Self::Double(n))
        } else if let Ok(n) = value.parse::<i64>() {
            Ok(Self::Signed(n))
        } else {
            Ok(Self::Unsigned(value.parse()?))
        }
    }
}
fn bytes(value: &str) -> Result<Vec<u8>> {
    let text = value
        .strip_prefix("X'")
        .and_then(|v| v.strip_suffix('\''))
        .context("invalid SQL HEX argument")?;
    hex::decode(text).context("invalid SQL HEX argument")
}
// Go strings carry bytes but use a string parameter type, including invalid UTF-8.
struct DriverText(Vec<u8>);
impl sqlx::Type<sqlx::MySql> for DriverText {
    fn type_info() -> sqlx::mysql::MySqlTypeInfo {
        <str as sqlx::Type<sqlx::MySql>>::type_info()
    }
}
impl<'q> sqlx::Encode<'q, sqlx::MySql> for DriverText {
    fn encode_by_ref(
        &self,
        buffer: &mut Vec<u8>,
    ) -> std::result::Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        <Vec<u8> as sqlx::Encode<'q, sqlx::MySql>>::encode_by_ref(&self.0, buffer)
    }
}

#[derive(Default)]
pub(crate) struct Parameters {
    args: Vec<Arg>,
}
impl Parameters {
    fn push(&mut self, arg: Arg) -> String {
        self.args.push(arg);
        "?".into()
    }
    fn single_value(&mut self, column: &Column, value: &str) -> Result<String> {
        if column.tp == 245 {
            // A full decoded JSON datum is a Go string. Retain the expression
            // encoder for typed JSON patches rather than flattening those patches.
            if let Some(hex) = value
                .strip_prefix("CAST(CONVERT(")
                .and_then(|value| value.strip_suffix(" USING utf8mb4) AS JSON)"))
                .filter(|value| value.starts_with("X'"))
            {
                let json = String::from_utf8(bytes(hex)?)?;
                serde_json::from_str::<serde_json::Value>(&json)?;
                return Ok(self.push(Arg::Text(json)));
            }
        }
        let parameter = self.value(column, value)?;
        Ok(if column.tp == 246 && value != "NULL" {
            "?".into()
        } else {
            parameter
        })
    }
    pub fn value(&mut self, column: &Column, value: &str) -> Result<String> {
        if value == "NULL" {
            return Ok(self.push(Arg::Null));
        }
        let arg = match column.tp {
            // TiDB chunk.Row stores YEAR as int64 even when its metadata
            // has UnsignedFlag; ExtractColVal preserves that signed datum.
            13 => Arg::Signed(value.parse()?),
            1 | 2 | 3 | 8 | 9 if column.flag & 32 == 0 => Arg::Signed(value.parse()?),
            1 | 2 | 3 | 8 | 9 | 16 | 247 | 248 => Arg::Unsigned(value.parse()?),
            4 => {
                let n = value.parse::<f32>()?;
                ensure!(n.is_finite(), "non-finite SQL float");
                Arg::Float(n)
            }
            5 => {
                let n = value.parse::<f64>()?;
                ensure!(n.is_finite(), "non-finite SQL double");
                Arg::Double(n)
            }
            246 => {
                crate::codec::decimal_literal(value)?;
                let (precision, scale) = column.decimal_spec()?;
                let argument = self.push(Arg::Text(value.into()));
                return Ok(format!("CAST({argument} AS DECIMAL({precision},{scale}))"));
            }
            7 | 10 | 11 | 12 | 225 => Arg::Text(
                value
                    .strip_prefix('\'')
                    .and_then(|v| v.strip_suffix('\''))
                    .context("invalid SQL text argument")?
                    .into(),
            ),
            245 => return self.json(value),
            _ if !column.binary_charset() => Arg::TextBytes(bytes(value)?),
            _ => Arg::Bytes(bytes(value)?),
        };
        Ok(self.push(arg))
    }
    // JSON expressions retain explicit signed/unsigned/float patches. Visit
    // expression values only; CAST precision and other type syntax stay fixed.
    fn json(&mut self, value: &str) -> Result<String> {
        use sqlparser::{
            ast::{Expr, UnaryOperator, Value, VisitMut, VisitorMut},
            dialect::MySqlDialect,
            parser::Parser,
            tokenizer::Token,
        };
        use std::ops::ControlFlow;
        struct Bind<'a>(&'a mut Parameters);
        impl VisitorMut for Bind<'_> {
            type Break = anyhow::Error;
            fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
                let Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: inner,
                } = expr
                else {
                    return ControlFlow::Continue(());
                };
                let Expr::Value(value) = inner.as_ref() else {
                    return ControlFlow::Continue(());
                };
                let Value::Number(n, _) = &value.value else {
                    return ControlFlow::Continue(());
                };
                match Arg::numeric(&format!("-{n}")) {
                    Ok(arg) => {
                        self.0.push(arg);
                        *expr = Expr::Value(Value::Placeholder("?".into()).into());
                        ControlFlow::Continue(())
                    }
                    Err(e) => ControlFlow::Break(e),
                }
            }
            fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
                let Expr::Value(value) = expr else {
                    return ControlFlow::Continue(());
                };
                let arg = match &value.value {
                    Value::Number(n, _) => Arg::numeric(n),
                    Value::HexStringLiteral(v) => bytes(&format!("X'{v}'")).map(Arg::Bytes),
                    Value::SingleQuotedString(v) => Ok(Arg::Text(v.clone())),
                    Value::Null => Ok(Arg::Null),
                    Value::Placeholder(_) | Value::Boolean(_) => return ControlFlow::Continue(()),
                    _ => {
                        return ControlFlow::Break(anyhow::anyhow!("unsupported JSON SQL argument"))
                    }
                };
                match arg {
                    Ok(arg) => {
                        self.0.push(arg);
                        *expr = Expr::Value(Value::Placeholder("?".into()).into());
                        ControlFlow::Continue(())
                    }
                    Err(e) => ControlFlow::Break(e),
                }
            }
        }
        let dialect = MySqlDialect {};
        let mut parser = Parser::new(&dialect).try_with_sql(value)?;
        let mut expr = parser.parse_expr()?;
        ensure!(
            parser.peek_token().token == Token::EOF,
            "trailing JSON SQL expression"
        );
        if let ControlFlow::Break(error) = expr.visit(&mut Bind(self)) {
            return Err(error);
        }
        Ok(expr.to_string())
    }
}

pub(crate) struct Command {
    literal: String,
    template: String,
    args: Vec<Arg>,
}
impl Command {
    pub fn grouped(
        table: &Table,
        rows: &[Row],
        kind: Kind,
        safe: bool,
        v2: bool,
        prepared: bool,
    ) -> Result<Self> {
        let literal = crate::sql_batch::statement(table, rows, kind, safe, v2)?;
        if !prepared && !log::log_enabled!(log::Level::Debug) {
            return Ok(Self {
                literal,
                template: String::new(),
                args: Vec::new(),
            });
        }
        let mut parameters = Parameters::default();
        let template =
            crate::sql_batch::statement_using(table, rows, kind, safe, v2, &mut |c, v| {
                if c.tp == 245 {
                    parameters.single_value(c, v)
                } else {
                    parameters.value(c, v)
                }
            })?;
        Ok(Self {
            literal,
            template,
            args: parameters.args,
        })
    }
    pub fn single(
        table: &Table,
        values: &[String],
        keys: &[String],
        kind: Kind,
        safe: bool,
        prepared: bool,
    ) -> Result<Self> {
        Self::single_using(table, values, keys, kind, safe, prepared, ",")
    }
    pub fn batch_update(
        table: &Table,
        values: &[String],
        keys: &[String],
        prepared: bool,
    ) -> Result<Self> {
        Self::single_using(table, values, keys, Kind::Update, false, prepared, ", ")
    }
    fn single_using(
        table: &Table,
        values: &[String],
        keys: &[String],
        kind: Kind,
        safe: bool,
        prepared: bool,
        assignment_separator: &str,
    ) -> Result<Self> {
        let literal = Self::single_sql(
            table,
            values,
            keys,
            kind,
            safe,
            assignment_separator,
            &mut |column, value| {
                Ok(
                    if matches!(column.tp, 15 | 249..=254)
                        && !column.binary_charset()
                        && value.starts_with("X'")
                    {
                        format!("CONVERT({value} USING utf8mb4)")
                    } else {
                        column.sql_literal(value)
                    },
                )
            },
        )?;
        if !prepared && !log::log_enabled!(log::Level::Debug) {
            return Ok(Self {
                literal,
                template: String::new(),
                args: Vec::new(),
            });
        }
        let mut parameters = Parameters::default();
        let template = Self::single_sql(
            table,
            values,
            keys,
            kind,
            safe,
            assignment_separator,
            &mut |column, value| parameters.single_value(column, value),
        )?;
        Ok(Self {
            literal,
            template,
            args: parameters.args,
        })
    }

    fn single_sql(
        table: &Table,
        values: &[String],
        keys: &[String],
        kind: Kind,
        safe: bool,
        assignment_separator: &str,
        render: &mut impl FnMut(&Column, &str) -> Result<String>,
    ) -> Result<String> {
        // The native builder emits no command for an empty column set.
        if table.columns.is_empty() {
            return Ok(String::new());
        }
        let writable = table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| !column.generated())
            .collect::<Vec<_>>();
        let assignments = if kind == Kind::Delete {
            String::new()
        } else {
            ensure!(
                values.len() == table.columns.len(),
                "row value count mismatch"
            );
            writable
                .iter()
                .map(|(index, column)| {
                    let parameter = render(column, &values[*index])?;
                    Ok(if kind == Kind::Update {
                        format!("{} = {parameter}", crate::codec::quote(&column.name))
                    } else {
                        parameter
                    })
                })
                .collect::<Result<Vec<_>>>()?
                .join(assignment_separator)
        };
        if kind == Kind::Insert {
            let prefix = table.replace_prefix();
            let prefix = if safe {
                prefix
            } else {
                prefix.replacen("REPLACE INTO", "INSERT INTO", 1)
            };
            return Ok(format!("{prefix} ({assignments})"));
        }
        // keys are supplied in source index order, while Go's whereSlice visits
        // columns in schema order. Reorder the pairs, keeping each operand attached.
        let columns = table.dml_key_columns();
        ensure!(
            keys.len() == columns.len(),
            "SQL predicate operand count mismatch"
        );
        let mut predicates = columns
            .into_iter()
            .zip(keys)
            .map(|(index, value)| (index, value.as_str()))
            .collect::<Vec<_>>();
        predicates.sort_by_key(|(index, _)| *index);
        let exact_preimage = table.keyless() || table.virtual_key();
        let predicates = predicates
            .iter()
            .map(|(index, value)| {
                let column = &table.columns[*index];
                let name = crate::codec::quote(&column.name);
                if *value == "NULL" {
                    return Ok(format!("{name} IS NULL"));
                }
                let mut operand = render(column, value)?;
                if column.tp == 245 && operand == "?" {
                    // MySQL and TiDB compare a JSON document and a text parameter as distinct types.
                    operand = format!("CAST({operand} AS JSON)");
                }
                if exact_preimage && column.tp == 246 && operand == "?" {
                    let (precision, scale) = column.decimal_spec()?;
                    operand = format!("CAST({operand} AS DECIMAL({precision},{scale}))");
                }
                if exact_preimage && column.tp == 245 {
                    let base = value.strip_prefix("JSON_SET(").unwrap_or(value);
                    let (encoded, _) = base
                        .strip_prefix("CAST(CONVERT(X'")
                        .and_then(|body| body.split_once('\''))
                        .context("missing JSON preimage literal")?;
                    let document = bytes(&format!("X'{encoded}'"))?;
                    let paths = crate::json::scalar_paths(std::str::from_utf8(&document)?)?;
                    if !paths.is_empty() {
                        // JSON equality can collapse INTEGER and DOUBLE even when a
                        // virtual key uses JSON_TYPE to distinguish those values.
                        let outer = format!("{}.{name}", table.target_qualified());
                        let mut predicate = format!(
                            "EXISTS (SELECT 1 FROM (SELECT {operand} AS doc) AS cdc_old_json \
                             WHERE {outer} = cdc_old_json.doc"
                        );
                        for path in paths {
                            let path = crate::json::utf8(&path);
                            predicate.push_str(&format!(
                                " AND JSON_TYPE(JSON_EXTRACT({outer},{path})) = \
                                 JSON_TYPE(JSON_EXTRACT(cdc_old_json.doc,{path}))"
                            ));
                        }
                        predicate.push(')');
                        return Ok(predicate);
                    }
                }
                if exact_preimage && matches!(column.tp, 15 | 249..=254) && !column.binary_charset()
                {
                    // Distinct stored rows can share a collation weight.
                    let lhs = format!("CONVERT({name} USING utf8mb4)");
                    let rhs = format!("CONVERT({operand} USING utf8mb4)");
                    let (lhs, rhs) = if column.tp == 254 {
                        (format!("RTRIM({lhs})"), format!("RTRIM({rhs})"))
                    } else {
                        (lhs, rhs)
                    };
                    return Ok(format!("CAST({lhs} AS BINARY) = CAST({rhs} AS BINARY)"));
                }
                Ok(format!("{name} = {operand}"))
            })
            .collect::<Result<Vec<_>>>()?;
        let predicate = if predicates.is_empty() {
            "1".into()
        } else {
            predicates.join(" AND ")
        };
        let prefix = match kind {
            Kind::Delete => format!("DELETE FROM {}", table.target_qualified()),
            Kind::Update => format!("UPDATE {} SET {assignments}", table.target_qualified()),
            Kind::Insert => unreachable!(),
        };
        Ok(format!("{prefix} WHERE {predicate} LIMIT 1"))
    }
    fn is_empty(&self) -> bool {
        self.literal.is_empty()
    }
    fn log_args(&self, mode: crate::redaction::Mode) -> String {
        mode.args(self.args.iter().map(|arg| {
            use std::borrow::Cow;
            Some(match arg {
                Arg::Null => return None,
                Arg::Signed(v) => Cow::Owned(v.to_string()),
                Arg::Unsigned(v) => Cow::Owned(v.to_string()),
                Arg::Float(v) => Cow::Owned(v.to_string()),
                Arg::Double(v) => Cow::Owned(v.to_string()),
                Arg::Text(v) => Cow::Borrowed(v.as_str()),
                Arg::TextBytes(v) => String::from_utf8_lossy(v),
                Arg::Bytes(v) => Cow::Owned(format!(
                    "[{}]",
                    v.iter().map(u8::to_string).collect::<Vec<_>>().join(" ")
                )),
            })
        }))
    }
    fn log_debug(&self) {
        #[cfg(test)]
        native_writer_observer::capture(self);
        if !log::log_enabled!(log::Level::Debug) {
            return;
        }
        // Avoid expanding large binary values into lists of decimal bytes.
        if crate::logging::quiet_sql_debug() && self.literal.len() > 4096 {
            log::debug!(
                "large SQL statement bytes={} arguments={}",
                self.literal.len(),
                self.args.len()
            );
            return;
        }
        let args = self.log_args(crate::redaction::current());
        log::debug!(
            "Query: {}, Args: {}",
            crate::redaction::log_text(&self.template),
            crate::redaction::log_text(&args)
        );
    }
    fn bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.literal.len()
            + self.template.len()
            + self
                .args
                .iter()
                .map(|v| std::mem::size_of::<Arg>() + v.bytes())
                .sum::<usize>()
    }
    pub(crate) async fn sequence(
        self,
        down: &mut MySqlConnection,
        cached: bool,
        timeout: std::time::Duration,
        pool: Option<&std::sync::Arc<crate::sql_pool::Pool>>,
        references: &mut Vec<std::sync::Arc<crate::sql_pool::Statement>>,
    ) -> Result<u64> {
        if self.is_empty() {
            return Ok(0);
        }
        self.log_debug();
        let deadline = std::time::Instant::now() + timeout;
        if !cached {
            down.set_execution_deadline(deadline);
            let result = sqlx::Executor::execute(&mut *down, self.literal.as_str()).await;
            return Ok(crate::sql_timeout::finish(down, result)?.rows_affected());
        }
        let mut arguments = sqlx::mysql::MySqlArguments::default();
        for arg in self.args {
            let result = match arg {
                Arg::Null => arguments.add(Option::<String>::None),
                Arg::Signed(v) => arguments.add(v),
                Arg::Unsigned(v) => arguments.add(v),
                Arg::Float(v) => arguments.add(v),
                Arg::Double(v) => arguments.add(v),
                Arg::Text(v) => arguments.add(v),
                Arg::Bytes(v) => arguments.add(v),
                Arg::TextBytes(v) => arguments.add(DriverText(v)),
            };
            result.map_err(|e| anyhow::anyhow!("SQL argument encoding: {e}"))?;
        }
        if let Some(pool) = pool {
            let statement = match pool.statement(&self.template).await {
                Ok(statement) => statement,
                Err(error) => {
                    pool.evict_oldest();
                    let _ = pool.flush_idle().await;
                    log::debug!("pooled Prepare failed; execute DML with text protocol: {error}");
                    down.set_execution_deadline(deadline);
                    let result = sqlx::Executor::execute(&mut *down, self.literal.as_str()).await;
                    return Ok(crate::sql_timeout::finish(down, result)?.rows_affected());
                }
            };
            // Tx.Stmt's preparation uses the parent context as well. Only the
            // first pooled Prepare error takes the native text fallback.
            let binding = statement.bind(down).await?;
            references.push(statement);
            down.set_execution_deadline(deadline);
            let result = down.execute_owned(&binding, arguments).await;
            return Ok(crate::sql_timeout::finish(down, result)?.rows_affected());
        }
        down.set_execution_deadline(deadline);
        let result = sqlx::query_with(&self.template, arguments)
            .execute(&mut *down)
            .await;
        Ok(crate::sql_timeout::finish(down, result)?.rows_affected())
    }
}
#[cfg(test)]
include!("inline_tests_2.rs");


#[derive(Clone, Copy)]
pub(crate) struct Settings {
    max_packet: u64,
    cache: bool,
}
#[derive(Default)]
pub(crate) struct State {
    spec: Spec,
    settings: Option<Settings>,
    fallback: bool,
    active: bool,
    queue: Vec<Command>,
    bytes: usize,
    budget: usize,
    uri: String,
    pool: Option<std::sync::Arc<crate::sql_pool::Pool>>,
    data_slot: Option<tokio::sync::OwnedSemaphorePermit>,
    transaction_statements: Vec<std::sync::Arc<crate::sql_pool::Statement>>,
    shared_pool: bool,
}
impl State {
    pub(crate) fn transaction_dispatchers(&self) -> u32 {
        self.spec.transaction_dispatchers
    }
    pub(crate) fn pool(&self) -> Option<std::sync::Arc<crate::sql_pool::Pool>> {
        self.pool.clone()
    }
    pub(crate) fn coordinator(&mut self) {
        self.data_slot = None;
    }
    pub(crate) async fn workers(&mut self, down: &mut MySqlConnection) -> Result<usize> {
        self.initialize(down).await?;
        let workers = self.pool.as_ref().unwrap().capacity().saturating_sub(1) as usize;
        if workers > 1 {
            // The parallel coordinator only publishes metadata. Charging its
            // existing connection to this pool consumes the native spare and
            // deadlocks first Prepare when all DML workers hold their leases.
            // The single-writer path still executes data on this connection.
            self.data_slot = None;
        }
        Ok(workers)
    }
    pub fn configure(&mut self, spec: Spec, uri: &str) {
        if self.spec != spec || self.uri != uri {
            self.settings = None;
            self.pool = None;
            self.data_slot = None;
            self.shared_pool = false;
        }
        self.spec = spec;
        self.uri = uri.into();
    }
    pub fn reconnect(&mut self) {
        self.settings = None;
    }
    pub async fn replacement(&self) -> sqlx::Result<Option<MySqlConnection>> {
        match &self.pool {
            Some(pool) => Ok(Some(pool.replacement().await?)),
            None => Ok(None),
        }
    }
    pub fn attach_pool(&mut self, pool: std::sync::Arc<crate::sql_pool::Pool>) {
        self.settings = pool.settings();
        self.data_slot = None;
        self.shared_pool = true;
        self.pool = Some(pool);
    }
    pub fn start_batch(&mut self) {
        self.fallback = false;
        self.start_attempt();
    }
    pub fn start_attempt(&mut self) {
        self.active = false;
        self.queue.clear();
        self.bytes = 0;
        self.transaction_statements.clear();
    }
    pub async fn finish_attempt(&mut self, down: &mut MySqlConnection) -> Result<()> {
        // A successful text-only batch cannot release a prepared binding.
        // Do not borrow and ping all idle sockets after each such COMMIT.
        // Pool shutdown, range close and the next checkout still drain them.
        let text_only =
            self.active && self.needs_range_size() && self.transaction_statements.is_empty();
        self.transaction_statements.clear();
        down.flush_owned_statement_closes().await?;
        if !text_only {
            if let Some(pool) = &self.pool {
                pool.flush_idle().await?;
            }
        }
        Ok(())
    }
    pub async fn close(&mut self, down: &mut MySqlConnection) -> Result<()> {
        self.transaction_statements.clear();
        if let Some(pool) = self.pool.take() {
            if self.shared_pool {
                pool.flush_idle().await?;
            } else {
                pool.close().await?;
            }
        }
        down.flush_owned_statement_closes().await?;
        self.data_slot = None;
        Ok(())
    }
    pub(crate) fn max_packet(&self) -> Option<u64> {
        self.settings
            .as_ref()
            .map(|settings| settings.max_packet)
            .or_else(|| {
                self.pool
                    .as_ref()?
                    .settings()
                    .map(|settings| settings.max_packet)
            })
    }
    pub fn prepared(&self) -> bool {
        self.settings.as_ref().is_some_and(|s| s.cache)
            && (!self.active || !self.spec.multi || self.fallback)
    }
    pub async fn initialize(&mut self, down: &mut MySqlConnection) -> Result<()> {
        if self.settings.is_some() {
            return Ok(());
        }
        if let Some(settings) = self.pool.as_ref().and_then(|p| p.settings()) {
            self.settings = Some(settings);
            return Ok(());
        }
        let max_packet = sqlx::Executor::fetch_one(
            &mut *down,
            "SELECT CAST(@@global.max_allowed_packet AS UNSIGNED)",
        )
        .await
        .and_then(|row| row.try_get::<u64, _>(0))
        .unwrap_or(64 << 20);
        let connections = match &self.pool {
            Some(pool) => pool.capacity(),
            None => self.spec.connections(down).await,
        };
        let cache = if self.spec.cache {
            let max = sqlx::Executor::fetch_one(
                &mut *down,
                "SELECT CAST(@@global.max_prepared_stmt_count AS SIGNED)",
            )
            .await?
            .try_get::<i64, _>(0)?;
            down.enable_parameter_interpolation(true);
            max == -1 || max > 0 && max as u64 / connections > 0
        } else {
            false
        };
        if self.pool.is_none() {
            let pool = crate::sql_pool::Pool::new(&self.uri, connections, 16 * 1024)?;
            // The checkpoint owner's existing data connection is part of the
            // same capacity budget even while it is borrowed by a transaction.
            self.data_slot = Some(pool.reserve().await?);
            self.pool = Some(pool);
        }
        self.settings = Some(
            self.pool
                .as_ref()
                .unwrap()
                .initialize_settings(Settings { max_packet, cache }),
        );
        Ok(())
    }
    pub(crate) fn needs_range_size(&self) -> bool {
        self.spec.multi && !self.fallback
    }

    pub fn begin_range(&mut self, approximate_size: u64, memory: u64) {
        #[cfg(test)]
        RANGE_RAW_BYTES.fetch_add(approximate_size, std::sync::atomic::Ordering::Relaxed);
        self.active = true;
        self.fallback |= approximate_size.saturating_mul(2)
            > self
                .settings
                .as_ref()
                .expect("initialized SQL transport")
                .max_packet;
        self.budget = (memory as usize / 16).max(1);
    }
    pub async fn enqueue(&mut self, down: &mut MySqlConnection, command: Command) -> Result<()> {
        if command.is_empty() {
            return Ok(());
        }
        if !self.active || !self.spec.multi || self.fallback {
            self.execute(down, command).await?;
            return Ok(());
        }
        let bytes = command.bytes();
        if self.bytes.saturating_add(bytes) > self.budget {
            self.flush(down).await?;
        }
        if bytes > self.budget {
            self.execute(down, command).await?;
        } else {
            self.bytes += bytes;
            self.queue.push(command);
        }
        Ok(())
    }
    pub async fn execute(&mut self, down: &mut MySqlConnection, command: Command) -> Result<u64> {
        if command.is_empty() {
            return Ok(0);
        }
        self.flush(down).await?;
        if self.active && self.spec.multi && !self.fallback {
            command.log_debug();
            down.set_execution_deadline(std::time::Instant::now() + self.spec.deadlines.dml());
            let result = sqlx::Executor::execute(&mut *down, command.literal.as_str()).await;
            match crate::sql_timeout::finish(down, result) {
                Ok(result) => Ok(result.rows_affected()),
                Err(error) => {
                    self.fallback = true;
                    log::warn!("multiStmtExecute failed, fallback to sequence way: {error}");
                    Err(error.into())
                }
            }
        } else {
            command
                .sequence(
                    down,
                    self.settings.as_ref().is_some_and(|s| s.cache),
                    self.spec.deadlines.dml(),
                    self.pool.as_ref(),
                    &mut self.transaction_statements,
                )
                .await
        }
    }
    pub async fn flush(&mut self, down: &mut MySqlConnection) -> Result<()> {
        if self.queue.is_empty() {
            return Ok(());
        }
        self.bytes = 0;
        let commands = std::mem::take(&mut self.queue);
        if self.spec.multi && !self.fallback {
            for command in &commands {
                command.log_debug();
            }
            let sql = if commands.len() == 1 {
                commands.into_iter().next().unwrap().literal
            } else {
                let bytes =
                    commands.iter().map(|c| c.literal.len()).sum::<usize>() + commands.len() - 1;
                let mut sql = String::with_capacity(bytes);
                for (i, command) in commands.into_iter().enumerate() {
                    if i > 0 {
                        sql.push(';');
                    }
                    sql.push_str(&command.literal);
                }
                sql
            };
            down.set_execution_deadline(std::time::Instant::now() + self.spec.deadlines.dml());
            let result = sqlx::Executor::execute(&mut *down, sql.as_str()).await;
            if let Err(error) = crate::sql_timeout::finish(down, result) {
                self.fallback = true;
                log::warn!("multiStmtExecute failed, fallback to sequence way: {error}");
                return Err(error.into());
            }
        } else {
            for command in commands {
                command
                    .sequence(
                        &mut *down,
                        self.settings.as_ref().is_some_and(|s| s.cache),
                        self.spec.deadlines.dml(),
                        self.pool.as_ref(),
                        &mut self.transaction_statements,
                    )
                    .await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

// Observe the arguments selected by the production SQL parameter binder.
// Go's formatted JSON is text; the SQL binder carries that UTF-8 text inside
// CONVERT(... USING utf8mb4) and CAST(... AS JSON). Preserve that distinction
// from a SQL NULL and from arbitrary byte columns.
#[cfg(test)]
include!("inline_tests_4.rs");

#[cfg(test)]
mod pinned_mysql_writer_tests;

#[cfg(test)]
mod pinned_go_builder_tests;

#[cfg(test)]
mod pinned_go_builder_live_tests;

#[cfg(test)]
mod generated_predicate_tests;

#[cfg(test)]
mod pinned_go_batch_tests;
