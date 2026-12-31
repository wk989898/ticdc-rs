//! DML transport within the checkpoint owner's existing SQL transaction.
use crate::{
    codec::{Column, Table},
    sql_batch::{Kind, Row},
};
use anyhow::{ensure, Context, Result};
use sqlx::{Arguments, MySqlConnection, Row as _};

#[cfg(test)]
pub(crate) static RANGE_RAW_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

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
    raw: &crate::compat::uri::Uri,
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
        let uri = crate::compat::uri::Uri::parse(uri)?;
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
// Source strings carry bytes but use a string parameter type, including invalid UTF-8.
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
            // A full decoded JSON datum is a TiCDC string. Retain the expression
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

const SQL_DEBUG_BYTES: usize = 4096;

#[derive(Default)]
pub(crate) struct Command {
    literal: String,
    template: String,
    args: Vec<Arg>,
    // A text-only batch can log its arity without materializing bindings.
    summary_args: Option<usize>,
}
impl Command {
    fn insert_summary(table: &Table, rows: usize, kind: Kind) -> Option<usize> {
        // Generated columns change the projection and a JSON expression
        // can emit several arguments. Leave both to the regular binder.
        if kind != Kind::Insert || table.columns.iter().any(|c| c.generated() || c.tp == 245) {
            return None;
        }
        rows.checked_mul(table.columns.len())
    }

    pub fn grouped(
        table: &Table,
        rows: &[Row],
        kind: Kind,
        safe: bool,
        v2: bool,
        prepared: bool,
    ) -> Result<Self> {
        let literal = crate::sql_batch::statement(table, rows, kind, safe, v2)?;
        if !prepared {
            if !log::log_enabled!(log::Level::Debug) {
                return Ok(Self {
                    literal,
                    ..Self::default()
                });
            }
            if literal.len() > SQL_DEBUG_BYTES && crate::logging::quiet_sql_debug() {
                if let Some(count) = Self::insert_summary(table, rows.len(), kind) {
                    return Ok(Self {
                        literal,
                        summary_args: Some(count),
                        ..Self::default()
                    });
                }
            }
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
            summary_args: None,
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
                ..Self::default()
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
            summary_args: None,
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
        // keys are supplied in source index order, while TiCDC's whereSlice visits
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
        if crate::logging::quiet_sql_debug() && self.literal.len() > SQL_DEBUG_BYTES {
            log::debug!(
                "large SQL statement bytes={} arguments={}",
                self.literal.len(),
                self.summary_args.unwrap_or(self.args.len())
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
    pub(crate) fn bytes(&self) -> usize {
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
impl Command {
    pub(crate) fn pool_probe(template: &str, value: i64) -> Self {
        Self {
            literal: template.replace('?', &value.to_string()),
            template: template.into(),
            args: vec![Arg::Signed(value)],
            summary_args: None,
        }
    }
}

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
    // Reserve space for two copies of the outgoing text, the next decoded
    // prefix and its rendered statements. Keep prepared and retry execution
    // on the sequential path.
    pub(crate) fn can_render_inserts(&self) -> bool {
        self.active
            && self.spec.multi
            && !self.fallback
            && self.budget >= 16 << 20
            && self.bytes <= 4 << 20
            && (!log::log_enabled!(log::Level::Debug) || crate::logging::quiet_sql_debug())
    }

    // Leave room for both the current SQL text and the decoded prefix
    // of the following batch. Never split prepared or fallback execution.
    pub(crate) fn decode_ahead_budget(&self) -> usize {
        const TEXT_BATCH: usize = 1 << 20;
        if !self.active || !self.spec.multi || self.fallback || self.bytes < TEXT_BATCH {
            return 0;
        }
        self.budget
            .saturating_sub(self.bytes.saturating_mul(2))
            .min(4 << 20)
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

// Observe the arguments selected by the production SQL parameter binder.
// TiCDC's formatted JSON is text; the SQL binder carries that UTF-8 text inside
// CONVERT(... USING utf8mb4) and CAST(... AS JSON). Preserve that distinction
// from a SQL NULL and from arbitrary byte columns.
#[cfg(test)]
pub(crate) fn observe_original_mounter_parameter(
    column: &Column,
    literal: &str,
) -> Result<serde_json::Value> {
    use serde_json::json;
    let mut parameters = Parameters::default();
    let template = parameters.value(column, literal)?;
    let [argument] = parameters.args.as_slice() else {
        anyhow::bail!("original scalar default must bind exactly one argument");
    };
    Ok(match argument {
        Arg::Null => json!({"kind":"nil","value":null}),
        Arg::Signed(value) => json!({"kind":"int64","value":value}),
        Arg::Unsigned(value) => json!({"kind":"uint64","value":value}),
        Arg::Float(value) => json!({"kind":"float32","value":value}),
        Arg::Double(value) => json!({"kind":"float64","value":value}),
        Arg::Text(value) => json!({"kind":"string","value":value}),
        Arg::Bytes(value) if column.tp == 245 => {
            ensure!(
                template == "CAST(CONVERT(? USING utf8mb4) AS JSON)",
                "JSON default must retain its UTF-8 JSON cast"
            );
            json!({"kind":"string","value":std::str::from_utf8(value)?})
        }
        Arg::Bytes(value) | Arg::TextBytes(value) => json!({"kind":"[]uint8", "hex":
            value.iter().map(|byte| format!("{byte:02x}")).collect::<String>()}),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn fixture() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-transport-native.json"
        ))
        .unwrap()
    }
    fn table() -> Table {
        let value: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        Table::from_value(&value["tables"]["pk"], "test", "items").unwrap()
    }
    #[test]
    fn text_insert_summary_counts_only_unambiguous_bindings() -> Result<()> {
        let mut t = table();
        let row = Row {
            keys: vec![],
            values: vec!["7".into(), "NULL".into(), "9".into()],
            audit: None,
        };
        let rows = vec![row; 256];
        for safe in [false, true] {
            let prepared = Command::grouped(&t, &rows, Kind::Insert, safe, false, true)?;
            assert_eq!(
                Command::insert_summary(&t, rows.len(), Kind::Insert),
                Some(prepared.args.len())
            );
            assert_eq!(prepared.args.len(), 768);
            assert!(prepared.summary_args.is_none());
        }
        assert_eq!(Command::insert_summary(&t, rows.len(), Kind::Update), None);
        t.columns[1].tp = 245;
        assert_eq!(Command::insert_summary(&t, rows.len(), Kind::Insert), None);
        Ok(())
    }

    #[test]
    fn rendering_needs_bounded_text_batches_without_fallback() {
        let mut state = State {
            budget: 16 << 20,
            ..Default::default()
        };
        assert!(!state.can_render_inserts());
        state.active = true;
        assert!(state.can_render_inserts());
        state.bytes = (4 << 20) + 1;
        assert!(!state.can_render_inserts());
        state.bytes = 4 << 20;
        state.budget -= 1;
        assert!(!state.can_render_inserts());
        state.budget += 1;
        state.fallback = true;
        assert!(!state.can_render_inserts());
        state.fallback = false;
        state.spec.multi = false;
        assert!(!state.can_render_inserts());
    }

    #[test]
    fn decode_ahead_requires_room_for_a_large_active_text_batch() {
        let mut state = State {
            budget: 16 << 20,
            bytes: 1 << 20,
            ..Default::default()
        };
        assert_eq!(state.decode_ahead_budget(), 0);
        state.active = true;
        assert_eq!(state.decode_ahead_budget(), 4 << 20);
        state.bytes -= 1;
        assert_eq!(state.decode_ahead_budget(), 0);
        state.bytes += 1;
        state.budget = 3 << 20;
        assert_eq!(state.decode_ahead_budget(), 1 << 20);
        state.budget = 2 << 20;
        assert_eq!(state.decode_ahead_budget(), 0);
        state.budget = 16 << 20;
        state.fallback = true;
        assert_eq!(state.decode_ahead_budget(), 0);
        state.fallback = false;
        state.spec.multi = false;
        assert_eq!(state.decode_ahead_budget(), 0);
    }

    #[test]
    fn native_scalar_argument_logs_and_redaction_keep_transport_bytes() {
        let samples: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/log-row-native.json"
        ))
        .unwrap();
        fn unhex(text: &str) -> Vec<u8> {
            (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
                .collect()
        }
        for sample in samples.as_array().unwrap() {
            let table = Table::from_value(&sample["table_info"], "test", "items").unwrap();
            // JSON transport uses typed SQL patches and separate bound values,
            // unlike native's single JSON string argument. Test scalar argument
            // equivalence here; typed JSON execution has its existing fixtures.
            if table.columns.iter().any(|column| column.tp == 245) {
                continue;
            }
            let values = table
                .stored_values(
                    &unhex(sample["key_hex"].as_str().unwrap()),
                    &unhex(sample["row_hex"].as_str().unwrap()),
                )
                .unwrap();
            let command =
                Command::single(&table, &values, &["1".into()], Kind::Insert, false, true).unwrap();
            assert_eq!(
                command.log_args(crate::redaction::Mode::Off),
                sample["args"].as_str().unwrap(),
                "{} v{}",
                sample["name"],
                sample["version"]
            );
            assert!(command
                .log_args(crate::redaction::Mode::On)
                .chars()
                .all(|c| "(NULL, ?)".contains(c)));
        }
    }

    #[test]
    fn native_transport_uri_and_replica_precedence() {
        for case in fixture()["config"].as_array().unwrap() {
            let replica = if case["nested_false"] == true {
                json!({"sink":{"mysql_config":{"enable_multi_statement":false,"enable_cache_prepared_statement":false}}})
            } else {
                json!({})
            };
            let result = crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica)
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                case.get("error").is_some(),
                "{case}: {result:?}"
            );
            if let Ok(spec) = result {
                assert_eq!(
                    (spec.multi, spec.cache),
                    (
                        case["multi"].as_bool().unwrap(),
                        case["cache"].as_bool().unwrap()
                    ),
                    "{case}"
                );
            }
        }
    }
    #[test]
    fn native_worker_selection_and_prepare_connection_budget() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-pool-native.json"
        ))
        .unwrap();
        assert_eq!(fixture["native_cache_capacity"], 16384);
        for case in fixture["config"].as_array().unwrap() {
            let replica = if case["replica_workers"] == -999 {
                json!({})
            } else {
                json!({"sink":{"mysql_config":{"worker_count":case["replica_workers"]}}})
            };
            let result = crate::sql_batch::project(case["uri"].as_str().unwrap(), &replica)
                .and_then(|uri| Spec::parse(&uri));
            assert_eq!(
                result.is_err(),
                case.get("error").is_some(),
                "{case}: {result:?}"
            );
            if let Ok(spec) = result {
                let connections = spec.dml_connections(case["is_tidb"].as_bool().unwrap());
                assert_eq!(
                    connections,
                    case["dml_max_open"].as_u64().unwrap(),
                    "{case}"
                );
                assert_eq!(connections - 1, case["workers"].as_u64().unwrap(), "{case}");
            }
        }
    }
    #[tokio::test]
    async fn native_worker_count_is_projected_from_json_and_toml() {
        let uri = "mysql://root@localhost/?worker-count=&worker-count=1";
        let input = json!({"sink_uri":uri,"replica_config":{"sink":{"mysql_config":{"worker_count":2048}}}});
        let bound = crate::config_binding::bind(&serde_json::to_vec(&input).unwrap()).unwrap();
        let prepared = crate::replica_validation::prepare(&bound, |_| async { Ok(()) })
            .await
            .unwrap();
        crate::native_create::runtime_guard(&prepared.replica, uri)
            .await
            .unwrap();
        let projected = crate::sql_batch::project(uri, &prepared.replica).unwrap();
        let spec = Spec::parse(&projected).unwrap();
        assert_eq!(spec.dml_connections(false), 2049);
        assert_eq!(spec.dml_connections(true), 2049);
        assert!(!crate::sql_sink::driver_uri(&projected)
            .unwrap()
            .contains("worker-count"));
        let toml = crate::native_toml::replica("[sink.mysql-config]\nworker-count=2048\n").unwrap();
        assert_eq!(
            Spec::parse(&crate::sql_batch::project(uri, &toml).unwrap()).unwrap(),
            spec
        );
        let override_uri = "mysql://root@localhost/?worker-count=2048";
        assert_eq!(
            Spec::parse(&crate::sql_batch::project(override_uri, &toml).unwrap())
                .unwrap()
                .dml_connections(false),
            1025
        );
    }
    #[test]
    fn native_packet_boundary_selects_initial_transport() {
        for case in fixture()["executions"].as_array().unwrap() {
            let mut state = State {
                spec: Spec {
                    multi: case["multi"].as_bool().unwrap(),
                    cache: case["cache"].as_bool().unwrap(),
                    workers: Some(1),
                    ..Spec::default()
                },
                settings: Some(Settings {
                    max_packet: case["max_packet"].as_u64().unwrap(),
                    cache: true,
                }),
                ..Default::default()
            };
            assert_eq!(state.needs_range_size(), state.spec.multi);
            if state.needs_range_size() {
                state.begin_range(case["approximate_size"].as_u64().unwrap(), 1 << 20);
            }
            assert_eq!(
                state.active && state.needs_range_size(),
                case["mode"] != "sequence",
                "{case}"
            );
            state.start_attempt();
            assert_eq!(
                state.needs_range_size(),
                case["mode"] != "sequence",
                "{case}"
            );
            state.start_batch();
            assert_eq!(state.needs_range_size(), state.spec.multi);
        }
    }
    #[test]
    fn case_parameters_follow_sql_order_and_reuse_the_template() {
        let table = table();
        let mut rows = vec![
            Row {
                keys: vec!["1".into()],
                values: vec!["1".into(), "11".into(), "12".into()],
                audit: None,
            },
            Row {
                keys: vec!["2".into()],
                values: vec!["2".into(), "22".into(), "23".into()],
                audit: None,
            },
        ];
        let first = Command::grouped(&table, &rows, Kind::Update, false, true, true).unwrap();
        assert_eq!(
            first.args,
            [1, 1, 2, 2, 1, 11, 2, 22, 1, 12, 2, 23, 1, 2].map(Arg::Signed)
        );
        assert_eq!(first.template.bytes().filter(|b| *b == b'?').count(), 14);
        rows[0].values[1] = "111".into();
        rows[1].values[2] = "233".into();
        let second = Command::grouped(&table, &rows, Kind::Update, false, true, true).unwrap();
        assert_eq!(first.template, second.template);
        assert_ne!(first.args, second.args);
        assert_ne!(first.literal, second.literal);
    }
    #[test]
    fn decimal_json_and_vector_arguments_retain_their_types() {
        let value: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sql-batch-native.json"
        ))
        .unwrap();
        let mut schema = value["tables"]["pk"].clone();
        schema["cols"][1]["type"]["Tp"] = 246.into();
        schema["cols"][1]["type"]["Flen"] = 65.into();
        schema["cols"][1]["type"]["Decimal"] = 0.into();
        schema["cols"][2]["type"]["Tp"] = 225.into();
        schema["cols"][2]["type"]["Flen"] = 3.into();
        let table = Table::from_value(&schema, "test", "typed").unwrap();
        let number = "12345678901234567890123456789012345678901234567890123456789012345";
        let command = Command::grouped(
            &table,
            &[Row {
                keys: vec!["1".into()],
                values: vec!["1".into(), number.into(), "NULL".into()],
                audit: None,
            }],
            Kind::Update,
            false,
            true,
            true,
        )
        .unwrap();
        assert!(command.template.contains("CAST(? AS DECIMAL(65,0))"));
        assert!(command.template.contains("CAST(? AS VECTOR)"));
        assert_eq!(
            command.args,
            vec![
                Arg::Signed(1),
                Arg::Signed(1),
                Arg::Signed(1),
                Arg::Text(number.into()),
                Arg::Signed(1),
                Arg::Null,
                Arg::Signed(1)
            ]
        );
        let mut parameters = Parameters::default();
        let rendered = parameters.json("JSON_SET(CAST(CONVERT(X'7b2261223a317d' USING utf8mb4) AS JSON),CONVERT(X'242e61' USING utf8mb4),CAST(18446744073709551615 AS UNSIGNED))").unwrap();
        assert_eq!(
            parameters.args,
            vec![
                Arg::Bytes(b"{\"a\":1}".to_vec()),
                Arg::Bytes(b"$.a".to_vec()),
                Arg::Unsigned(u64::MAX)
            ]
        );
        assert!(rendered.contains("CAST(? AS UNSIGNED)"));
    }
}

#[cfg(test)]
mod pinned_mysql_writer_tests {
    //! Replay the writer's native physical chunk inputs through production batching.
    use super::*;
    use crate::sql_compaction::{self, Change, Event};
    use serde_json::{json, Value};
    use std::time::{Duration, Instant};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }

    fn raw_bytes(text: &str) -> Vec<u8> {
        assert_eq!(text.len() % 2, 0);
        (0..text.len())
            .step_by(2)
            .map(|offset| u8::from_str_radix(&text[offset..offset + 2], 16).unwrap())
            .collect()
    }

    fn events(input: &Value, table: &Table) -> Vec<Event> {
        input["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|input| {
                let value = &input["value"];
                assert_eq!(value["physical_chunk_rows_are_source_input_not_KV"], true);
                let types = value["row_types"]["items"].as_array().unwrap();
                let rows = value["physical_chunk_rows"].as_array().unwrap();
                assert_eq!(rows.len(), types.len());
                let info = &value["table_info"];
                let columns = info["table_info"]["cols"].as_array().unwrap();
                let metadata = Table::from_value(
                    &info["table_info"],
                    info["schema"].as_str().unwrap(),
                    info["table"].as_str().unwrap(),
                )
                .unwrap();
                assert_eq!(table.fingerprint, metadata.fingerprint);
                Event {
                    commit: value["event"]["commit_ts"].as_u64().unwrap(),
                    replicating: value["event"]["replicating_ts"].as_u64().unwrap(),
                    rows: rows
                        .iter()
                        .zip(types)
                        .map(|(row, kind)| {
                            assert_eq!(kind["value"], 1, "native generateBatchSQL input kind");
                            let row = row.as_array().unwrap();
                            let values = table
                                .columns
                                .iter()
                                .map(|column| {
                                    let position = columns
                                        .iter()
                                        .position(|raw| raw["id"] == column.id)
                                        .unwrap();
                                    let raw = &row[position];
                                    assert_eq!(raw["column_index"], position);
                                    if raw["is_null"] == true {
                                        return "NULL".to_owned();
                                    }
                                    let bytes = raw_bytes(raw["raw_hex"].as_str().unwrap());
                                    match column.tp {
                                        3 | 8 => i64::from_le_bytes(bytes.try_into().unwrap())
                                            .to_string(),
                                        15 | 253 | 254 => crate::codec::hex_literal(&bytes),
                                        other => panic!("unexpected native chunk type {other}"),
                                    }
                                })
                                .collect::<Vec<_>>();
                            Change {
                                kind: Kind::Insert,
                                before: Vec::new(),
                                after: table
                                    .compaction_key(&table.key_literals(&values).unwrap())
                                    .unwrap(),
                                row: Row {
                                    keys: Vec::new(),
                                    values,
                                    audit: None,
                                },
                            }
                        })
                        .collect(),
                }
            })
            .collect()
    }

    fn argument(arg: &Arg) -> Value {
        match arg {
            Arg::Null => json!({"go_type":"<nil>","value":null}),
            Arg::Signed(value) => json!({"go_type":"int64","value":value}),
            Arg::Text(value) => json!({"go_type":"string","value":value}),
            Arg::TextBytes(value) => {
                json!({"go_type":"string","value":std::str::from_utf8(value).unwrap()})
            }
            other => panic!("unexpected native writer argument {other:?}"),
        }
    }
    fn expected_argument(arg: &Value) -> Value {
        if let Some(bytes) = arg["bytes_hex"].as_str() {
            assert_eq!(raw_bytes(bytes), arg["value"].as_str().unwrap().as_bytes());
        }
        json!({"go_type":arg["go_type"],"value":arg["value"]})
    }
    fn sorted_tuples(arguments: Vec<Value>, columns: usize) -> Vec<Vec<Value>> {
        assert_eq!(arguments.len() % columns, 0);
        let mut tuples = arguments
            .chunks_exact(columns)
            .map(<[Value]>::to_vec)
            .collect::<Vec<_>>();
        tuples.sort_by_key(|tuple| serde_json::to_string(tuple).unwrap());
        tuples
    }

    #[test]
    fn original_generate_batch_sql_preserves_native_chunks_tuples_and_thousand_row_budget() {
        let native = fixture();
        let mut observed = Vec::new();
        for call in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["kind"] == "operation_Writer.generateBatchSQL")
        {
            let input = &call["data"]["arguments"]["items"];
            let cfg = &input[0]["value"]["config"]["exported"];
            let info = &input[1]["items"][0]["value"]["table_info"];
            let table = Table::from_value(
                &info["table_info"],
                info["schema"].as_str().unwrap(),
                info["table"].as_str().unwrap(),
            )
            .unwrap();
            let spec = crate::sql_batch::Spec {
                max_rows: cfg["MaxTxnRow"].as_u64().unwrap() as usize,
                ..Default::default()
            };
            let forced = cfg["SafeMode"].as_bool().unwrap();
            let start = Instant::now();
            let prepared = sql_compaction::prepare(
                events(&input[1], &table),
                &table,
                &spec,
                forced,
                input[0]["value"]["error_caused_safe_mode"]
                    .as_bool()
                    .unwrap(),
                Some(true),
            )
            .unwrap();
            let mut commands = Vec::new();
            for batch in prepared {
                assert!(!batch.normal);
                let rows = batch
                    .rows
                    .into_iter()
                    .map(|change| change.row)
                    .collect::<Vec<_>>();
                for rows in rows.chunks(spec.max_rows) {
                    commands.push(
                        Command::grouped(&table, rows, Kind::Insert, batch.safe, true, true)
                            .unwrap(),
                    );
                }
            }
            let duration = start.elapsed();
            let expected = &call["data"]["returns"]["items"];
            assert_eq!(
                commands.len(),
                expected[0]["items"].as_array().unwrap().len()
            );
            assert_eq!(
                commands.len(),
                expected[1]["items"].as_array().unwrap().len()
            );
            assert_eq!(
                commands.len(),
                expected[2]["items"].as_array().unwrap().len()
            );
            for (position, command) in commands.iter().enumerate() {
                assert_eq!(command.template, expected[0]["items"][position]["value"]);
                assert_eq!(expected[2]["items"][position]["value"], 1);
                let actual = command.args.iter().map(argument).collect::<Vec<_>>();
                let expected = expected[1]["items"][position]["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(expected_argument)
                    .collect::<Vec<_>>();
                if forced {
                    // The original assertion admits all six complete-tuple
                    // permutations for three safe-mode INSERT rows.
                    assert_eq!(
                        sorted_tuples(actual, table.columns.len()),
                        sorted_tuples(expected, table.columns.len())
                    );
                } else {
                    assert_eq!(actual, expected);
                }
            }
            if spec.max_rows == 1000 {
                assert!(
                    duration < Duration::from_millis(500),
                    "1000 rows took {duration:?}"
                );
                assert_eq!(commands.len(), 1);
                assert_eq!(commands[0].args.len(), 2000);
                assert_eq!(commands[0].template.matches('?').count(), 2000);
            }
            observed.push(
                json!({"sequence":call["sequence"],"sql_count":commands.len(),
            "arguments":commands.iter().map(|command|command.args.len()).collect::<Vec<_>>(),
            "duration_ns":duration.as_nanos(),"safe":forced}),
            );
        }
        assert_eq!(observed.len(), 3);
        println!("MYSQL_WRITER_NATIVE_BATCH {}", json!(observed));
    }
}

#[cfg(test)]
mod builder_tests {
    //! Observe real SQL transport commands at the original decoded-row boundary.
    //! This is a differential baseline; it does not claim original-root equivalence.
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    fn literal(column: &Column, value: &Value) -> String {
        let raw = &value["value"];
        if raw.is_null() {
            return "NULL".into();
        }
        match column.tp {
            1 | 2 | 3 | 4 | 5 | 8 | 9 | 13 | 16 | 247 | 248 => raw.to_string(),
            246 => raw.as_str().unwrap().to_owned(),
            7 | 10 | 11 | 12 => crate::codec::temporal_literal(raw.as_str().unwrap()).unwrap(),
            245 => format!(
                "CAST(CONVERT({} USING utf8mb4) AS JSON)",
                crate::codec::hex_literal(raw.as_str().unwrap().as_bytes())
            ),
            _ => {
                let bytes = match value["type"].as_str().unwrap() {
                    "string" => raw.as_str().unwrap().as_bytes().to_vec(),
                    "[]uint8" => STANDARD.decode(raw.as_str().unwrap()).unwrap(),
                    kind => panic!("unsupported original decoded-column operand {kind}: {value}"),
                };
                crate::codec::hex_literal(&bytes)
            }
        }
    }

    fn values(table: &Table, row: &Value) -> Vec<String> {
        let Some(row) = row.as_array() else {
            assert!(row.is_null());
            return Vec::new();
        };
        assert_eq!(table.columns.len(), row.len());
        table
            .columns
            .iter()
            .zip(row)
            .map(|(column, value)| literal(column, value))
            .collect()
    }

    fn typed_argument(value: &Arg) -> Value {
        match value {
            Arg::Null => json!({"type":"<nil>","value":null}),
            Arg::Signed(value) => json!({"type":"int64","value":value}),
            Arg::Unsigned(value) => json!({"type":"uint64","value":value}),
            Arg::Float(value) => {
                json!({"type":"float32","value":serde_json::from_str::<Value>(&value.to_string()).unwrap()})
            }
            Arg::Double(value) => json!({"type":"float64","value":value}),
            Arg::Text(value) => json!({"type":"string","value":value}),
            Arg::TextBytes(value) => {
                json!({"type":"string","value":std::str::from_utf8(value).unwrap()})
            }
            Arg::Bytes(value) => json!({"type":"[]uint8","value":STANDARD.encode(value)}),
        }
    }

    pub(super) fn command(case: &Value) -> (Table, Command) {
        let mut table = Table::from_value_mode(
            &case["table_info"],
            case["source_schema"].as_str().unwrap(),
            case["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        table
            .set_target(crate::table_route::Name::new(
                case["target_schema"].as_str().unwrap(),
                case["target_table"].as_str().unwrap(),
            ))
            .unwrap();
        let row = values(&table, &case["row"]);
        let previous = values(&table, &case["previous"]);
        let kind = match case["kind"].as_str().unwrap() {
            "insert" => Kind::Insert,
            "delete" => Kind::Delete,
            "update" => Kind::Update,
            kind => panic!("unknown original SQL constructor {kind}"),
        };
        let keys = if kind == Kind::Insert {
            Vec::new()
        } else if table.keyless() {
            table
                .columns
                .iter()
                .zip(&previous)
                .filter(|(column, _)| !column.generated())
                .map(|(_, value)| value.clone())
                .collect()
        } else {
            table.key_literals(&previous).unwrap()
        };
        let command = Command::single(
            &table,
            &row,
            &keys,
            kind,
            case["safe_mode"].as_bool().unwrap(),
            true,
        )
        .unwrap();
        (table, command)
    }

    #[test]
    fn capture_original_sql_builder_differential() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-sql-builder-cases.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["commit"],
            "07713a9579ca948514e5e208cb8aa81a2afc6790"
        );
        assert_eq!(fixture["roots"].as_array().unwrap().len(), 4);
        let mut observations = Vec::new();
        for case in fixture["operations"].as_array().unwrap() {
            let (table, command) = command(case);
            assert!(command.template.contains(table.target_qualified()));
            assert_eq!(command.template.matches('?').count(), command.args.len());
            let arguments = command.args.iter().map(typed_argument).collect::<Vec<_>>();
            observations.push(json!({
            "root":case["root"], "sequence":case["sequence"], "kind":case["kind"],
            "go_sql":case["sql"], "rust_sql":command.template, "rust_literal":command.literal,
            "go_arguments":case["arguments"], "rust_arguments":arguments,
            "go_handle_column_ids":case["handle_column_ids"],
            "rust_key_column_ids":table.keys.iter().map(|(index,_)|table.columns[*index].id).collect::<Vec<_>>(),
            "raw_sql_equal":case["sql"]==command.template,
            "raw_arguments_equal":case["arguments"]==json!(arguments)
        }));
        }
        assert_eq!(observations.len(), 12);
        println!(
            "SQL_BUILDER_DIFFERENTIAL {}",
            json!({"completed":true,"component_baseline_only":true,"original_root_credit":0,
            "rust_equivalence_verified":false,"observations":observations})
        );
    }

    #[test]
    fn dml_target_routes_preserve_original_assertions() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-sql-builder-cases.json"
        ))
        .unwrap();
        let cases = fixture["operations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["root"] == "TestBuildDMLUsesRoutedTargetTable")
            .collect::<Vec<_>>();
        assert_eq!(cases.len(), 3);
        for case in cases {
            let (table, command) = command(case);
            assert_eq!(
                (&table.db, &table.name),
                (&"test".to_owned(), &"t".to_owned())
            );
            let prefix = match case["kind"].as_str().unwrap() {
                "insert" => "INSERT INTO `target_db`.`target_table`",
                "delete" => "DELETE FROM `target_db`.`target_table`",
                "update" => "UPDATE `target_db`.`target_table`",
                kind => panic!("unknown original command {kind}"),
            };
            assert!(command.template.contains(prefix));
            assert!(!command.template.contains("`test`.`t`"));
            assert!(command.literal.contains(prefix));
            assert!(!command.literal.contains("`test`.`t`"));
        }
    }

    fn assert_original_builder(root: &str, count: usize) {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-sql-builder-cases.json"
        ))
        .unwrap();
        let cases = fixture["operations"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|case| case["root"] == root)
            .collect::<Vec<_>>();
        assert_eq!(cases.len(), count);
        for case in cases {
            let (table, command) = command(case);
            let original = case["sql"].as_str().unwrap();
            let expected = if root == "TestBuildDelete" && table.keyless() {
                // A keyless DELETE must compare text as stored bytes, even when
                // the source column uses a case-insensitive collation.
                assert_eq!(case["sequence"], 5);
                original.replace(
                "`name` = ?",
                "CAST(CONVERT(`name` USING utf8mb4) AS BINARY) = CAST(CONVERT(? USING utf8mb4) AS BINARY)",
            )
            } else {
                original.to_owned()
            };
            assert_eq!(
                command.template, expected,
                "{root} case {}",
                case["sequence"]
            );
            assert_eq!(
                command.args.len(),
                case["arguments"].as_array().unwrap().len()
            );
            let actual = command.args.iter().map(typed_argument).collect::<Vec<_>>();
            assert_eq!(
                json!(actual),
                case["arguments"],
                "{root} case {}",
                case["sequence"]
            );
        }
    }
    #[test]
    fn build_insert() {
        assert_original_builder("TestBuildInsert", 2);
    }
    #[test]
    fn build_delete() {
        assert_original_builder("TestBuildDelete", 5);
    }
    #[test]
    fn build_update() {
        assert_original_builder("TestBuildUpdate", 2);
    }
    #[test]
    fn driver_text_preserves_string_type_and_non_utf8_payload() {
        use sqlx::{Encode, Type};
        assert_eq!(
            <DriverText as Type<sqlx::MySql>>::type_info(),
            <str as Type<sqlx::MySql>>::type_info()
        );
        assert_ne!(
            <DriverText as Type<sqlx::MySql>>::type_info(),
            <Vec<u8> as Type<sqlx::MySql>>::type_info()
        );
        let mut encoded = Vec::new();
        let nullness = DriverText(vec![b'f', 0x80, 0xff])
            .encode_by_ref(&mut encoded)
            .unwrap();
        assert!(matches!(nullness, sqlx::encode::IsNull::No));
        assert_eq!(encoded, vec![3, b'f', 0x80, 0xff]);
    }
}

#[cfg(test)]
mod live_builder_tests {
    //! Compare real literal and prepared production transports with the original effects.
    use super::builder_tests::command;
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};
    use sqlx::{Connection, Executor};

    async fn snapshot(down: &mut MySqlConnection, sql: &str) -> Result<Vec<Vec<String>>> {
        let rows = sqlx::query(sql).fetch_all(down).await?;
        let mut result = Vec::new();
        for row in rows {
            let mut values = Vec::new();
            for index in 0..row.len() {
                values.push(match row.try_get::<Option<String>, _>(index)? {
                    Some(value) => format!("X{value}"),
                    None => "N".to_owned(),
                });
            }
            result.push(values);
        }
        result.sort();
        Ok(result)
    }

    fn seed_arguments(values: &[Value], indexes: &[Value]) -> Result<sqlx::mysql::MySqlArguments> {
        let mut arguments = sqlx::mysql::MySqlArguments::default();
        for index in indexes {
            let value = &values[index.as_u64().context("seed column index")? as usize];
            let raw = &value["value"];
            let result = if raw.is_null() {
                arguments.add(Option::<String>::None)
            } else {
                match value["type"].as_str().context("typed seed value")? {
                    "int64" => arguments.add(raw.as_i64().context("signed seed value")?),
                    "uint64" => arguments.add(raw.as_u64().context("unsigned seed value")?),
                    "float32" => arguments.add(raw.as_f64().context("float seed value")? as f32),
                    "float64" => arguments.add(raw.as_f64().context("double seed value")?),
                    "string" => arguments.add(raw.as_str().context("text seed value")?.to_owned()),
                    "[]uint8" => {
                        arguments.add(STANDARD.decode(raw.as_str().context("binary seed value")?)?)
                    }
                    kind => anyhow::bail!("unsupported original seed operand {kind}"),
                }
            };
            result.map_err(|error| anyhow::anyhow!("encoding original seed operand: {error}"))?;
        }
        Ok(arguments)
    }

    async fn reset(down: &mut MySqlConnection, plan: &Value) -> Result<()> {
        let schema = plan["target_schema"].as_str().context("target schema")?;
        let table = plan["target_table"].as_str().context("target table")?;
        down.execute(
            format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                crate::codec::quote(schema)
            )
            .as_str(),
        )
        .await?;
        down.execute(
            format!(
                "DROP TABLE IF EXISTS {}.{}",
                crate::codec::quote(schema),
                crate::codec::quote(table)
            )
            .as_str(),
        )
        .await?;
        down.execute(plan["create_sql"].as_str().context("original CREATE")?)
            .await?;
        let indexes = plan["writable_column_indexes"]
            .as_array()
            .context("writable seed columns")?;
        for row in plan["seed_rows"]
            .as_array()
            .context("original and isolation rows")?
        {
            let arguments = seed_arguments(row.as_array().context("seed row")?, indexes)?;
            sqlx::query_with(
                plan["seed_sql"].as_str().context("seed statement")?,
                arguments,
            )
            .execute(&mut *down)
            .await?;
        }
        let actual = snapshot(down, plan["select_sql"].as_str().context("row snapshot")?).await?;
        ensure!(
            json!(actual) == plan["go_before"],
            "Reference and actual starting rows differ for {}:{}",
            plan["root"],
            plan["sequence"]
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable SQL_BUILDER_LIVE_TARGET and SQL_BUILDER_LIVE_PLAN"]
    async fn original_sql_builders_match_effects_in_both_transports() -> Result<()> {
        let plan_path = std::env::var("SQL_BUILDER_LIVE_PLAN")?;
        let plan: Value = serde_json::from_slice(&std::fs::read(plan_path)?)?;
        ensure!(
            plan["completed"] == true,
            "reference execution plan is incomplete"
        );
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/original-sql-builder-cases.json"
        ))?;
        let cases = fixture["operations"]
            .as_array()
            .context("original operations")?;
        let plans = plan["cases"]
            .as_array()
            .context("reference execution cases")?;
        ensure!(
            cases.len() == 12 && plans.len() == 12,
            "incomplete original scope"
        );
        let mut down = crate::sql_sink::connect(&std::env::var("SQL_BUILDER_LIVE_TARGET")?).await?;
        down.execute("SET SESSION time_zone='+00:00'").await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut down)
            .await?;
        let cluster: String = sqlx::query_scalar(
            "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'",
        )
        .fetch_one(&mut down)
        .await?;
        ensure!(
            plan["server_version"] == version && plan["cluster_id"] == cluster,
            "Reference and actual SQL backend differs"
        );
        let mut observations = Vec::new();
        for cached in [false, true] {
            for (case, expected) in cases.iter().zip(plans) {
                ensure!(
                    case["root"] == expected["root"] && case["sequence"] == expected["sequence"],
                    "case identity differs"
                );
                ensure!(
                    case["sql"] == expected["go_sql"]
                        && case["arguments"] == expected["go_arguments"],
                    "original command changed"
                );
                reset(&mut down, expected).await?;
                let (_, cmd) = command(case);
                let affected = cmd
                    .sequence(
                        &mut down,
                        cached,
                        std::time::Duration::from_secs(10),
                        None,
                        &mut Vec::new(),
                    )
                    .await?;
                ensure!(
                    json!(affected) == expected["go_affected_rows"],
                    "affected-row count differs for {}:{} cached={cached}",
                    case["root"],
                    case["sequence"]
                );
                let rows = snapshot(
                    &mut down,
                    expected["select_sql"].as_str().context("snapshot SQL")?,
                )
                .await?;
                ensure!(
                    json!(rows) == expected["go_after"],
                    "actual SQL results differ for {}:{} cached={cached}",
                    case["root"],
                    case["sequence"]
                );
                ensure!(
                    rows.iter()
                        .any(|row| json!(row) == expected["isolation_row"]),
                    "command changed an unrelated row"
                );
                observations.push(json!({"root":case["root"],"sequence":case["sequence"],"cached":cached,
                "before":expected["go_before"],"after":rows,"isolation_row":expected["isolation_row"],
                "go_affected_rows":expected["go_affected_rows"],"rust_affected_rows":affected}));
            }
        }
        // The additive driver option must preserve SQLx's own matched-row default.
        // The routed no-op UPDATE distinguishes matched rows from changed rows.
        let no_op_case = &cases[4];
        let no_op_plan = &plans[4];
        ensure!(
            no_op_case["root"] == "TestBuildDMLUsesRoutedTargetTable"
                && no_op_case["sequence"] == 3,
            "no-op UPDATE fixture differs"
        );
        ensure!(
            no_op_plan["go_affected_rows"] == 0,
            "reference no-op UPDATE changed rows"
        );
        let mut default_driver =
            MySqlConnection::connect(&std::env::var("SQL_BUILDER_LIVE_TARGET")?).await?;
        let mut driver_defaults = Vec::new();
        for cached in [false, true] {
            reset(&mut default_driver, no_op_plan).await?;
            let (_, command) = command(no_op_case);
            let affected = command
                .sequence(
                    &mut default_driver,
                    cached,
                    std::time::Duration::from_secs(10),
                    None,
                    &mut Vec::new(),
                )
                .await?;
            ensure!(affected == 1, "SQLx's matched-row default changed");
            let rows = snapshot(
                &mut default_driver,
                no_op_plan["select_sql"].as_str().unwrap(),
            )
            .await?;
            ensure!(
                json!(rows) == no_op_plan["go_after"],
                "driver-default control changed rows"
            );
            driver_defaults.push(
                json!({"cached":cached,"default_sqlx_affected_rows":affected,
            "go_and_ticdc_affected_rows":0}),
            );
        }
        default_driver.close().await?;
        let case = &cases[10];
        let expected = &plans[10];
        ensure!(
            case["root"] == "TestBuildUpdate" && case["sequence"] == 1,
            "negative-control fixture differs"
        );
        let mut controls = Vec::new();
        reset(&mut down, expected).await?;
        let (table, mut cmd) = command(case);
        ensure!(
            cmd.literal.contains(table.target_qualified()),
            "control target absent"
        );
        cmd.literal = cmd
            .literal
            .replace(table.target_qualified(), "`sql_builder_missing`.`missing`");
        let error = cmd
            .sequence(
                &mut down,
                false,
                std::time::Duration::from_secs(10),
                None,
                &mut Vec::new(),
            )
            .await
            .unwrap_err();
        let rows = snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
        ensure!(
            json!(rows) == expected["go_before"],
            "rejected target changed source table"
        );
        controls.push(json!({"name":"wrong_target","rejected":true,"error":format!("{error:#}")}));
        reset(&mut down, expected).await?;
        let (_, mut cmd) = command(case);
        ensure!(
            matches!(cmd.args.last(), Some(Arg::Signed(1))),
            "control predicate differs"
        );
        *cmd.args.last_mut().unwrap() = Arg::Signed(9999);
        cmd.sequence(
            &mut down,
            true,
            std::time::Duration::from_secs(10),
            None,
            &mut Vec::new(),
        )
        .await?;
        let rows = snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
        ensure!(
            json!(rows) != expected["go_after"] && json!(rows) == expected["go_before"],
            "wrong predicate escaped row comparison"
        );
        controls.push(json!({"name":"wrong_prepared_predicate","mismatch_detected":true}));
        reset(&mut down, expected).await?;
        let (_, mut cmd) = command(case);
        ensure!(
            cmd.literal.matches("X'7465737432'").count() == 1,
            "control updated value differs"
        );
        cmd.literal = cmd.literal.replace("X'7465737432'", "X'77726f6e67'");
        cmd.sequence(
            &mut down,
            false,
            std::time::Duration::from_secs(10),
            None,
            &mut Vec::new(),
        )
        .await?;
        let rows = snapshot(&mut down, expected["select_sql"].as_str().unwrap()).await?;
        ensure!(
            json!(rows) != expected["go_after"],
            "wrong literal value escaped row comparison"
        );
        controls.push(json!({"name":"wrong_literal_value","mismatch_detected":true}));
        down.close().await?;
        println!(
            "SQL_BUILDER_LIVE {}",
            json!({"completed":true,"server_version":version,"cluster_id":cluster,
        "observations":observations,"negative_controls":controls,"driver_found_rows_defaults":driver_defaults,
        "all_affected_row_counts_match_go":true,"actual_production_sequence_executed":true,
        "direct_prepared_connection":true,"original_case_credit":0,"full_goal_complete":false})
        );
        Ok(())
    }
}

#[cfg(test)]
mod generated_predicate_tests {
    //! Compare production predicate selection and KV decoding with the reference builders.
    use super::*;
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/generated-sql-builder-cases.json"
        ))
        .unwrap()
    }

    fn table(case: &Value) -> Table {
        let mut table = Table::from_value_mode(
            &case["table_info"],
            "test",
            case["source_table"].as_str().unwrap(),
            true,
        )
        .unwrap();
        table
            .set_target(crate::table_route::Name::new(
                case["target_schema"].as_str().unwrap(),
                case["target_table"].as_str().unwrap(),
            ))
            .unwrap();
        table
    }

    fn row_values(value: &Value) -> Vec<String> {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|value| {
                if value.is_null() {
                    "NULL".into()
                } else {
                    value.as_i64().unwrap().to_string()
                }
            })
            .collect()
    }

    fn preimage(table: &Table, name: &str) -> (Vec<u8>, Vec<u8>) {
        // These are actual TiDB KV fixtures. Only the physical table ID is remapped.
        let source: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/generated-tables.json"
        ))
        .unwrap();
        let kind = if matches!(name, "virtual_key" | "mixed_handle") {
            "generated_virtual_key"
        } else {
            "generated_key"
        };
        let fixture = source["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == kind)
            .unwrap();
        let sample = &fixture["rows"][0];
        let encoded = sample["key"].as_str().unwrap();
        let mut key = encoded
            .as_bytes()
            .chunks_exact(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect::<Vec<_>>();
        key[1..9].copy_from_slice(&((table.id as u64) ^ (1 << 63)).to_be_bytes());
        let row = match name {
            // V2 header: no non-NULL columns, two NULL column IDs (v=1, g=2).
            "keyless_null" => vec![0x80, 0, 0, 0, 2, 0, 1, 2],
            "zero_columns" => vec![0x80, 0, 0, 0, 0, 0],
            _ => STANDARD.decode(sample["row"].as_str().unwrap()).unwrap(),
        };
        (key, row)
    }

    fn arguments(command: &Command) -> Value {
        json!(command
            .args
            .iter()
            .map(|arg| match arg {
                Arg::Null => json!({"type":"<nil>","value":null}),
                Arg::Signed(value) => json!({"type":"int64","value":value}),
                _ => panic!("integer witness selected a different argument type"),
            })
            .collect::<Vec<_>>())
    }

    #[test]
    fn generated_sql_predicates_match_reference_builders_and_kv_preimages() {
        let fixture = fixture();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 28);
        let mut observed = Vec::new();
        for case in cases {
            let table = table(case);
            let kind = match case["kind"].as_str().unwrap() {
                "insert" => Kind::Insert,
                "delete" => Kind::Delete,
                "update" => Kind::Update,
                _ => unreachable!(),
            };
            let values = row_values(&case["current"]);
            let (key, raw) = preimage(&table, case["name"].as_str().unwrap());
            let keys = if kind == Kind::Insert {
                Vec::new()
            } else {
                table.dml_key_values(&key, &raw).unwrap()
            };
            let command = Command::single(
                &table,
                &values,
                &keys,
                kind,
                case["safe_mode"].as_bool().unwrap(),
                true,
            )
            .unwrap();
            assert_eq!(command.template, case["sql"].as_str().unwrap(), "{case}");
            assert_eq!(arguments(&command), case["arguments"], "{case}");
            assert_eq!(
                command.is_empty(),
                case["command_empty"].as_bool().unwrap(),
                "{case}"
            );
            assert_eq!(command.template.matches('?').count(), command.args.len());
            observed.push(
                json!({"name":case["name"],"kind":case["kind"],"safe_mode":case["safe_mode"],
            "go_sql":case["sql"],"rust_sql":command.template,
            "go_arguments":case["arguments"],"rust_arguments":arguments(&command),
            "go_empty":case["command_empty"],"rust_empty":command.is_empty()}),
            );
        }
        let null_delete = observed
            .iter()
            .find(|row| row["name"] == "keyless_null" && row["kind"] == "delete")
            .unwrap();
        assert_eq!(null_delete["rust_empty"], false);
        assert_eq!(null_delete["rust_arguments"], json!([]));
        println!(
            "GENERATED_SQL_DIFFERENTIAL {}",
            json!({"completed":true,"observations":observed})
        );
    }

    #[test]
    fn virtual_snapshot_identity_stays_separate_from_native_dml_predicates() {
        let fixture = fixture();
        let case = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == "virtual_key" && case["kind"] == "delete")
            .unwrap();
        let table = table(case);
        assert!(table.virtual_key() && table.needs_old_value());
        assert_eq!(table.key_names(), "`g`");
        let previous = row_values(&case["previous"]);
        assert_eq!(table.key_literals(&previous).unwrap(), ["20"]);
        assert_eq!(
            table
                .cursor(&table.cursor_text(&previous).unwrap())
                .unwrap(),
            ["20"]
        );
        let (key, raw) = preimage(&table, "virtual_key");
        assert_eq!(table.dml_key_values(&key, &raw).unwrap(), ["10"]);
        assert_eq!(table.dml_key_columns(), [0]);
    }

    #[tokio::test]
    #[ignore = "requires SQL_PREDICATE_TEST_SOCKET pointing to an isolated MySQL"]
    async fn exact_row_predicates_preserve_bystanders() -> Result<()> {
        use sqlx::{Connection, Executor};
        use std::time::Duration;

        let options = sqlx::mysql::MySqlConnectOptions::new()
            .username("root")
            .socket(std::env::var("SQL_PREDICATE_TEST_SOCKET")?);
        let mut down = MySqlConnection::connect_with(&options).await?;
        let fixture = fixture();
        let case = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "mixed_handle")
            .unwrap();
        let mut raw = case["table_info"].clone();
        let mut col = raw["cols"][0].clone();
        col["name"] = json!({"O":"b","L":"b"});
        col["id"] = json!(3);
        col["offset"] = json!(2);
        raw["cols"].as_array_mut().unwrap().push(col);
        raw["cols"][1]["generated_expr_string"] = json!("b + 10");
        raw["cols"][1]["dependences"] = json!({"b":{}});
        let db = format!("predicate_{}", uuid::Uuid::new_v4().simple());
        down.execute(format!("CREATE DATABASE `{db}`").as_str())
            .await?;
        let result = async {
        let mixed = Table::from_value(&raw, &db, "mixed")?;
        let mut key = mixed.prefix.clone();
        key.extend_from_slice(&(1u64 << 63).to_be_bytes());
        let before = [0x80,0,2,0,0,0,1,3,1,0,2,0,7,2];
        let old = mixed.dml_key_values(&key, &before)?;
        assert_eq!(old, ["7", "2"]);
        down.execute(format!("CREATE TABLE {}(v INT NOT NULL,g INT AS (b+10) VIRTUAL NOT NULL,b INT NOT NULL,UNIQUE KEY(g,v))", mixed.qualified).as_str()).await?;
        raw["cols"].as_array_mut().unwrap().truncate(1);
        raw["index_info"] = json!([]);
        raw["cols"][0]["type"] = json!({"Tp":15,"Flen":20,"Flag":1,"Charset":"utf8mb4","Collate":"utf8mb4_general_ci"});
        let weak = Table::from_value_mode(&raw, &db, "weak", true)?;
        down.execute(format!("CREATE TABLE {}(v VARCHAR(20) COLLATE utf8mb4_general_ci NOT NULL)", weak.qualified).as_str()).await?;

        for cached in [false, true] {
            for kind in [Kind::Delete, Kind::Update] {
                down.execute(format!("INSERT INTO {} (v,b) VALUES (7,1),(7,2)", mixed.qualified).as_str()).await?;
                let values = vec!["8".into(), "NULL".into(), "2".into()];
                let affected = Command::single(&mixed, &values, &old, kind, false, cached)?
                    .sequence(&mut down, cached, Duration::from_secs(10), None, &mut Vec::new()).await?;
                assert_eq!(affected, 1);
                let actual: Vec<(i32,i32)> = sqlx::query_as(&format!("SELECT v,b FROM {} ORDER BY b", mixed.qualified)).fetch_all(&mut down).await?;
                assert_eq!(actual, if kind == Kind::Delete { vec![(7,1)] } else { vec![(7,1),(8,2)] });
                down.execute(format!("TRUNCATE TABLE {}", mixed.qualified).as_str()).await?;

                down.execute(format!("INSERT INTO {} VALUES ('A'),('a')", weak.qualified).as_str()).await?;
                let affected = Command::single(&weak, &["X'62'".into()], &["X'61'".into()], kind, false, cached)?
                    .sequence(&mut down, cached, Duration::from_secs(10), None, &mut Vec::new()).await?;
                assert_eq!(affected, 1);
                let actual: Vec<String> = sqlx::query_scalar(&format!("SELECT v FROM {} ORDER BY BINARY v", weak.qualified)).fetch_all(&mut down).await?;
                assert_eq!(actual, if kind == Kind::Delete { vec!["A"] } else { vec!["A","b"] });
                down.execute(format!("TRUNCATE TABLE {}", weak.qualified).as_str()).await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    }.await;
        down.execute(format!("DROP DATABASE `{db}`").as_str())
            .await?;
        result
    }
    // A protocol peer checks the transport boundary without starting a database.
    // Its OK packets witness execution only; they do not establish database effects.
    #[tokio::test]
    async fn empty_commands_preserve_pending_rows_but_null_delete_reaches_both_transports() {
        use sqlx::Connection;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn packet(stream: &mut tokio::net::TcpStream, sequence: u8, data: &[u8]) {
            assert!(data.len() < 65536);
            let mut wire = (data.len() as u32).to_le_bytes().to_vec();
            wire[3] = sequence;
            wire.extend_from_slice(data);
            stream.write_all(&wire).await.unwrap();
        }

        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
            let trace = requests.clone();
            let peer = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut greeting = vec![10];
                greeting.extend_from_slice(b"8.0.0-codex\0");
                greeting.extend_from_slice(&7u32.to_le_bytes());
                greeting.extend_from_slice(b"12345678\0");
                // MYSQL, PROTOCOL_41 and SECURE_CONNECTION; TLS is disabled locally.
                greeting.extend_from_slice(&0x8201u16.to_le_bytes());
                greeting.extend_from_slice(&[45, 2, 0, 0, 0, 0]);
                greeting.extend_from_slice(&[0; 10]);
                greeting.extend_from_slice(b"abcdefghijkl\0");
                packet(&mut stream, 0, &greeting).await;
                let mut authenticated = false;
                loop {
                    let mut header = [0; 4];
                    if stream.read_exact(&mut header).await.is_err() {
                        break;
                    }
                    let size = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
                    assert!(size > 0 && size < 65536);
                    let mut body = vec![0; size];
                    stream.read_exact(&mut body).await.unwrap();
                    if !authenticated {
                        authenticated = true;
                        packet(&mut stream, 2, &[0, 0, 0, 2, 0, 0, 0]).await;
                        continue;
                    }
                    let command = body[0];
                    if command == 1 {
                        break;
                    }
                    trace.lock().unwrap().push(json!({"command":command,
                    "sql":if matches!(command, 3 | 22) {
                        Some(std::str::from_utf8(&body[1..]).unwrap().to_owned())
                    } else { None }}));
                    match command {
                        3 | 23 => packet(&mut stream, 1, &[0, 1, 0, 2, 0, 0, 0]).await,
                        22 => packet(&mut stream, 1, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).await,
                        25 => {} // COM_STMT_CLOSE has no response.
                        _ => panic!("unexpected command {command}"),
                    }
                }
            });
            let options = sqlx::mysql::MySqlConnectOptions::new()
                .host("127.0.0.1")
                .port(port)
                .username("root")
                .ssl_mode(sqlx::mysql::MySqlSslMode::Disabled);
            let mut down = MySqlConnection::connect_with(&options).await.unwrap();
            requests.lock().unwrap().clear(); // Connection initialization completed.
            let fixture = fixture();
            let cases = fixture["cases"].as_array().unwrap();
            let mut observations = Vec::new();
            let mut expected_wire = Vec::new();
            for cached in [false, true] {
                let pending = Command {
                    literal: "DO 101 /* preserved queue */".into(),
                    template: "DO 101 /* preserved queue */".into(),
                    ..Command::default()
                };
                let pending_bytes = pending.bytes();
                let mut state = State {
                    active: true,
                    budget: 1,
                    bytes: pending_bytes,
                    queue: vec![pending],
                    settings: Some(Settings {
                        max_packet: 64 << 20,
                        cache: cached,
                    }),
                    ..Default::default()
                };
                for case in cases.iter().filter(|case| case["name"] == "zero_columns") {
                    let table = table(case);
                    let kind = match case["kind"].as_str().unwrap() {
                        "insert" => Kind::Insert,
                        "delete" => Kind::Delete,
                        "update" => Kind::Update,
                        _ => unreachable!(),
                    };
                    let build = || {
                        Command::single(
                            &table,
                            &[],
                            &[],
                            kind,
                            case["safe_mode"].as_bool().unwrap(),
                            cached,
                        )
                        .unwrap()
                    };
                    assert!(build().is_empty());
                    assert_eq!(
                        build()
                            .sequence(
                                &mut down,
                                cached,
                                Duration::from_secs(1),
                                None,
                                &mut Vec::new()
                            )
                            .await
                            .unwrap(),
                        0
                    );
                    state.enqueue(&mut down, build()).await.unwrap();
                    assert_eq!(state.execute(&mut down, build()).await.unwrap(), 0);
                    assert_eq!(state.queue.len(), 1);
                    assert_eq!(state.bytes, pending_bytes);
                    assert!(!state.fallback);
                    observations.push(json!({"cached":cached,"kind":case["kind"],
                    "safe_mode":case["safe_mode"],"paths_checked":3,
                    "pending_commands":state.queue.len(),"pending_bytes":state.bytes}));
                }
                state.flush(&mut down).await.unwrap();
                assert!(state.queue.is_empty() && state.bytes == 0);
                expected_wire.push(json!({"command":3,"sql":"DO 101 /* preserved queue */"}));
                let case = cases
                    .iter()
                    .find(|case| case["name"] == "keyless_null" && case["kind"] == "delete")
                    .unwrap();
                let table = table(case);
                let (key, raw) = preimage(&table, "keyless_null");
                let keys = table.dml_key_values(&key, &raw).unwrap();
                let command =
                    Command::single(&table, &[], &keys, Kind::Delete, false, true).unwrap();
                assert!(!command.is_empty() && command.args.is_empty());
                assert_eq!(
                    command
                        .sequence(
                            &mut down,
                            cached,
                            Duration::from_secs(1),
                            None,
                            &mut Vec::new()
                        )
                        .await
                        .unwrap(),
                    1
                );
                expected_wire.push(json!({"command":if cached {22} else {3},"sql":case["sql"]}));
                if cached {
                    expected_wire.push(json!({"command":23,"sql":null}));
                }
            }
            let actual = requests.lock().unwrap().clone();
            assert_eq!(actual, expected_wire);
            assert_eq!(observations.len(), 8);
            println!(
                "GENERATED_SQL_NOOP_WIRE {}",
                json!({"completed":true,
            "no_command_path_calls":24,"observations":observations,"wire_requests":actual,
            "null_delete_executions":2,"database_effects_verified":false})
            );
            down.close().await.unwrap();
            peer.await.unwrap();
        })
        .await
        .expect("local SQL protocol witness exceeded five seconds");
    }
    async fn generated_live_snapshot(
        down: &mut MySqlConnection,
        query: &str,
    ) -> Result<Vec<Vec<String>>> {
        let rows = sqlx::query(query).fetch_all(down).await?;
        let mut result = Vec::new();
        for row in rows {
            let mut values = Vec::new();
            for index in 0..row.len() {
                values.push(
                    row.try_get::<Option<String>, _>(index)?
                        .map_or("N".into(), |value| format!("X{value}")),
                );
            }
            result.push(values);
        }
        result.sort();
        Ok(result)
    }

    async fn generated_live_reset(down: &mut MySqlConnection, plan: &Value) -> Result<()> {
        let create = plan["create_sql"].as_str().context("generated CREATE")?;
        let qualified = create
            .strip_prefix("CREATE TABLE ")
            .context("generated CREATE prefix")?
            .split_once(" (")
            .context("generated CREATE columns")?
            .0;
        sqlx::Executor::execute(&mut *down, "CREATE DATABASE IF NOT EXISTS `target_db`").await?;
        sqlx::Executor::execute(
            &mut *down,
            format!("DROP TABLE IF EXISTS {qualified}").as_str(),
        )
        .await?;
        sqlx::Executor::execute(&mut *down, create).await?;
        for value in plan["seed_values"].as_array().context("seed values")? {
            sqlx::query(plan["seed_sql"].as_str().context("seed SQL")?)
                .bind(value.as_i64())
                .execute(&mut *down)
                .await?;
        }
        ensure!(
            json!(
                generated_live_snapshot(down, plan["select_sql"].as_str().context("select SQL")?)
                    .await?
            ) == plan["go_before"],
            "Reference and actual generated starting rows differ"
        );
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires disposable GENERATED_SQL_LIVE_TARGET and reference GENERATED_SQL_LIVE_PLAN"]
    async fn generated_sql_builders_match_database_effects_in_both_transports() -> Result<()> {
        let plan: Value =
            serde_json::from_slice(&std::fs::read(std::env::var("GENERATED_SQL_LIVE_PLAN")?)?)?;
        ensure!(
            plan["completed"] == true
                && plan["cases"]
                    .as_array()
                    .is_some_and(|rows| rows.len() == 24),
            "incomplete generated reference plan"
        );
        let mut down =
            crate::sql_sink::connect(&std::env::var("GENERATED_SQL_LIVE_TARGET")?).await?;
        sqlx::Executor::execute(&mut down, "SET SESSION time_zone='+00:00'").await?;
        let version: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&mut down)
            .await?;
        let backend = plan["backend"].as_str().unwrap_or("tidb");
        let identity_query = match backend {
            "tidb" if version.contains("TiDB-v8.5.8") => {
                "SELECT VARIABLE_VALUE FROM mysql.tidb WHERE VARIABLE_NAME='cluster_id'"
            }
            "mysql" if version == "8.0.36" => "SELECT @@server_uuid",
            _ => anyhow::bail!("unsupported generated SQL backend: {backend} {version}"),
        };
        let cluster: String = sqlx::query_scalar(identity_query)
            .fetch_one(&mut down)
            .await?;
        ensure!(
            plan["server_version"] == version && plan["cluster_id"] == cluster,
            "generated Reference and actual backend differs"
        );
        let fixture = fixture();
        let cases = fixture["cases"].as_array().unwrap();
        let mut observations = Vec::new();
        for cached in [false, true] {
            for expected in plan["cases"].as_array().unwrap() {
                let case = cases
                    .iter()
                    .find(|case| {
                        case["name"] == expected["name"]
                            && case["kind"] == expected["kind"]
                            && case["safe_mode"] == expected["safe_mode"]
                    })
                    .context("reference builder case")?;
                ensure!(
                    case["sql"] == expected["go_sql"]
                        && case["arguments"] == expected["go_arguments"],
                    "original generated command differs"
                );
                generated_live_reset(&mut down, expected).await?;
                let table = table(case);
                let kind = match case["kind"].as_str().unwrap() {
                    "insert" => Kind::Insert,
                    "delete" => Kind::Delete,
                    "update" => Kind::Update,
                    _ => unreachable!(),
                };
                let (key, raw) = preimage(&table, case["name"].as_str().unwrap());
                let keys = if kind == Kind::Insert {
                    Vec::new()
                } else {
                    table.dml_key_values(&key, &raw)?
                };
                let command = Command::single(
                    &table,
                    &row_values(&case["current"]),
                    &keys,
                    kind,
                    case["safe_mode"].as_bool().unwrap(),
                    true,
                )?;
                let affected = command
                    .sequence(
                        &mut down,
                        cached,
                        std::time::Duration::from_secs(10),
                        None,
                        &mut Vec::new(),
                    )
                    .await?;
                let rows =
                    generated_live_snapshot(&mut down, expected["select_sql"].as_str().unwrap())
                        .await?;
                ensure!(
                    json!(affected) == expected["go_affected_rows"]
                        && json!(rows) == expected["go_after"],
                    "generated database effects differ: {expected} cached={cached}"
                );
                ensure!(
                    rows.iter().any(|row| json!(row) == expected["bystander"]),
                    "generated command changed bystander"
                );
                observations.push(json!({"name":case["name"],"kind":case["kind"],"safe_mode":case["safe_mode"],"cached":cached,
                "go_affected_rows":expected["go_affected_rows"],"rust_affected_rows":affected,"before":expected["go_before"],"after":rows,"bystander":expected["bystander"]}));
            }
        }
        let mut controls = Vec::new();
        for (name, kind, cached, mutation) in [
            ("keyless_stored", "delete", false, "missing_limit"),
            ("virtual_key", "delete", true, "wrong_prepared_key"),
            ("stored_key", "insert", false, "wrong_literal_value"),
        ] {
            let expected = plan["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["name"] == name && row["kind"] == kind && row["safe_mode"] == false)
                .unwrap();
            let case = cases
                .iter()
                .find(|row| row["name"] == name && row["kind"] == kind && row["safe_mode"] == false)
                .unwrap();
            generated_live_reset(&mut down, expected).await?;
            let table = table(case);
            let (key, raw) = preimage(&table, name);
            let mut keys = if kind == "insert" {
                Vec::new()
            } else {
                table.dml_key_values(&key, &raw)?
            };
            let mut values = row_values(&case["current"]);
            if mutation == "wrong_prepared_key" {
                keys = vec!["90".into()];
            }
            if mutation == "wrong_literal_value" {
                values[0] = "12".into();
            }
            let mut command = Command::single(
                &table,
                &values,
                &keys,
                if kind == "insert" {
                    Kind::Insert
                } else {
                    Kind::Delete
                },
                false,
                true,
            )?;
            if mutation == "missing_limit" {
                command.literal = command.literal.replace(" LIMIT 1", "");
            }
            let affected = command
                .sequence(
                    &mut down,
                    cached,
                    std::time::Duration::from_secs(10),
                    None,
                    &mut Vec::new(),
                )
                .await?;
            let rows = generated_live_snapshot(&mut down, expected["select_sql"].as_str().unwrap())
                .await?;
            ensure!(
                json!(affected) != expected["go_affected_rows"]
                    || json!(rows) != expected["go_after"],
                "corrupted generated command escaped detection"
            );
            controls.push(json!({"case":mutation,"detected":true,"go_affected_rows":expected["go_affected_rows"],"rust_affected_rows":affected,
            "rows_differ":json!(rows) != expected["go_after"],"bystander_retained":rows.iter().any(|row| json!(row) == expected["bystander"])}));
        }
        println!(
            "GENERATED_SQL_LIVE {}",
            json!({"completed":true,"server_version":version,"cluster_id":cluster,"backend":backend,
        "observations":observations,"negative_controls":controls,"original_Go_root_credit":0})
        );
        Ok(())
    }
}

#[cfg(test)]
mod batch_tests {
    //! Execute reference row-compaction and command assertions through production Rust code.
    use super::*;
    use crate::sql_compaction::{self, Change, Event};
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde_json::{json, Value};

    fn cases(root: &str) -> Vec<Value> {
        let rows: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/batch-sql-original.json"
        ))
        .unwrap();
        assert_eq!(rows.len(), 37);
        rows.into_iter().filter(|row| row["test"] == root).collect()
    }

    fn table(event: &Value) -> Table {
        Table::from_value(
            &event["table_info"],
            event["schema"].as_str().unwrap(),
            event["table"].as_str().unwrap(),
        )
        .unwrap()
    }

    fn literals(table: &Table, event: &Value, row: &Value) -> Vec<String> {
        let row = row.as_array().unwrap();
        if row.is_empty() {
            return Vec::new();
        }
        let columns = event["table_info"]["cols"].as_array().unwrap();
        assert_eq!(row.len(), columns.len());
        table
            .columns
            .iter()
            .map(|column| {
                let position = columns
                    .iter()
                    .position(|raw| raw["id"] == column.id)
                    .unwrap();
                let arg = &row[position];
                let value = &arg["value"];
                if value.is_null() {
                    return "NULL".into();
                }
                match column.tp {
                    1 | 2 | 3 | 8 | 9 => value.as_i64().unwrap().to_string(),
                    245 => format!(
                        "CAST(CONVERT({} USING utf8mb4) AS JSON)",
                        crate::codec::hex_literal(value.as_str().unwrap().as_bytes())
                    ),
                    _ => {
                        let bytes = match arg["type"].as_str().unwrap() {
                            "string" => value.as_str().unwrap().as_bytes().to_vec(),
                            "[]uint8" => STANDARD.decode(value.as_str().unwrap()).unwrap(),
                            other => panic!("unexpected reference batch argument type {other}"),
                        };
                        crate::codec::hex_literal(&bytes)
                    }
                }
            })
            .collect()
    }

    fn kind(value: &Value) -> Kind {
        match value.as_u64().unwrap() {
            0 => Kind::Delete,
            1 => Kind::Insert,
            2 => Kind::Update,
            _ => panic!("unexpected original RowType"),
        }
    }

    fn events(case: &Value, table: &Table) -> Vec<Event> {
        case["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| {
                assert_eq!(table.fingerprint, self::table(event).fingerprint);
                Event {
                    commit: event["commit"].as_u64().unwrap(),
                    replicating: event["replicating"].as_u64().unwrap(),
                    rows: event["rows"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|row| {
                            let kind = kind(&row["kind"]);
                            let previous = literals(table, event, &row["before"]);
                            let values = literals(table, event, &row["after"]);
                            let keys = if kind == Kind::Insert {
                                Vec::new()
                            } else {
                                table.key_literals(&previous).unwrap()
                            };
                            Change {
                                kind,
                                before: if kind == Kind::Insert {
                                    Vec::new()
                                } else {
                                    table.compaction_key(&keys).unwrap()
                                },
                                after: if kind == Kind::Delete {
                                    Vec::new()
                                } else {
                                    table
                                        .compaction_key(&table.key_literals(&values).unwrap())
                                        .unwrap()
                                },
                                row: Row {
                                    keys,
                                    values,
                                    audit: None,
                                },
                            }
                        })
                        .collect(),
                }
            })
            .collect()
    }

    fn argument(arg: &Arg) -> Value {
        match arg {
            Arg::Null => json!({"type":"<nil>", "value":null}),
            Arg::Signed(value) => json!({"type":"int64", "value":value}),
            Arg::Text(value) => json!({"type":"string", "value":value}),
            Arg::TextBytes(value) => {
                json!({"type":"string", "value":std::str::from_utf8(value).unwrap()})
            }
            Arg::Bytes(value) => json!({"type":"[]uint8", "value":STANDARD.encode(value)}),
            other => panic!("unexpected Rust batch argument {other:?}"),
        }
    }

    fn command(command: Command, kind: Kind) -> Value {
        assert_eq!(command.template.matches('?').count(), command.args.len());
        json!({"sql":command.template, "args":command.args.iter().map(argument).collect::<Vec<_>>(),
        "kind":match kind { Kind::Delete => 0, Kind::Insert => 1, Kind::Update => 2 }})
    }

    fn run(case: &Value) -> Vec<Value> {
        let table = table(&case["events"][0]);
        let spec = crate::sql_batch::Spec {
            enabled: case["config"]["enabled"].as_bool().unwrap(),
            max_rows: case["config"]["max_rows"]
                .as_u64()
                .unwrap()
                .try_into()
                .unwrap(),
            ..Default::default()
        };
        let direct = matches!(case["operation"].as_str().unwrap(), "safe" | "unsafe");
        let forced = case["operation"] == "safe" || case["config"]["safe_mode"] == true;
        let prepared = sql_compaction::prepare(
            events(case, &table),
            &table,
            &spec,
            forced,
            case["config"]["error_safe"].as_bool().unwrap(),
            direct.then_some(true),
        )
        .unwrap();
        let mut commands = Vec::new();
        for prepared in prepared {
            assert!(
                !prepared.normal,
                "original multi-row input did not enter production batching"
            );
            for kind in [Kind::Delete, Kind::Update, Kind::Insert] {
                let rows = prepared
                    .rows
                    .iter()
                    .filter(|change| change.kind == kind)
                    .map(|change| change.row.clone())
                    .collect::<Vec<_>>();
                for rows in rows.chunks(spec.limit(kind)) {
                    if kind == Kind::Update && case["config"]["is_tidb"] == false {
                        for row in rows {
                            commands.push(command(
                                Command::batch_update(&table, &row.values, &row.keys, true)
                                    .unwrap(),
                                kind,
                            ));
                        }
                    } else {
                        commands.push(command(
                            Command::grouped(
                                &table,
                                rows,
                                kind,
                                prepared.safe,
                                spec.where_v2,
                                true,
                            )
                            .unwrap(),
                            kind,
                        ));
                    }
                }
            }
        }
        commands
    }

    fn canonicalize_safe_rows(commands: &mut [Value], columns: usize) {
        for command in commands {
            if command["kind"] != 1 {
                continue;
            }
            let args = command["args"].as_array_mut().unwrap();
            assert_eq!(args.len() % columns, 0);
            let mut rows = args
                .chunks_exact(columns)
                .map(|row| row.to_vec())
                .collect::<Vec<_>>();
            rows.sort_by_key(|row| serde_json::to_string(row).unwrap());
            *args = rows.into_iter().flatten().collect();
        }
    }

    fn check(case: &Value) {
        let mut actual = run(case);
        let mut expected = case["commands"].as_array().unwrap().clone();
        if case["operation"] == "safe" {
            // The original assertions explicitly admit permutations of complete
            // INSERT tuples from map iteration. SQL phases remain ordered.
            let columns = table(&case["events"][0]).columns.len();
            canonicalize_safe_rows(&mut actual, columns);
            canonicalize_safe_rows(&mut expected, columns);
        }
        assert_eq!(actual, expected, "{} {}", case["test"], case["events"]);
        println!(
            "PINNED_BATCH_SQL {}",
            json!({"test":case["test"],"operation":case["operation"],
        "commands":actual,"completed":true})
        );
    }

    #[test]
    fn original_generate_batch_sql_in_unsafe_mode() {
        let cases = cases("TestGenerateBatchSQLInUnSafeMode");
        assert_eq!(cases.len(), 14);
        for case in cases {
            assert_eq!(case["operation"], "unsafe");
            check(&case);
        }
    }

    #[test]
    fn original_generate_batch_sql_in_safe_mode() {
        let cases = cases("TestGenerateBatchSQLInSafeMode");
        assert_eq!(cases.len(), 13);
        for case in cases {
            assert_eq!(case["operation"], "safe");
            check(&case);
        }
    }

    #[test]
    fn original_prepare_dmls_with_not_null_unique_key() {
        let cases = cases("TestPrepareDMLsWithNotNullUniqueKey");
        assert_eq!(cases.len(), 1);
        let case = &cases[0];
        assert_eq!(case["operation"], "prepare");
        let table = table(&case["events"][0]);
        assert!(!table.primary && !table.keyless());
        assert_eq!(table.keys.len(), 1);
        assert_eq!(table.columns[table.keys[0].0].name, "a");
        check(case);
    }

    #[test]
    fn original_prepare_dmls_with_expression_index() {
        let cases = cases("TestPrepareDMLsWithExpressionIndex");
        assert_eq!(cases.len(), 2);
        let case = cases
            .iter()
            .find(|case| case["operation"] == "prepare")
            .unwrap();
        let table = table(&case["events"][0]);
        let cols = case["events"][0]["table_info"]["cols"].as_array().unwrap();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols.iter().filter(|col| col["hidden"] == true).count(), 1);
        assert_eq!(
            table
                .columns
                .iter()
                .map(|col| col.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "j"]
        );
        // Rust keeps hidden index metadata in its schema fingerprint while its
        // decoded rows contain visible columns. TiCDC carries a third setup operand.
        let retained: Value = serde_json::from_str(&table.fingerprint).unwrap();
        assert_eq!(retained["cols"], case["events"][0]["table_info"]["cols"]);
        assert_eq!(
            case["events"][0]["rows"][0]["after"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        let eligible = cases
            .iter()
            .find(|case| case["operation"] == "eligible")
            .unwrap();
        assert_eq!(eligible["actual"], true);
        assert!(crate::sql_batch::Spec::default().eligible(&table, 2));
        assert!(sql_compaction::uniform(&events(case, &table), false));
        check(case);
    }
}
