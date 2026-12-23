//! Native SQLmodel: arguments stay opaque while metadata selects their order.
use crate::codec::quote;
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet,
    fmt,
    sync::{Arc, Mutex, OnceLock},
};

mod multi;
#[cfg(test)]
mod tests;
pub(crate) use multi::{delete, insert, update, Strategy};

/// Go compares an interface value to nil; values otherwise pass through untouched.
pub(crate) trait Argument: Clone {
    fn is_null(&self) -> bool;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub(crate) struct TableName {
    pub schema: String,
    pub table: String,
    #[serde(rename = "TableID", default)]
    pub table_id: i64,
    #[serde(default)]
    pub is_partition: bool,
    #[serde(default)]
    pub target_schema: String,
    #[serde(default)]
    pub target_table: String,
}
impl TableName {
    pub fn new(schema: &str, table: &str) -> Self {
        Self {
            schema: schema.into(),
            table: table.into(),
            table_id: 0,
            is_partition: false,
            target_schema: String::new(),
            target_table: String::new(),
        }
    }
    pub fn qualified(&self) -> String {
        format!(
            "{}.{}",
            quote(if self.target_schema.is_empty() {
                &self.schema
            } else {
                &self.target_schema
            }),
            quote(if self.target_table.is_empty() {
                &self.table
            } else {
                &self.target_table
            })
        )
    }
}
impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.schema, self.table)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct TableInfo {
    pub schema: String,
    pub table: String,
    pub native: Value,
    pub columns: Vec<Value>,
    pub indices: Vec<Value>,
}
impl TableInfo {
    pub fn new(schema: &str, table: &str, native: Value) -> Result<Self> {
        ensure!(native.is_object(), "table info must be an object");
        let array = |key: &str| -> Result<Vec<Value>> {
            if native[key].is_null() {
                Ok(Vec::new())
            } else {
                Ok(native[key]
                    .as_array()
                    .with_context(|| format!("table {key} must be an array"))?
                    .clone())
            }
        };
        let columns = array("cols")?;
        let indices = array("index_info")?;
        for column in &columns {
            name(column)?;
        }
        Ok(Self {
            schema: schema.into(),
            table: table.into(),
            native,
            columns,
            indices,
        })
    }
    pub fn generated_names(&self) -> BTreeSet<String> {
        generated_columns(&self.columns)
    }
}
pub(crate) fn name(column: &Value) -> Result<&str> {
    column["name"]["O"].as_str().context("column name")
}
fn lower(column: &Value) -> &str {
    column["name"]["L"].as_str().unwrap_or_default()
}
fn generated(column: &Value) -> bool {
    column["generated_expr_string"]
        .as_str()
        .is_some_and(|s| !s.is_empty())
}
pub(crate) fn virtual_generated(column: &Value) -> bool {
    generated(column) && column["generated_stored"] != true
}
pub(crate) fn generated_columns(columns: &[Value]) -> BTreeSet<String> {
    columns
        .iter()
        .filter(|c| generated(c))
        .map(|c| lower(c).to_owned())
        .collect()
}
pub(crate) fn values_holder(count: usize) -> String {
    format!("({})", vec!["?"; count].join(","))
}
fn index_columns(index: &Value) -> Result<&[Value]> {
    if index["idx_cols"].is_null() {
        Ok(&[])
    } else {
        index["idx_cols"]
            .as_array()
            .map(Vec::as_slice)
            .context("index columns")
    }
}
fn offset(column: &Value) -> Result<usize> {
    usize::try_from(
        column["offset"]
            .as_u64()
            .context("negative or missing column offset")?,
    )
    .context("column offset overflow")
}
pub(crate) fn rewrite_cols_offset(
    index: Option<&Value>,
    source: Option<&TableInfo>,
) -> Result<Option<Value>> {
    let (Some(index), Some(source)) = (index, source) else {
        return Ok(None);
    };
    let mut columns = Vec::new();
    for key in index_columns(index)? {
        let Some(column) = source.columns.iter().find(|c| lower(c) == lower(key)) else {
            return Ok(None);
        };
        columns.push(json!({"name":key["name"],"offset":column["offset"],"length":key["length"]}));
    }
    let mut result = index.clone();
    result["idx_cols"] = if columns.is_empty() {
        Value::Null
    } else {
        json!(columns)
    };
    Ok(Some(result))
}
pub(crate) fn all_cols_not_null(index: &Value, columns: &[Value]) -> Result<bool> {
    for key in index_columns(index)? {
        let column = columns
            .get(offset(key)?)
            .context("index offset outside table columns")?;
        if column["type"]["Flag"].as_u64().unwrap_or_default() & 1 == 0 || virtual_generated(column)
        {
            return Ok(false);
        }
    }
    Ok(true)
}
fn primary_index(table: &TableInfo) -> Option<Value> {
    if table.native["pk_is_handle"] != true {
        return None;
    }
    let column = table
        .columns
        .iter()
        .find(|c| c["type"]["Flag"].as_u64().unwrap_or_default() & 2 != 0)?;
    Some(
        json!({"id":0,"idx_name":{"O":"","L":""},"tbl_name":{"O":table.table,"L":table.table},"idx_cols":[{"name":column["name"],"offset":column["offset"],"length":-1}],"state":5,"backfill_state":0,"comment":"","index_type":1,"is_unique":true,"is_primary":true,"is_invisible":false,"is_global":false,"mv_index":false,"vector_index":null,"partial_condition_expr_string":""}),
    )
}
#[derive(Clone, Debug, Default)]
pub(crate) struct WhereHandle {
    pub unique_not_null: Option<Value>,
    pub unique: Vec<Value>,
}
impl WhereHandle {
    pub fn new(source: &TableInfo, target: &TableInfo) -> Result<Self> {
        let mut result = Self::default();
        let mut indices = target.indices.clone();
        if let Some(index) = primary_index(target) {
            indices.push(index)
        }
        for index in indices {
            if index["is_unique"] != true || index["state"] != 5 {
                continue;
            }
            let Some(rewritten) = rewrite_cols_offset(Some(&index), Some(source))? else {
                continue;
            };
            result.unique.push(rewritten.clone());
            if rewritten["is_primary"] == true {
                result.unique_not_null = Some(rewritten);
                continue;
            }
            if result.unique_not_null.is_none() && all_cols_not_null(&index, &target.columns)? {
                result.unique_not_null = Some(rewritten)
            }
        }
        Ok(result)
    }
    #[cfg(test)]
    pub fn from_native(value: &Value) -> Result<Self> {
        Ok(Self {
            unique_not_null: value
                .get("UniqueNotNullIdx")
                .filter(|v| !v.is_null())
                .cloned(),
            unique: if value["UniqueIdxs"].is_null() {
                Vec::new()
            } else {
                value["UniqueIdxs"]
                    .as_array()
                    .context("unique indices")?
                    .clone()
            },
        })
    }
    #[cfg(test)]
    pub fn native(&self) -> Value {
        json!({"UniqueNotNullIdx":self.unique_not_null,"UniqueIdxs":if self.unique.is_empty(){Value::Null}else{json!(self.unique)}})
    }
    pub fn choose<V: Argument>(&mut self, data: &[V]) -> Result<Option<Value>> {
        if let Some(index) = &self.unique_not_null {
            return Ok(Some(index.clone()));
        }
        for i in 0..self.unique.len() {
            let mut usable = true;
            for column in index_columns(&self.unique[i])? {
                if data
                    .get(offset(column)?)
                    .context("index offset outside row")?
                    .is_null()
                {
                    usable = false;
                    break;
                }
            }
            if usable {
                self.unique.swap(0, i);
                return Ok(Some(self.unique[0].clone()));
            }
        }
        Ok(None)
    }
    /// Writer projections may already supply an authoritative identity tuple.
    pub fn for_columns(table: &TableInfo, columns: &[usize]) -> Result<Self> {
        let keys = columns
            .iter()
            .map(|i| {
                let column = table.columns.get(*i).context("projected key offset")?;
                Ok(json!({"name":column["name"],"offset":i,"length":-1}))
            })
            .collect::<Result<Vec<_>>>()?;
        let index = json!({"idx_cols":keys});
        Ok(Self {
            unique_not_null: Some(index.clone()),
            unique: vec![index],
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum ChangeType {
    Insert = 1,
    Update = 2,
    Delete = 3,
}
impl fmt::Display for ChangeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Insert => "ChangeInsert",
            Self::Update => "ChangeUpdate",
            Self::Delete => "ChangeDelete",
        })
    }
}
pub(crate) fn calculate_type<V>(pre: Option<&[V]>, post: Option<&[V]>) -> Result<ChangeType> {
    match (pre, post) {
        (None, Some(_)) => Ok(ChangeType::Insert),
        (Some(_), Some(_)) => Ok(ChangeType::Update),
        (Some(_), None) => Ok(ChangeType::Delete),
        (None, None) => bail!("preValues and postValues can't both be nil"),
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum DmlType {
    Insert = 1,
    Replace = 2,
    InsertOnDuplicateUpdate = 3,
    Update = 4,
    Delete = 5,
}
impl TryFrom<u64> for DmlType {
    type Error = anyhow::Error;
    fn try_from(v: u64) -> Result<Self> {
        match v {
            1 => Ok(Self::Insert),
            2 => Ok(Self::Replace),
            3 => Ok(Self::InsertOnDuplicateUpdate),
            4 => Ok(Self::Update),
            5 => Ok(Self::Delete),
            _ => bail!("illegal type for GenSQL"),
        }
    }
}
impl fmt::Display for DmlType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Insert => "DMLInsert",
            Self::Replace => "DMLReplace",
            Self::InsertOnDuplicateUpdate => "DMLInsertOnDuplicateUpdate",
            Self::Update => "DMLUpdate",
            Self::Delete => "DMLDelete",
        })
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Session {
    pub time_zone: Option<String>,
}
impl Session {
    pub fn default_context() -> Arc<Self> {
        static DEFAULT: OnceLock<Arc<Session>> = OnceLock::new();
        DEFAULT
            .get_or_init(|| Arc::new(Self { time_zone: None }))
            .clone()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Statement<V> {
    pub sql: String,
    pub args: Vec<V>,
}
impl<V> Statement<V> {
    pub fn render(&self, mut render: impl FnMut(&V) -> Result<String>) -> Result<String> {
        let bytes = self.sql.as_bytes();
        let mut output = Vec::with_capacity(bytes.len());
        let (mut pos, mut arg, mut quoted) = (0, 0, false);
        while pos < bytes.len() {
            let b = bytes[pos];
            if b == b'`' {
                output.push(b);
                if quoted && bytes.get(pos + 1) == Some(&b'`') {
                    output.push(b);
                    pos += 2;
                    continue;
                }
                quoted = !quoted
            } else if b == b'?' && !quoted {
                let value = self
                    .args
                    .get(arg)
                    .context("SQL placeholder has no argument")?;
                output.extend(render(value)?.as_bytes());
                arg += 1;
                pos += 1;
                continue;
            } else {
                output.push(b)
            }
            pos += 1
        }
        ensure!(arg == self.args.len(), "SQL argument has no placeholder");
        Ok(String::from_utf8(output)?)
    }
}
#[derive(Clone, Debug)]
pub(crate) struct RowChange<V: Argument> {
    pub source: Arc<TableName>,
    pub target: Arc<TableName>,
    pub source_info: Arc<TableInfo>,
    pub target_info: Arc<TableInfo>,
    pub pre: Option<Vec<V>>,
    pub post: Option<Vec<V>>,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "retained for SQL session identity tests")
    )]
    pub session: Arc<Session>,
    pub kind: ChangeType,
    pub where_handle: Option<Arc<Mutex<WhereHandle>>>,
    #[cfg(test)]
    approximate_size: i64,
}
impl<V: Argument> RowChange<V> {
    pub fn new(
        source: Arc<TableName>,
        target: Option<Arc<TableName>>,
        pre: Option<Vec<V>>,
        post: Option<Vec<V>>,
        source_info: Arc<TableInfo>,
        target_info: Option<Arc<TableInfo>>,
        session: Option<Arc<Session>>,
    ) -> Result<Self> {
        if let Some(pre) = &pre {
            ensure!(
                pre.len() == source_info.columns.len(),
                "preValues length not equal to sourceTableInfo columns"
            )
        }
        if let Some(post) = &post {
            ensure!(
                post.len() == source_info.columns.len(),
                "postValues length not equal to sourceTableInfo columns"
            )
        }
        let kind = calculate_type(pre.as_deref(), post.as_deref())?;
        Ok(Self {
            target: target.unwrap_or_else(|| source.clone()),
            target_info: target_info.unwrap_or_else(|| source_info.clone()),
            source,
            source_info,
            pre,
            post,
            session: session.unwrap_or_else(Session::default_context),
            kind,
            where_handle: None,
            #[cfg(test)]
            approximate_size: 0,
        })
    }
    pub fn set_where_handle(&mut self, handle: Arc<Mutex<WhereHandle>>) {
        self.where_handle = Some(handle)
    }
    #[cfg(test)]
    pub fn approximate_data_size(&self) -> i64 {
        self.approximate_size
    }
    #[cfg(test)]
    pub fn set_approximate_data_size(&mut self, size: i64) {
        self.approximate_size = size
    }
    #[cfg(test)]
    pub fn row_values(&self) -> Option<&[V]> {
        if matches!(self.kind, ChangeType::Insert | ChangeType::Update) {
            self.post.as_deref()
        } else {
            self.pre.as_deref()
        }
    }
    pub fn lazy_init_where_handle(&mut self) -> Result<()> {
        if self.where_handle.is_none() {
            self.where_handle = Some(Arc::new(Mutex::new(WhereHandle::new(
                &self.source_info,
                &self.target_info,
            )?)))
        }
        Ok(())
    }
    pub fn where_columns_and_values(&mut self) -> Result<(Vec<String>, Vec<V>)> {
        self.lazy_init_where_handle()?;
        let values = self.pre.as_deref().unwrap_or(&[]);
        let index = self
            .where_handle
            .as_ref()
            .unwrap()
            .lock()
            .map_err(|_| anyhow::anyhow!("where handle poisoned"))?
            .choose(values)?;
        let positions = if let Some(index) = index {
            index_columns(&index)?
                .iter()
                .map(offset)
                .collect::<Result<Vec<_>>>()?
        } else {
            (0..self.source_info.columns.len()).collect()
        };
        let (mut names, mut args) = (Vec::new(), Vec::new());
        for i in positions {
            let column = self
                .source_info
                .columns
                .get(i)
                .context("WHERE column outside table")?;
            if !virtual_generated(column) {
                names.push(name(column)?.into());
                args.push(values.get(i).context("WHERE value outside row")?.clone())
            }
        }
        Ok((names, args))
    }
    pub fn predicate(&mut self) -> Result<Statement<V>> {
        let (names, args) = self.where_columns_and_values()?;
        let sql = names
            .iter()
            .zip(&args)
            .map(|(n, v)| format!("{} {} ?", quote(n), if v.is_null() { "IS" } else { "=" }))
            .collect::<Vec<_>>()
            .join(" AND ");
        Ok(Statement { sql, args })
    }
    #[cfg(test)]
    pub fn gen_sql(&mut self, tp: DmlType) -> Result<Statement<V>> {
        match tp {
            DmlType::Insert | DmlType::Replace | DmlType::InsertOnDuplicateUpdate => {
                insert(tp, std::slice::from_ref(self))
            }
            DmlType::Delete => {
                ensure!(
                    matches!(self.kind, ChangeType::Delete | ChangeType::Update),
                    "illegal type for genDeleteSQL"
                );
                let predicate = self.predicate()?;
                Ok(Statement {
                    sql: format!(
                        "DELETE FROM {} WHERE {} LIMIT 1",
                        self.target.qualified(),
                        predicate.sql
                    ),
                    args: predicate.args,
                })
            }
            DmlType::Update => {
                ensure!(
                    self.kind == ChangeType::Update,
                    "illegal type for genUpdateSQL"
                );
                let generated = self.target_info.generated_names();
                let (mut assignments, mut args) = (Vec::new(), Vec::new());
                let values = self.post.as_deref().context("UPDATE post values")?;
                for (i, column) in self.source_info.columns.iter().enumerate() {
                    if !generated.contains(lower(column)) {
                        assignments.push(format!("{} = ?", quote(name(column)?)));
                        args.push(values.get(i).context("UPDATE column outside row")?.clone())
                    }
                }
                let predicate = self.predicate()?;
                args.extend(predicate.args);
                Ok(Statement {
                    sql: format!(
                        "UPDATE {} SET {} WHERE {} LIMIT 1",
                        self.target.qualified(),
                        assignments.join(", "),
                        predicate.sql
                    ),
                    args,
                })
            }
        }
    }
}
impl<V: Argument + fmt::Display> fmt::Display for RowChange<V> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let values = |v: &Option<Vec<V>>| {
            format!(
                "[{}]",
                v.as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(" ")
            )
        };
        write!(
            f,
            "type: {}, source table: {}, target table: {}, preValues: {}, postValues: {}",
            self.kind,
            self.source,
            self.target,
            values(&self.pre),
            values(&self.post)
        )
    }
}
