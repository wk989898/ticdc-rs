//! Native SQLmodel: arguments stay opaque while metadata selects their order.
use crate::codec::quote;
use crate::compat::collections::BTreeSet;
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    fmt,
    sync::{Arc, Mutex, OnceLock},
};

mod multi;
pub(crate) use multi::{delete, insert, update, Strategy};

/// Only an absent value needs conversion. Preserve all other values.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compat::collections::BTreeMap;

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct Native(Value);
    impl Argument for Native {
        fn is_null(&self) -> bool {
            self.0["go_type"] == "<nil>"
        }
    }
    impl fmt::Display for Native {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match &self.0["value"] {
                Value::String(s) => f.write_str(s),
                Value::Null => f.write_str("<nil>"),
                value => write!(f, "{value}"),
            }
        }
    }
    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/sqlmodel-original-native.json"
        ))
        .unwrap()
    }
    fn values(native: &Value) -> Option<Vec<Native>> {
        native["items"]
            .as_array()
            .map(|v| v.iter().cloned().map(Native).collect())
    }
    fn info(value: &Value) -> Arc<TableInfo> {
        Arc::new(
            TableInfo::new(
                value["schema"].as_str().unwrap(),
                value["table"].as_str().unwrap(),
                value["table_info"].clone(),
            )
            .unwrap(),
        )
    }
    fn table_name(value: &Value) -> Arc<TableName> {
        Arc::new(serde_json::from_value(value.clone()).unwrap())
    }
    fn session(value: &Value) -> Option<Arc<Session>> {
        if value.is_null() {
            None
        } else if value["is_default"] == true {
            Some(Session::default_context())
        } else {
            Some(Arc::new(Session {
                time_zone: Some(value["time_zone"].as_str().unwrap().into()),
            }))
        }
    }
    fn row_from_input(data: &Value) -> RowChange<Native> {
        let expected = &data["result"];
        let source = table_name(&data["source_table"]);
        let target = if data["target_table"].is_null() {
            None
        } else if expected["same_table_pointer"] == true {
            Some(source.clone())
        } else {
            Some(table_name(&data["target_table"]))
        };
        let source_info = info(&data["source_info"]);
        let target_info = if data["target_info"].is_null() {
            None
        } else if expected["same_info_pointer"] == true {
            Some(source_info.clone())
        } else {
            Some(info(&data["target_info"]))
        };
        let context = session(&data["session"]);
        let row = RowChange::new(
            source,
            target,
            values(&data["pre_values"]),
            values(&data["post_values"]),
            source_info,
            target_info,
            context.clone(),
        )
        .unwrap();
        if let Some(context) = context {
            assert!(Arc::ptr_eq(&row.session, &context))
        }
        row
    }
    fn row_from_snapshot(data: &Value) -> RowChange<Native> {
        let input = json!({"source_table":data["source_table"],"target_table":data["target_table"],"source_info":data["source_info"],"target_info":data["target_info"],"session":data["session"],"pre_values":data["pre_values"],"post_values":data["post_values"],"result":data});
        let mut row = row_from_input(&input);
        if !data["where_handle"].is_null() {
            row.set_where_handle(Arc::new(Mutex::new(
                WhereHandle::from_native(&data["where_handle"]).unwrap(),
            )))
        }
        row
    }
    fn check_row(row: &RowChange<Native>, expected: &Value) {
        assert_eq!(
            serde_json::to_value(&*row.source).unwrap(),
            expected["source_table"]
        );
        assert_eq!(
            serde_json::to_value(&*row.target).unwrap(),
            expected["target_table"]
        );
        for (actual, original) in [
            (&row.source_info, &expected["source_info"]),
            (&row.target_info, &expected["target_info"]),
        ] {
            assert_eq!(actual.schema, original["schema"].as_str().unwrap());
            assert_eq!(actual.table, original["table"].as_str().unwrap());
            assert_eq!(actual.native, original["table_info"]);
            assert_eq!(
                actual.columns.as_slice(),
                original["columns"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or(&[])
            );
            assert_eq!(
                actual.indices.as_slice(),
                original["indices"]
                    .as_array()
                    .map(Vec::as_slice)
                    .unwrap_or(&[])
            )
        }
        assert_eq!(row.pre, values(&expected["pre_values"]));
        assert_eq!(row.post, values(&expected["post_values"]));
        assert_eq!(row.kind as u8, expected["type"].as_u64().unwrap() as u8);
        assert_eq!(
            row.approximate_data_size(),
            expected["approximate_data_size"].as_i64().unwrap()
        );
        assert_eq!(
            Arc::ptr_eq(&row.source, &row.target),
            expected["same_table_pointer"].as_bool().unwrap()
        );
        assert_eq!(
            Arc::ptr_eq(&row.source_info, &row.target_info),
            expected["same_info_pointer"].as_bool().unwrap()
        );
        assert_eq!(
            Arc::ptr_eq(&row.session, &Session::default_context()),
            expected["session"]["is_default"].as_bool().unwrap()
        );
        assert_eq!(
            row.session.time_zone.as_deref().unwrap_or_default(),
            expected["session"]["time_zone"].as_str().unwrap()
        );
        assert_eq!(
            row.where_handle
                .as_ref()
                .map(|h| h.lock().unwrap().native())
                .unwrap_or(Value::Null),
            expected["where_handle"]
        );
    }
    fn check_statement(statement: Statement<Native>, expected: &Value) {
        assert_eq!(statement.sql, expected["sql"].as_str().unwrap());
        assert_eq!(
            statement.args,
            values(&expected["args"]).unwrap_or_default()
        )
    }

    #[test]
    fn original_where_handles_rewrite_and_mutating_index_selection() {
        let f = fixture();
        let mut count = [0; 7];
        let mut active = None;
        for record in f["records"].as_array().unwrap() {
            let d = &record["data"];
            match record["kind"].as_str().unwrap() {
                "where_handle" => {
                    let actual =
                        WhereHandle::new(&info(&d["source"]), &info(&d["target"])).unwrap();
                    assert_eq!(actual.native(), d["result"]);
                    count[0] += 1
                }
                "rewrite_index" => {
                    let before = d["index"].clone();
                    let source = info(&d["source"]);
                    let actual = rewrite_cols_offset(Some(&before), Some(&source)).unwrap();
                    assert_eq!(actual.unwrap_or(Value::Null), d["result"]);
                    assert_eq!(before, d["after"]);
                    count[1] += 1
                }
                "all_not_null" => {
                    assert_eq!(
                        all_cols_not_null(&d["index"], d["columns"].as_array().unwrap()).unwrap(),
                        d["result"].as_bool().unwrap()
                    );
                    count[2] += 1
                }
                "choose_index" => {
                    let handle = active
                        .get_or_insert_with(|| WhereHandle::from_native(&d["before"]).unwrap());
                    assert_eq!(handle.native(), d["before"]);
                    let selected = handle.choose(&values(&d["values"]).unwrap()).unwrap();
                    assert_eq!(selected.unwrap_or(Value::Null), d["result"]);
                    assert_eq!(handle.native(), d["after"]);
                    count[3] += 1
                }
                "values_holder" => {
                    assert_eq!(
                        values_holder(d["count"].as_u64().unwrap() as usize),
                        d["result"].as_str().unwrap()
                    );
                    count[4] += 1
                }
                "generated_columns" => {
                    let actual = generated_columns(d["columns"].as_array().unwrap());
                    assert_eq!(
                        actual,
                        d["result"].as_object().unwrap().keys().cloned().collect()
                    );
                    count[5] += 1
                }
                "target_id" => {
                    assert_eq!(
                        row_from_snapshot(&d["row"]).target.qualified(),
                        d["result"].as_str().unwrap()
                    );
                    count[6] += 1
                }
                _ => {}
            }
        }
        assert_eq!(count, [6, 3, 4, 3, 3, 1, 1]);
    }

    #[test]
    fn original_constructors_preserve_complete_metadata_defaults_and_values() {
        let f = fixture();
        let (mut constructed, mut calculated, mut rejected) = (0, 0, 0);
        for record in f["records"].as_array().unwrap() {
            let d = &record["data"];
            match record["kind"].as_str().unwrap() {
                "new_row" => {
                    let mut row = row_from_input(d);
                    check_row(&row, &d["result"]);
                    assert_eq!(
                        row.row_values(),
                        if row.kind == ChangeType::Delete {
                            row.pre.as_deref()
                        } else {
                            row.post.as_deref()
                        }
                    );
                    row.set_approximate_data_size(987);
                    assert_eq!(row.approximate_data_size(), 987);
                    constructed += 1
                }
                "calculate_type" => {
                    let before = &d["before"];
                    let pre = values(&before["pre_values"]);
                    let post = values(&before["post_values"]);
                    let actual = calculate_type(pre.as_deref(), post.as_deref());
                    if d["panicked"] == true {
                        assert_eq!(
                            actual.unwrap_err().to_string(),
                            d["panic"]["value"].as_str().unwrap()
                        );
                        rejected += 1
                    } else {
                        assert_eq!(
                            actual.unwrap() as u8,
                            d["after"]["type"].as_u64().unwrap() as u8
                        )
                    }
                    calculated += 1
                }
                _ => {}
            }
        }
        assert_eq!((constructed, calculated, rejected), (55, 4, 1));
    }

    #[test]
    fn original_single_row_sql_replays_owned_rows_and_cached_where_handles() {
        let f = fixture();
        let mut rows = BTreeMap::new();
        let (mut passed, mut rejected, mut lazy) = (0, 0, 0);
        for record in f["records"].as_array().unwrap() {
            let d = &record["data"];
            let test = record["test"].as_str().unwrap();
            match record["kind"].as_str().unwrap() {
                "new_row" => {
                    rows.insert(
                        (
                            test.to_owned(),
                            d["result"]["identity"].as_str().unwrap().to_owned(),
                        ),
                        row_from_input(d),
                    );
                }
                "row_sql" | "lazy_where" => {
                    let key = (
                        test.to_owned(),
                        d["before"]["identity"].as_str().unwrap().to_owned(),
                    );
                    let row = rows.get_mut(&key).unwrap();
                    check_row(row, &d["before"]);
                    if record["kind"] == "lazy_where" {
                        row.lazy_init_where_handle().unwrap();
                        check_row(row, &d["after"]);
                        let cache = row.where_handle.clone().unwrap();
                        row.lazy_init_where_handle().unwrap();
                        assert!(Arc::ptr_eq(&cache, row.where_handle.as_ref().unwrap()));
                        lazy += 1;
                        continue;
                    }
                    let result =
                        row.gen_sql(DmlType::try_from(d["dml_type"].as_u64().unwrap()).unwrap());
                    if d["panicked"] == true {
                        assert_eq!(
                            result.unwrap_err().to_string(),
                            d["panic"]["value"].as_str().unwrap()
                        );
                        rejected += 1
                    } else {
                        check_statement(result.unwrap(), &d["result"]);
                        passed += 1
                    }
                    check_row(row, &d["after"]);
                }
                _ => {}
            }
        }
        assert_eq!((passed, rejected, lazy), (26, 2, 1));
    }

    #[test]
    fn original_multi_row_sql_preserves_target_names_null_fallback_and_typed_argument_order() {
        let f = fixture();
        let (mut updates, mut deletes, mut inserts) = (0, 0, 0);
        for record in f["records"].as_array().unwrap() {
            if !matches!(
                record["kind"].as_str(),
                Some("multi_sql" | "dynamic_multi_sql")
            ) {
                continue;
            }
            let d = &record["data"];
            let mut rows = d["before"]
                .as_array()
                .unwrap()
                .iter()
                .map(row_from_snapshot)
                .collect::<Vec<_>>();
            let entry = d["entry"].as_str().unwrap().rsplit('.').next().unwrap();
            let strategy = Strategy::from_native(d["where_clause"].as_str().unwrap_or_default());
            let statement = match entry {
                "GenUpdateSQL" => {
                    updates += 1;
                    update(strategy, &mut rows)
                }
                "genUpdateSQLV1" => {
                    updates += 1;
                    update(Strategy::V1, &mut rows)
                }
                "genUpdateSQLV2" => {
                    updates += 1;
                    update(Strategy::V2, &mut rows)
                }
                "GenDeleteSQL" => {
                    deletes += 1;
                    delete(strategy, &mut rows)
                }
                "genDeleteSQLV1" => {
                    deletes += 1;
                    delete(Strategy::V1, &mut rows)
                }
                "genDeleteSQLV2" => {
                    deletes += 1;
                    delete(Strategy::V2, &mut rows)
                }
                "GenInsertSQL" => {
                    inserts += 1;
                    insert(
                        DmlType::try_from(d["dml_type"].as_u64().unwrap()).unwrap(),
                        &rows,
                    )
                }
                other => panic!("unknown original entry {other}"),
            }
            .unwrap();
            check_statement(statement, &d["result"]);
            for (row, expected) in rows.iter().zip(d["after"].as_array().unwrap()) {
                check_row(row, expected)
            }
        }
        assert_eq!(updates + deletes + inserts, 16);
        assert_eq!(updates, 8);
        assert_eq!(deletes, 4);
        assert_eq!(inserts, 4);
    }

    #[test]
    fn rendering_binds_values_without_consuming_question_marks_in_identifiers() {
        let f = fixture();
        let first = f["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["kind"] == "new_row")
            .unwrap();
        let mut row = row_from_input(&first["data"]);
        let mut target = (*row.target).clone();
        target.target_table = "t?`x".into();
        row.target = Arc::new(target);
        let statement = row.gen_sql(DmlType::Insert).unwrap();
        let mut seen = Vec::new();
        let rendered = statement
            .render(|v| {
                seen.push(v.clone());
                Ok("BOUND".into())
            })
            .unwrap();
        assert!(rendered.contains("`t?``x`"));
        assert_eq!(seen, statement.args);
        assert!(!rendered.contains("VALUES (?,"));
    }
}
