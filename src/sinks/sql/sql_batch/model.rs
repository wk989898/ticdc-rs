//! Bind the native SQLmodel to the writer's existing literal/driver conversion.
use super::{Column, Kind, Row, Table};
use crate::sql_model::{
    self, Argument, DmlType, RowChange, Strategy, TableInfo, TableName, WhereHandle,
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy)]
enum Use {
    Key,
    Value,
    Update,
}
#[derive(Clone, Copy)]
struct Cell<'a> {
    column: usize,
    literal: Option<&'a str>,
    usage: Use,
}
impl Argument for Cell<'_> {
    fn is_null(&self) -> bool {
        self.literal == Some("NULL")
    }
}

pub(super) fn statement(
    table: &Table,
    rows: &[Row],
    kind: Kind,
    safe: bool,
    v2: bool,
    render: &mut impl FnMut(&Column, &str) -> Result<String>,
) -> Result<String> {
    ensure!(!rows.is_empty(), "empty SQL batch");
    let mut raw: Value = serde_json::from_str(&table.fingerprint)?;
    // Mounter values omit hidden expression-index columns. Keep the same visible
    // projection here, without changing metadata accepted by the native model API.
    let columns = raw["cols"].as_array().context("SQL table columns")?;
    let visible = table
        .columns
        .iter()
        .map(|column| {
            columns
                .iter()
                .find(|v| {
                    v["id"].as_u64() == Some(column.id)
                        && v["name"]["O"].as_str() == Some(column.name.as_str())
                })
                .cloned()
                .context("SQL model source column missing")
        })
        .collect::<Result<Vec<_>>>()?;
    raw["cols"] = Value::Array(visible);
    let info = Arc::new(TableInfo::new(&table.db, &table.name, raw)?);
    let source = Arc::new(TableName::new(&table.db, &table.name));
    let target = if table.target_db() == table.db && table.target_name() == table.name {
        source.clone()
    } else {
        let mut name = (*source).clone();
        name.target_schema = table.target_db().into();
        name.target_table = table.target_name().into();
        Arc::new(name)
    };
    let key_columns = if table.keyless() {
        table.dml_key_columns()
    } else {
        table.keys.iter().map(|(i, _)| *i).collect()
    };
    let handle = Arc::new(Mutex::new(WhereHandle::for_columns(&info, &key_columns)?));
    let mut changes = Vec::with_capacity(rows.len());
    for row in rows {
        let pre = if kind == Kind::Insert {
            None
        } else {
            ensure!(
                row.keys.len() == key_columns.len(),
                "SQL predicate operand count mismatch"
            );
            // Keyed CDC rows carry their authoritative identity tuple, not a
            // complete old image. Unavailable non-key cells are explicit and
            // never enter the fixed WHERE projection or the driver renderer.
            let mut cells = (0..table.columns.len())
                .map(|column| Cell {
                    column,
                    literal: None,
                    usage: Use::Key,
                })
                .collect::<Vec<_>>();
            for (column, value) in key_columns.iter().zip(&row.keys) {
                cells[*column].literal = Some(value)
            }
            Some(cells)
        };
        let post = if kind == Kind::Delete {
            None
        } else {
            ensure!(
                row.values.len() == table.columns.len(),
                "row value count mismatch"
            );
            Some(
                row.values
                    .iter()
                    .enumerate()
                    .map(|(column, value)| Cell {
                        column,
                        literal: Some(value),
                        usage: if kind == Kind::Update {
                            Use::Update
                        } else {
                            Use::Value
                        },
                    })
                    .collect(),
            )
        };
        let mut change = RowChange::new(
            source.clone(),
            Some(target.clone()),
            pre,
            post,
            info.clone(),
            Some(info.clone()),
            None,
        )?;
        change.set_where_handle(handle.clone());
        changes.push(change);
    }
    let strategy = if v2 { Strategy::V2 } else { Strategy::V1 };
    let statement = match kind {
        Kind::Insert => sql_model::insert(
            if safe {
                DmlType::Replace
            } else {
                DmlType::Insert
            },
            &changes,
        )?,
        Kind::Delete => sql_model::delete(strategy, &mut changes)?,
        Kind::Update => sql_model::update(strategy, &mut changes)?,
    };
    statement.render(|cell| {
        let column = table
            .columns
            .get(cell.column)
            .context("SQL model argument column missing")?;
        let literal = cell
            .literal
            .context("unavailable old cell reached SQL renderer")?;
        match cell.usage {
            Use::Key => {
                if literal == "NULL" {
                    render(column, literal)
                } else {
                    column.key_literal_using(literal, render)
                }
            }
            Use::Value => Ok(column.sql_parameter(literal, &render(column, literal)?)),
            Use::Update => {
                let value = column.sql_parameter(literal, &render(column, literal)?);
                Ok(if column.tp == 225 {
                    format!("CAST({value} AS VECTOR)")
                } else {
                    value
                })
            }
        }
    })
}
