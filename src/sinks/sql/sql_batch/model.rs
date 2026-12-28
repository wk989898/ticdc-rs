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

pub(crate) struct CachedTable {
    fingerprint: String,
    info: Arc<TableInfo>,
}

fn table_info(table: &Table) -> Result<Arc<TableInfo>> {
    // Clones share the cache. A changed schema or projection on a clone must
    // never reuse another table's columns, even with the same physical ID.
    if let Some(cached) = table.sql_info.get() {
        let info = &cached.info;
        if cached.fingerprint == table.fingerprint
            && info.schema == table.db
            && info.table == table.name
            && info.columns.len() == table.columns.len()
            && info
                .columns
                .iter()
                .zip(&table.columns)
                .all(|(raw, col)| raw["id"] == col.id && raw["name"]["O"] == col.name)
        {
            return Ok(info.clone());
        }
    }
    let mut raw: Value = serde_json::from_str(&table.fingerprint)?;
    // Move the visible projection into mounter order, omitting hidden columns.
    let mut by_id = std::collections::HashMap::with_capacity(table.columns.len());
    for col in raw["cols"].as_array_mut().context("SQL table columns")? {
        let id = col["id"].as_u64().context("SQL column id")?;
        ensure!(
            by_id.insert(id, col.take()).is_none(),
            "duplicate SQL column id"
        );
    }
    let visible = table
        .columns
        .iter()
        .map(|col| {
            by_id
                .remove(&col.id)
                .filter(|v| v["name"]["O"] == col.name)
                .context("SQL model source column missing")
        })
        .collect::<Result<Vec<_>>>()?;
    raw["cols"] = Value::Array(visible);
    let info = Arc::new(TableInfo::new(&table.db, &table.name, raw)?);
    if table.sql_info.get().is_none() {
        let _ = table.sql_info.set(CachedTable {
            fingerprint: table.fingerprint.clone(),
            info: info.clone(),
        });
    }
    Ok(info)
}

// Literal INSERT batches already have SQL values in projection order. Append
// them directly, leaving generated column selection and parameter binding to
// the general renderer.
pub(super) fn literal_insert(table: &Table, rows: &[Row], safe: bool) -> Result<Option<String>> {
    ensure!(!rows.is_empty(), "empty SQL batch");
    let info = table_info(table)?;
    if !info.generated_names().is_empty() {
        return Ok(None);
    }
    let names = table
        .columns
        .iter()
        .map(|col| crate::codec::quote(&col.name))
        .collect::<Vec<_>>();
    let mut sql = format!(
        "{} INTO {} ({}) VALUES ",
        if safe { "REPLACE" } else { "INSERT" },
        table.target_qualified(),
        names.join(",")
    );
    let size = rows
        .iter()
        .flat_map(|r| &r.values)
        .map(String::len)
        .sum::<usize>();
    sql.reserve(size + rows.len() * (names.len() + 3));
    for (i, row) in rows.iter().enumerate() {
        ensure!(row.values.len() == names.len(), "row value count mismatch");
        if i != 0 {
            sql.push(',');
        }
        sql.push('(');
        for (j, (column, literal)) in table.columns.iter().zip(&row.values).enumerate() {
            if j != 0 {
                sql.push(',');
            }
            sql.push_str(&column.sql_parameter_ref(literal, literal));
        }
        sql.push(')');
    }
    Ok(Some(sql))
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
    let info = table_info(table)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cached_projection_tracks_schema_and_column_order() -> Result<()> {
        use serde_json::json;
        let mut schema = json!({"id":120,"pk_is_handle":true,"cols":[
            {"id":1,"state":5,"name":{"O":"id"},"type":{"Tp":3,"Flag":3}},
            {"id":2,"state":5,"name":{"O":"v"},"type":{"Tp":3,"Flag":1}}
        ]});
        let mut table = Table::from_value(&schema, "db", "items")?;
        schema["cols"]
            .as_array_mut()
            .unwrap()
            .insert(1, json!({"id":3,"hidden":true,"name":{"O":"expr"}}));
        table.fingerprint = schema.to_string();
        let first = table_info(&table)?;
        assert_eq!(first.columns.len(), 2);
        assert!(Arc::ptr_eq(&first, &table_info(&table.clone())?));

        let mut changed = table.clone();
        changed.columns.swap(0, 1);
        assert_eq!(table_info(&changed)?.columns[0]["id"], 2);
        changed.columns[0].name = "renamed".into();
        assert!(table_info(&changed).is_err());
        schema["cols"][2]["name"]["O"] = json!("renamed");
        changed.fingerprint = schema.to_string();
        assert_eq!(table_info(&changed)?.columns[0]["name"]["O"], "renamed");
        assert_eq!(table_info(&table)?.columns[1]["name"]["O"], "v");
        Ok(())
    }
}
