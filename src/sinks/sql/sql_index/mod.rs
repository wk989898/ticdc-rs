//! Restore source-assigned secondary-index names before downstream ALTER.
use crate::compat::collections::{BTreeMap, BTreeSet};
use anyhow::{ensure, Result};
use serde_json::Value;
use sqlparser::{
    ast::{AlterTableOperation, Expr, Ident, IndexColumn, Statement, TableConstraint},
    dialect::MySqlDialect,
    parser::Parser,
};

fn index_name(constraint: &mut TableConstraint) -> Option<&mut Option<Ident>> {
    match constraint {
        TableConstraint::Index(index) => Some(&mut index.name),
        TableConstraint::Unique(index) => {
            // TiDB stores a constraint symbol in the same name field used by
            // an inline index name. Preserve whichever name the input supplies.
            if index.index_name.is_none() {
                index.index_name = index.name.take();
            } else {
                index.name = None;
            }
            Some(&mut index.index_name)
        }
        TableConstraint::FulltextOrSpatial(index) if index.fulltext => {
            Some(&mut index.opt_index_name)
        }
        _ => None,
    }
}

fn simple_columns(columns: &[IndexColumn]) -> bool {
    columns.iter().all(|column| {
        matches!(column.column.expr, Expr::Identifier(_)) && column.operator_class.is_none()
    })
}
fn source_operation(operation: &AlterTableOperation) -> bool {
    match operation {
        AlterTableOperation::AddConstraint { constraint, .. } => match constraint {
            TableConstraint::Index(index) => simple_columns(&index.columns),
            TableConstraint::Unique(index) => simple_columns(&index.columns),
            TableConstraint::PrimaryKey(index) => simple_columns(&index.columns),
            TableConstraint::FulltextOrSpatial(index) => {
                index.fulltext && simple_columns(&index.columns)
            }
            _ => false,
        },
        AlterTableOperation::DropIndex { .. } => true,
        AlterTableOperation::AddColumn { column_def, .. } => column_def.options.is_empty(),
        _ => false,
    }
}

fn rewrite(query: &str, metadata: Option<&Value>, ids: &[i64]) -> Result<(String, bool, bool)> {
    let unchanged = || (query.to_owned(), false, false);
    let Some(metadata) = metadata else {
        return Ok(unchanged());
    };
    if query.is_empty() || ids.is_empty() {
        return Ok(unchanged());
    }
    let mut statements = Parser::parse_sql(&MySqlDialect {}, query)?;
    ensure!(statements.len() == 1, "expected one index DDL statement");
    let Statement::AlterTable(alter) = &mut statements[0] else {
        return Ok(unchanged());
    };
    let names: BTreeMap<_, _> = metadata["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|index| Some((index["id"].as_i64()?, index["idx_name"]["O"].as_str()?)))
        .collect();
    if names.is_empty() {
        return Ok(unchanged());
    }
    let source_compatible = alter.operations.iter().all(source_operation);
    let mut position = 0;
    let mut changed = false;
    for operation in &mut alter.operations {
        let AlterTableOperation::AddConstraint { constraint, .. } = operation else {
            continue;
        };
        let Some(name) = index_name(constraint) else {
            continue;
        };
        let Some(id) = ids.get(position) else { break };
        position += 1;
        // Named secondary indexes still consume their own upstream ID. DROP
        // and PRIMARY KEY do not consume an ADD INDEX position.
        if name.as_ref().is_some_and(|name| !name.value.is_empty()) {
            continue;
        }
        if let Some(upstream) = names.get(id) {
            *name = if upstream.is_empty() {
                None
            } else {
                Some(Ident::with_quote('`', *upstream))
            };
            changed = true;
        }
    }
    if !changed {
        return Ok(unchanged());
    }
    Ok((
        crate::sql_ast::restore_index_ddl(&statements[0])?,
        true,
        source_compatible,
    ))
}

#[cfg(test)]
pub(crate) fn restore(
    query: &str,
    metadata: Option<&Value>,
    ids: &[i64],
) -> Result<(String, bool)> {
    let (query, changed, _) = rewrite(query, metadata, ids)?;
    Ok((query, changed))
}

/// Metadata appends new indexes in source creation order. Preserve that order,
/// excluding an ADD PRIMARY KEY from the secondary-index argument sequence.
fn added_secondary_ids(before: &Value, after: &Value) -> Vec<i64> {
    let existing: BTreeSet<_> = before["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|index| index["id"].as_i64())
        .collect();
    after["index_info"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|index| index["is_primary"] != true)
        .filter_map(|index| index["id"].as_i64())
        .filter(|id| !existing.contains(id))
        .collect()
}

fn source_metadata(metadata: &Value) -> bool {
    metadata["cols"].as_array().is_some_and(|columns| {
        columns.iter().all(|column| {
            column["generated_expr_string"]
                .as_str()
                .unwrap_or("")
                .is_empty()
                && column["generated_stored"] != true
                && column["type"]["Tp"]
                    .as_u64()
                    .is_some_and(|tp| !matches!(tp, 7 | 10 | 11 | 12 | 225))
        })
    })
}

pub(crate) fn for_job(
    query: &str,
    before: &Value,
    after: &Value,
    sql_mode: u64,
) -> Result<Option<String>> {
    // The metadata renderer remains responsible for generated/temporal/vector
    // conversions and source lexical modes that differ from the default parser.
    if sql_mode & ((1 << 20) | (1 << 2)) != 0 || !source_metadata(before) || !source_metadata(after)
    {
        return Ok(None);
    }
    let ids = added_secondary_ids(before, after);
    let (query, changed, compatible) = rewrite(query, Some(after), &ids)?;
    Ok((changed && compatible).then_some(query))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/mysql-writer-original-native.json"
        ))
        .unwrap()
    }
    fn input(row: &Value) -> (&str, Option<&Value>, Vec<i64>) {
        let args = &row["data"]["arguments"]["items"];
        let query = args[0]["value"].as_str().unwrap();
        let metadata = args[1]["value"].get("table_info");
        let ids = args[2]["items"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|v| v["value"].as_i64().unwrap())
            .collect();
        (query, metadata, ids)
    }

    #[test]
    fn original_anonymous_indexes_preserve_native_id_order_and_exact_restored_statements() {
        let native = fixture();
        let mut count = 0;
        let mut changed = 0;
        for row in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
        {
            let (query, metadata, ids) = input(row);
            let before = metadata.cloned();
            let expected = &row["data"]["returns"]["items"];
            assert_eq!(expected[2]["go_type"], "<nil>");
            let (actual, rewritten) = restore(query, metadata, &ids).unwrap();
            assert_eq!(
                actual,
                expected[0]["value"].as_str().unwrap(),
                "{}",
                row["test"]
            );
            assert_eq!(rewritten, expected[1]["value"].as_bool().unwrap());
            assert_eq!(metadata, before.as_ref());
            count += 1;
            changed += usize::from(rewritten);
        }
        assert_eq!(count, 25);
        assert_eq!(changed, 22);
    }

    #[test]
    fn original_names_are_selected_from_post_schema_in_the_real_job_rewrite_path() {
        let native = fixture();
        let mut count = 0;
        for row in native["records"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
        {
            let (query, metadata, ids) = input(row);
            let after = metadata.unwrap();
            let mut before = after.clone();
            // Project the preexisting index set from the same native metadata and
            // the captured ADD INDEX IDs. Primary indexes deliberately remain out
            // of the secondary sequence, including an ADD PRIMARY KEY subjob.
            before["index_info"]
                .as_array_mut()
                .unwrap()
                .retain(|index| {
                    index["is_primary"] != true && !ids.contains(&index["id"].as_i64().unwrap())
                });
            let actual = for_job(query, &before, after, 0).unwrap();
            let result = &row["data"]["returns"]["items"];
            let expected = result[1]["value"]
                .as_bool()
                .unwrap()
                .then(|| result[0]["value"].as_str().unwrap().to_owned());
            assert_eq!(actual, expected, "{}", row["test"]);
            count += 1;
        }
        assert_eq!(count, 25);
    }

    #[test]
    fn metadata_conversion_and_source_modes_keep_the_existing_renderer() {
        let native = fixture();
        let row = native["records"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["kind"] == "operation_restoreAnonymousIndexToNamedIndex")
            .unwrap();
        let (query, metadata, ids) = input(row);
        let after = metadata.unwrap();
        let mut before = after.clone();
        before["index_info"]
            .as_array_mut()
            .unwrap()
            .retain(|index| !ids.contains(&index["id"].as_i64().unwrap()));
        for mode in [1 << 20, 1 << 2] {
            assert_eq!(for_job(query, &before, after, mode).unwrap(), None);
        }
        let mut special = after.clone();
        special["cols"][0]["generated_expr_string"] = Value::from("id + 1");
        assert_eq!(for_job(query, &before, &special, 0).unwrap(), None);
        special = after.clone();
        special["cols"][0]["type"]["Tp"] = Value::from(7);
        assert_eq!(for_job(query, &before, &special, 0).unwrap(), None);
    }
}
