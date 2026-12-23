use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Strategy {
    V1,
    V2,
}
impl Strategy {
    #[cfg(test)]
    pub fn from_native(value: &str) -> Self {
        if value == "v2" {
            Self::V2
        } else {
            Self::V1
        }
    }
}
fn first<V: Argument>(rows: &[RowChange<V>]) -> Result<&RowChange<V>> {
    rows.first().context("row changes is empty")
}
fn predicates<V: Argument>(rows: &mut [RowChange<V>]) -> Result<Vec<Statement<V>>> {
    rows.iter_mut().map(RowChange::predicate).collect()
}
fn choose<V: Argument>(strategy: Strategy, rows: &mut [RowChange<V>]) -> Result<Strategy> {
    if strategy == Strategy::V2 {
        for row in rows {
            if row
                .where_columns_and_values()?
                .1
                .iter()
                .any(Argument::is_null)
            {
                return Ok(Strategy::V1);
            }
        }
    }
    Ok(strategy)
}
fn tuple_where<V: Argument>(
    rows: &mut [RowChange<V>],
    predicates: &[Statement<V>],
) -> Result<String> {
    let columns = rows[0].where_columns_and_values()?.0;
    for predicate in predicates {
        ensure!(
            predicate.args.len() == columns.len(),
            "len(whereValues) != len(whereColumns)"
        )
    }
    // The native builder closes the column tuple inside its column loop.
    let close = if columns.is_empty() { "" } else { ")" };
    Ok(format!(
        "({}{} IN ({})",
        columns
            .iter()
            .map(|n| quote(n))
            .collect::<Vec<_>>()
            .join(","),
        close,
        vec![values_holder(columns.len()); rows.len()].join(",")
    ))
}
fn disjunction<V>(predicates: &[Statement<V>]) -> String {
    format!(
        "({})",
        predicates
            .iter()
            .map(|p| p.sql.as_str())
            .collect::<Vec<_>>()
            .join(") OR (")
    )
}
pub(crate) fn delete<V: Argument>(
    strategy: Strategy,
    rows: &mut [RowChange<V>],
) -> Result<Statement<V>> {
    first(rows)?;
    let strategy = choose(strategy, rows)?;
    let target = rows[0].target.qualified();
    let predicates = predicates(rows)?;
    let tail = if strategy == Strategy::V2 {
        tuple_where(rows, &predicates)?
    } else {
        disjunction(&predicates)
    };
    Ok(Statement {
        sql: format!("DELETE FROM {target} WHERE {tail}"),
        args: predicates.into_iter().flat_map(|p| p.args).collect(),
    })
}
pub(crate) fn update<V: Argument>(
    strategy: Strategy,
    rows: &mut [RowChange<V>],
) -> Result<Statement<V>> {
    first(rows)?;
    let strategy = choose(strategy, rows)?;
    let where_columns = rows[0].where_columns_and_values()?.0;
    let predicates = predicates(rows)?;
    for p in &predicates {
        ensure!(
            p.args.len() == where_columns.len(),
            "len(whereValues) != len(whereColumns)"
        )
    }
    let generated = rows[0].target_info.generated_names();
    let target = rows[0].target.qualified();
    let mut assignments = Vec::new();
    for column in &rows[0].target_info.columns {
        if !generated.contains(lower(column)) {
            assignments.push(format!(
                "{}=CASE{} END",
                quote(name(column)?),
                predicates
                    .iter()
                    .map(|p| format!(" WHEN {} THEN ?", p.sql))
                    .collect::<String>()
            ))
        }
    }
    let writable = rows[0]
        .source_info
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| (!generated.contains(lower(c))).then_some(i))
        .collect::<Vec<_>>();
    let mut per_column = vec![Vec::new(); writable.len()];
    for (row, predicate) in rows.iter().zip(&predicates) {
        let post = row.post.as_deref().unwrap_or(&[]);
        let positions = post
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                !rows[0]
                    .source_info
                    .columns
                    .get(*i)
                    .is_some_and(|c| generated.contains(lower(c)))
            })
            .collect::<Vec<_>>();
        ensure!(
            positions.len() <= per_column.len(),
            "post row has too many writable columns"
        );
        for (i, (_, value)) in positions.into_iter().enumerate() {
            per_column[i].extend(predicate.args.iter().cloned());
            per_column[i].push(value.clone())
        }
    }
    let tail = if strategy == Strategy::V2 {
        tuple_where(rows, &predicates)?
    } else {
        disjunction(&predicates)
    };
    let mut args = per_column.into_iter().flatten().collect::<Vec<_>>();
    args.extend(predicates.into_iter().flat_map(|p| p.args));
    Ok(Statement {
        sql: format!(
            "UPDATE {target} SET {} WHERE {tail}",
            assignments.join(", ")
        ),
        args,
    })
}
pub(crate) fn insert<V: Argument>(tp: DmlType, rows: &[RowChange<V>]) -> Result<Statement<V>> {
    let first = first(rows)?;
    let generated = first.target_info.generated_names();
    let writable = first
        .source_info
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| (!generated.contains(lower(c))).then_some((i, c)))
        .collect::<Vec<_>>();
    let names = writable
        .iter()
        .map(|(_, c)| name(c).map(quote))
        .collect::<Result<Vec<_>>>()?;
    let mut sql = format!(
        "{} INTO {} ({}) VALUES {}",
        if tp == DmlType::Replace {
            "REPLACE"
        } else {
            "INSERT"
        },
        first.target.qualified(),
        names.join(","),
        vec![values_holder(names.len()); rows.len()].join(",")
    );
    if tp == DmlType::InsertOnDuplicateUpdate {
        sql.push_str(" ON DUPLICATE KEY UPDATE ");
        sql.push_str(
            &names
                .iter()
                .map(|n| format!("{n}=VALUES({n})"))
                .collect::<Vec<_>>()
                .join(","),
        )
    }
    let skip = first
        .source_info
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, c)| generated.contains(lower(c)).then_some(i))
        .collect::<BTreeSet<_>>();
    let args = rows
        .iter()
        .flat_map(|r| {
            r.post
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .enumerate()
                .filter(|(i, _)| !skip.contains(i))
                .map(|(_, v)| v.clone())
        })
        .collect();
    Ok(Statement { sql, args })
}
