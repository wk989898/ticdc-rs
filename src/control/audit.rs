//! Verify CHAR-derived values before SQL progress commits. Engine conversion
//! semantics can differ even when an expression and its declared type match.
use crate::{
    codec::{quote, Table},
    ddl::Fatal,
    expression, json,
};
use anyhow::{ensure, Context, Result};
use serde_json::Value;
use sqlx::{mysql::MySqlRow, MySql, MySqlConnection, QueryBuilder, Row};

pub type Values = Vec<(u64, Value)>;
#[derive(Clone)]
pub struct Field {
    id: u64,
    name: String,
    sql: String,
    tp: u64,
    binary: bool,
    generated: bool,
    decimal: Option<(u64, u64)>,
}
fn field(col: &Value, sql: String) -> Result<Field> {
    let tp = col["type"]["Tp"].as_u64().context("missing audited type")?;
    Ok(Field {
        id: col["id"].as_u64().context("missing audited column id")?,
        name: col["name"]["O"]
            .as_str()
            .context("missing audited column name")?
            .into(),
        sql,
        tp,
        binary: col["type"]["Charset"] == "binary",
        generated: col["generated_expr_string"]
            .as_str()
            .is_some_and(|expr| !expr.is_empty()),
        decimal: if tp == 246 {
            Some((
                col["type"]["Flen"]
                    .as_u64()
                    .context("missing decimal precision")?,
                col["type"]["Decimal"]
                    .as_u64()
                    .context("missing decimal scale")?,
            ))
        } else {
            None
        },
    })
}
pub fn fields(schema: &Value) -> Result<Vec<Field>> {
    let mut fields = Vec::new();
    for col in schema["cols"].as_array().into_iter().flatten() {
        if col["hidden"] == true && col["type"]["Array"] == true {
            continue;
        }
        let Some(expr) = col["generated_expr_string"]
            .as_str()
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        if !expression::has_char_cast(expr)? {
            continue;
        }
        let name = col["name"]["O"]
            .as_str()
            .context("missing audited column name")?;
        fields.push(field(
            col,
            if col["hidden"] == true {
                expression::render_index(col, 0)?
            } else {
                quote(name)
            },
        )?);
    }
    Ok(fields)
}

/// DDL can recompute every generated value without emitting a row event. Its
/// proof includes ordinary data too, so equal results cannot hide swapped rows.
pub fn ddl_fields(table: &Table) -> Result<Vec<Field>> {
    let schema: Value = serde_json::from_str(&table.fingerprint)?;
    schema["cols"]
        .as_array()
        .context("missing DDL proof columns")?
        .iter()
        // CAST(... AS ... ARRAY) can only be evaluated by a multi-valued
        // index, not selected as a scalar. Its source JSON remains in this
        // typed row proof; schema validation checks the full index expression.
        .filter(|col| col["hidden"] != true || col["type"]["Array"] != true)
        .map(|col| {
            let sql = if col["hidden"] == true {
                expression::render_index(col, 0)?
            } else {
                quote(col["name"]["O"].as_str().context("missing proof column")?)
            };
            field(col, sql)
        })
        .collect()
}

/// Count exact typed row occurrences. JSON equality alone conflates numeric
/// types, so retain the scalar type predicates captured at the source TSO.
pub async fn occurrences(
    connection: &mut MySqlConnection,
    table: &Table,
    values: &Values,
    keys: Option<&[String]>,
) -> Result<u64> {
    count(connection, table, values, keys, false).await
}

pub async fn source_occurrences(
    connection: &mut MySqlConnection,
    table: &Table,
    values: &Values,
) -> Result<u64> {
    count(connection, table, values, None, true).await
}

async fn count(
    connection: &mut MySqlConnection,
    table: &Table,
    values: &Values,
    keys: Option<&[String]>,
    source: bool,
) -> Result<u64> {
    let from = if temporal_json(table, values, source) {
        let selector = keys.map(|keys| table.predicate(keys)).transpose()?;
        root_from(table, selector.as_deref(), source)
    } else {
        qualified(table, source).to_owned()
    };
    let mut query = QueryBuilder::<MySql>::new(format!(
        "SELECT CAST(COUNT(*) AS UNSIGNED) FROM {from} WHERE "
    ));
    predicate(&mut query, table, values, keys, source)?;
    Ok(query.build_query_scalar().fetch_one(connection).await?)
}

fn temporal_json(table: &Table, values: &Values, source: bool) -> bool {
    table.audit.iter().zip(values).any(|(field, (_, value))| {
        field.tp == 245
            && (source || field.generated)
            && value["types"].as_array().is_some_and(|types| {
                types
                    .iter()
                    .any(|kind| matches!(kind.as_str(), Some("DATE" | "DATETIME" | "TIME")))
            })
    })
}

// TiKV's JSON predicates can disagree with TiDB's scalar projection for
// temporal extensions. Keep typed comparisons above a LIMIT barrier, on both
// source JSON and target generated JSON. Safe key selectors stay below it so
// primary batches retain indexed access; partition/keyless counts scan every
// physical row without key pruning, as their multiset proof requires.
fn qualified(table: &Table, source: bool) -> &str {
    if source {
        &table.qualified
    } else {
        table.target_qualified()
    }
}
fn root_from(table: &Table, selector: Option<&str>, source: bool) -> String {
    format!(
        "(SELECT * FROM {}{} LIMIT 18446744073709551615) AS proof_rows",
        qualified(table, source),
        selector.map_or(String::new(), |s| format!(" WHERE {s}"))
    )
}

/// For distinct primary keys, N matching rows with N distinct keys proves
/// every typed predicate matched exactly once. Count both to reject duplicate
/// target keys even if an operator removed the physical constraint.
pub(crate) async fn primary_batch(
    connection: &mut MySqlConnection,
    table: &Table,
    rows: &[(&Values, &[String])],
) -> Result<bool> {
    ensure!(
        table.primary && table.partition.is_none(),
        "primary proof batch requires global primary keys"
    );
    let keys = table
        .keys
        .iter()
        .map(|(i, _)| crate::codec::quote(&table.columns[*i].name))
        .collect::<Vec<_>>()
        .join(",");
    let from = if rows
        .iter()
        .any(|(values, _)| temporal_json(table, values, false))
    {
        let selector = rows
            .iter()
            .map(|(_, keys)| table.predicate(keys).map(|s| format!("({s})")))
            .collect::<Result<Vec<_>>>()?
            .join(" OR ");
        root_from(table, Some(&selector), false)
    } else {
        table.target_qualified().to_owned()
    };
    let mut offset = 0;
    while offset < rows.len() {
        let mut query = QueryBuilder::<MySql>::new(format!("SELECT CAST(COUNT(*) AS UNSIGNED),CAST(COUNT(DISTINCT {keys}) AS UNSIGNED) FROM {from} WHERE "));
        let mut end = offset;
        let mut binds = 0;
        while end < rows.len() {
            let (values, keys) = rows[end];
            let cost = table
                .audit
                .iter()
                .zip(values)
                .map(|(field, (_, value))| {
                    if value.is_null() {
                        0
                    } else if field.tp == 245 {
                        2 * value["types"].as_array().map_or(0, Vec::len)
                    } else {
                        1
                    }
                })
                .sum::<usize>();
            if end > offset
                && (end - offset >= 64 || binds + cost > 60_000 || query.sql().len() >= 1 << 20)
            {
                break;
            }
            if end > offset {
                query.push(" OR ");
            }
            query.push("(");
            predicate(&mut query, table, values, Some(keys), false)?;
            query.push(")");
            binds += cost;
            end += 1;
        }
        let counts: (u64, u64) = query.build_query_as().fetch_one(&mut *connection).await?;
        let expected = (end - offset) as u64;
        if counts != (expected, expected) {
            return Ok(false);
        }
        offset = end;
    }
    Ok(true)
}

fn predicate(
    query: &mut QueryBuilder<'_, MySql>,
    table: &Table,
    values: &Values,
    keys: Option<&[String]>,
    source: bool,
) -> Result<()> {
    ensure!(
        values.len() == table.audit.len(),
        "DDL proof field count mismatch"
    );
    if let Some(keys) = keys {
        query.push(table.predicate(keys)?).push(" AND ");
    }
    query.push("1");
    for (field, (id, value)) in table.audit.iter().zip(values) {
        ensure!(field.id == *id, "DDL proof column id mismatch");
        query.push(" AND ");
        if value.is_null() {
            query.push(format!("({}) IS NULL", field.sql));
            continue;
        }
        match field.tp {
            4 | 5 => {
                query
                    .push(format!("({})=", field.sql))
                    .push_bind(value.as_f64().context("invalid DDL floating result")?);
            }
            246 => {
                let (p, s) = field.decimal.context("missing DDL decimal type")?;
                query
                    .push(format!("({})=CAST(", field.sql))
                    .push_bind(
                        value
                            .as_str()
                            .context("invalid DDL decimal result")?
                            .to_string(),
                    )
                    .push(format!(" AS DECIMAL({p},{s}))"));
            }
            245 => {
                // Generated JSON is evaluated by the target, not serialized
                // as a row value. Its native scalar types must still match.
                let source = source || field.generated;
                let json = &value["json"];
                let kinds = value["types"]
                    .as_array()
                    .context("missing DDL JSON types")?
                    .iter()
                    .map(|v| {
                        v.as_str()
                            .map(str::to_string)
                            .context("invalid DDL JSON kind")
                    })
                    .collect::<Result<Vec<_>>>()?;
                let text = serde_json::to_string(json)?;
                query.push(format!(
                    "({})=({})",
                    field.sql,
                    if source {
                        json::source_sql(&text, &kinds)?
                    } else {
                        json::snapshot_sql(&text, &kinds)?
                    }
                ));
                let paths = json::scalar_paths(&text)?;
                ensure!(paths.len() == kinds.len(), "DDL JSON type count mismatch");
                for (path, kind) in paths.into_iter().zip(kinds) {
                    query
                        .push(format!(" AND JSON_TYPE(JSON_EXTRACT(({}),", field.sql))
                        .push_bind(path)
                        .push("))=")
                        .push_bind(if source {
                            kind
                        } else {
                            json::projected_kind(&kind).to_string()
                        });
                }
            }
            _ => {
                query
                    .push(format!("BINARY ({})=BINARY ", field.projection()))
                    .push_bind(
                        value
                            .as_str()
                            .context("invalid DDL scalar result")?
                            .to_string(),
                    );
            }
        }
    }
    Ok(())
}
impl Field {
    fn projection(&self) -> String {
        let sql = &self.sql;
        match self.tp {
            4 | 5 => format!("({sql})"),
            1 | 2 | 3 | 8 | 9 | 13 => format!("CAST(({sql}) AS CHAR)"),
            16 | 247 | 248 => format!("CAST(CAST(({sql}) AS UNSIGNED) AS CHAR)"),
            246 => format!("CAST(({sql}) AS CHAR(70))"),
            7 | 10 | 11 | 12 => format!("CAST(({sql}) AS CHAR(32))"),
            245 => format!("CAST(({sql}) AS CHAR CHARACTER SET utf8mb4)"),
            _ if self.binary => format!("HEX(({sql}))"),
            _ => format!("HEX(CONVERT(({sql}) USING utf8mb4))"),
        }
    }
}

pub fn projections(table: &Table) -> Vec<String> {
    table.audit.iter().map(Field::projection).collect()
}

pub fn row_bytes(table: &Table, row: &MySqlRow, offset: usize) -> Result<usize> {
    let mut cost = 0;
    for (i, field) in table.audit.iter().enumerate() {
        cost += match field.tp {
            4 => 4,
            5 => 8,
            _ => row
                .try_get::<Option<String>, _>(i + offset)?
                .map(|s| s.len())
                .unwrap_or(0),
        };
    }
    Ok(cost)
}

pub async fn from_snapshot(
    up: &mut MySqlConnection,
    table: &Table,
    row: &MySqlRow,
    literals: &[String],
    partition: &str,
    row_clause: Option<&str>,
) -> Result<Option<Values>> {
    if table.audit.is_empty() {
        return Ok(None);
    }
    let predicate = if table.keyless() {
        format!(
            "_tidb_rowid={}",
            row.try_get::<String, _>(table.columns.len())?
                .parse::<i64>()?
        )
    } else {
        table.predicate(&table.key_literals(literals)?)?
    };
    let from = row_clause
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{}{} WHERE {predicate} LIMIT 1", table.qualified, partition));
    decode(
        up,
        table,
        row,
        table.columns.len() + usize::from(table.keyless()),
        &from,
    )
    .await
    .map(Some)
}

pub async fn read(
    connection: &mut MySqlConnection,
    table: &Table,
    partition: &str,
    predicate: &str,
    source: bool,
) -> Result<Option<Values>> {
    if table.audit.is_empty() {
        return Ok(None);
    }
    let from = format!(
        "{}{} WHERE {predicate} LIMIT 1",
        qualified(table, source),
        partition
    );
    let sql = format!(
        "SELECT {} FROM {from}",
        table
            .audit
            .iter()
            .map(Field::projection)
            .collect::<Vec<_>>()
            .join(",")
    );
    let row = sqlx::query(&sql)
        .fetch_optional(&mut *connection)
        .await?
        .ok_or_else(|| Fatal("CHAR expression row disappeared before verification".into()))?;
    decode(connection, table, &row, 0, &from).await.map(Some)
}

async fn decode(
    connection: &mut MySqlConnection,
    table: &Table,
    row: &MySqlRow,
    offset: usize,
    from: &str,
) -> Result<Values> {
    let mut values = Vec::new();
    for (i, field) in table.audit.iter().enumerate() {
        let value = match field.tp {
            4 => float(row.try_get::<Option<f32>, _>(i + offset)?.map(f64::from))?,
            5 => float(row.try_get::<Option<f64>, _>(i + offset)?)?,
            _ => row
                .try_get::<Option<String>, _>(i + offset)?
                .map(Value::String)
                .unwrap_or(Value::Null),
        };
        let value = if let Value::String(text) = value {
            match field.tp {
                245 => {
                    let paths = json::scalar_paths(&text)?;
                    let mut kinds = Vec::new();
                    for chunk in paths.chunks(256) {
                        let sql = format!(
                            "SELECT {} FROM {from}",
                            chunk
                                .iter()
                                .map(|path| format!(
                                    "CAST(JSON_TYPE(JSON_EXTRACT(({}),{})) AS CHAR)",
                                    field.sql,
                                    json::utf8(path)
                                ))
                                .collect::<Vec<_>>()
                                .join(",")
                        );
                        let types = sqlx::query(&sql).fetch_one(&mut *connection).await?;
                        for i in 0..chunk.len() {
                            kinds.push(types.try_get::<String, _>(i)?);
                        }
                    }
                    let value: Value = serde_json::from_str(&json::snapshot_text(&text, &kinds)?)?;
                    serde_json::json!({"json":value,"types":kinds})
                }
                246 => Value::String(decimal(&text)),
                _ => Value::String(text),
            }
        } else {
            value
        };
        values.push((field.id, value));
    }
    Ok(values)
}

fn float(value: Option<f64>) -> Result<Value> {
    if let Some(value) = value {
        ensure!(value.is_finite(), "non-finite CHAR expression result");
        Ok(Value::from(value))
    } else {
        Ok(Value::Null)
    }
}

fn decimal(text: &str) -> String {
    let negative = text.starts_with('-');
    let text = text.trim_start_matches(['-', '+']);
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let whole = whole.trim_start_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    let fraction = fraction.trim_end_matches('0');
    let sign = if negative && (whole != "0" || !fraction.is_empty()) {
        "-"
    } else {
        ""
    };
    format!(
        "{sign}{whole}{}{}",
        if fraction.is_empty() { "" } else { "." },
        fraction
    )
}

pub async fn verify(
    connection: &mut MySqlConnection,
    table: &Table,
    literals: &[String],
    expected: Option<&Values>,
) -> Result<()> {
    if table.audit.is_empty() {
        return Ok(());
    }
    let expected=expected.ok_or_else(||Fatal("archive lacks CHAR expression verification values; a new capture or a verified preloaded baseline is required".into()))?;
    let predicate = if table.virtual_key() || table.keyless() {
        table.row_predicate(literals)?
    } else {
        table.predicate(&table.key_literals(literals)?)?
    };
    let actual = read(connection, table, "", &predicate, false)
        .await?
        .context("missing CHAR verification values")?;
    if actual != *expected {
        let name = table
            .audit
            .iter()
            .zip(expected.iter().zip(&actual))
            .find(|(field, ((id, a), (other, b)))| field.id != *id || id != other || a != b)
            .map(|(field, _)| field.name.as_str())
            .unwrap_or("column set");
        return Err(Fatal(format!("CHAR expression semantics mismatch for {}.{name}; target data and progress were rolled back",table.qualified)).into());
    }
    Ok(())
}

pub async fn at_row(
    up: &mut MySqlConnection,
    table: &Table,
    row: &crate::cdcpb::event::Row,
) -> Result<Option<Values>> {
    if table.audit.is_empty() || row.op_type == 2 {
        return Ok(None);
    }
    ensure!(row.commit_ts > 0, "invalid CHAR verification TSO");
    sqlx::query("SET SESSION tidb_snapshot=?")
        .bind(row.commit_ts.to_string())
        .execute(&mut *up)
        .await?;
    ensure!(
        row.key.len() >= 11 && table.matches_key(&row.key),
        "invalid CHAR verification row key"
    );
    let physical = (u64::from_be_bytes(row.key[1..9].try_into()?) ^ (1 << 63)) as i64;
    let partition = if table.partition.is_some() {
        let schema: Value = serde_json::from_str(&table.fingerprint)?;
        let name = schema["partition"]["definitions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|p| p["id"] == physical)
            .context("missing CHAR verification partition")?["name"]["O"]
            .as_str()
            .context("missing partition name")?;
        format!(" PARTITION({})", quote(name))
    } else {
        String::new()
    };
    let predicate = if !table.integer && !table.common {
        ensure!(
            row.key.len() == 19,
            "invalid CHAR verification hidden handle"
        );
        let handle = (u64::from_be_bytes(row.key[11..].try_into()?) ^ (1 << 63)) as i64;
        format!("_tidb_rowid={handle}")
    } else {
        let values = table.decode(&row.value, table.handle(&row.key)?)?;
        table.predicate(&table.key_literals(&values)?)?
    };
    read(up, table, &partition, &predicate, true).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    #[ignore = "requires a disposable MySQL/TiDB target via AUDIT_BATCH_TEST_TARGET"]
    async fn primary_batch_rejects_changed_values_and_duplicate_keys_with_equal_totals() {
        use sqlx::Executor;
        let mut down = crate::sql_sink::connect(&std::env::var("AUDIT_BATCH_TEST_TARGET").unwrap())
            .await
            .unwrap();
        down.execute("CREATE DATABASE IF NOT EXISTS tidb_cdc")
            .await
            .unwrap();
        let name = format!("audit_batch_{}", uuid::Uuid::new_v4().simple());
        let mut schema: Value =
            serde_json::from_str::<Value>(include_str!("../../tests/fixtures/add-column-job.json"))
                .unwrap()["binlog"]["TableInfo"]
                .clone();
        schema["cols"].as_array_mut().unwrap().truncate(2);
        let mut table = Table::from_value(&schema, "tidb_cdc", &name).unwrap();
        table.audit = ddl_fields(&table).unwrap();
        let result: Result<()> = async {
            // Deliberately omit the physical PK to exercise duplicate defense.
            down.execute(
                format!("CREATE TABLE {}(id BIGINT,v LONGTEXT)", table.qualified).as_str(),
            )
            .await?;
            down.execute(
                format!(
                    "INSERT INTO {} VALUES(1,'same'),(2,'same')",
                    table.qualified
                )
                .as_str(),
            )
            .await?;
            let a = vec![
                (1, serde_json::json!("1")),
                (2, serde_json::json!("73616D65")),
            ];
            let b = vec![
                (1, serde_json::json!("2")),
                (2, serde_json::json!("73616D65")),
            ];
            let ka = vec!["1".to_owned()];
            let kb = vec!["2".to_owned()];
            let rows = [(&a, ka.as_slice()), (&b, kb.as_slice())];
            ensure!(
                primary_batch(&mut down, &table, &rows).await?,
                "valid primary batch rejected"
            );
            down.execute(format!("UPDATE {} SET v='drift' WHERE id=2", table.qualified).as_str())
                .await?;
            ensure!(
                !primary_batch(&mut down, &table, &rows).await?,
                "value drift accepted"
            );
            down.execute(format!("DELETE FROM {} WHERE id=2", table.qualified).as_str())
                .await?;
            down.execute(format!("INSERT INTO {} VALUES(1,'same')", table.qualified).as_str())
                .await?;
            ensure!(
                !primary_batch(&mut down, &table, &rows).await?,
                "duplicate keys compensated for a missing row"
            );
            Ok(())
        }
        .await;
        down.execute(format!("DROP TABLE IF EXISTS {}", table.qualified).as_str())
            .await
            .unwrap();
        result.unwrap();
    }

    #[test]
    fn decimal_comparison_preserves_precision_beyond_float64() {
        assert_eq!(decimal("-000.0000"), "0");
        assert_eq!(
            decimal("+00123456789012345678901234567890.123456789012345678900000000000"),
            "123456789012345678901234567890.1234567890123456789"
        );
        assert_ne!(
            decimal("123456789012345678901234567890.000000000001"),
            decimal("123456789012345678901234567890.000000000002")
        );
    }
}
