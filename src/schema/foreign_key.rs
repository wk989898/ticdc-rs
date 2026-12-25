//! Foreign-key definitions survive schema history and DDL intent replay. Source
//! cascades arrive as row events, so SQL sink sessions disable FK enforcement.
use crate::codec::{quote, Table};
use anyhow::{ensure, Context, Result};
use serde_json::Value;

pub(crate) type MetadataRow = (String, u64, String, String, String, String, String, String);

struct ForeignKey {
    name: String,
    columns: Vec<String>,
    schema: String,
    table: String,
    references: Vec<String>,
    on_delete: Option<&'static str>,
    on_update: Option<&'static str>,
}

fn action(value: &Value) -> Result<Option<&'static str>> {
    Ok(
        match value.as_u64().context("missing foreign-key action")? {
            0 => None,
            1 => Some("RESTRICT"),
            2 => Some("CASCADE"),
            3 => Some("SET NULL"),
            4 => Some("NO ACTION"),
            5 => Some("SET DEFAULT"),
            _ => anyhow::bail!("unknown foreign-key action"),
        },
    )
}

fn names(value: &Value) -> Result<Vec<String>> {
    value
        .as_array()
        .context("missing foreign-key columns")?
        .iter()
        .map(|v| {
            Ok(v["O"]
                .as_str()
                .context("missing foreign-key column name")?
                .to_owned())
        })
        .collect()
}

fn parse(schema: &Value, db: &str) -> Result<Vec<ForeignKey>> {
    let Some(keys) = schema.get("fk_info").filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    keys.as_array()
        .context("invalid foreign-key metadata")?
        .iter()
        .map(|key| {
            ensure!(key["state"] == 5, "foreign key is not public");
            let columns = names(&key["cols"])?;
            let references = names(&key["ref_cols"])?;
            ensure!(
                !columns.is_empty() && columns.len() == references.len(),
                "foreign-key column count mismatch"
            );
            let reference_db = key["ref_schema"]["O"]
                .as_str()
                .context("missing foreign-key reference schema")?;
            Ok(ForeignKey {
                name: key["fk_name"]["O"]
                    .as_str()
                    .context("missing foreign-key name")?
                    .into(),
                columns,
                schema: if reference_db.is_empty() {
                    db
                } else {
                    reference_db
                }
                .into(),
                table: key["ref_table"]["O"]
                    .as_str()
                    .context("missing foreign-key reference table")?
                    .into(),
                references,
                on_delete: action(&key["on_delete"])?,
                on_update: action(&key["on_update"])?,
            })
        })
        .collect()
}

fn sink_schema(schema: &Value) -> std::borrow::Cow<'_, Value> {
    if let Some(keys) = schema.get("ticdc_rs_target_fk_info") {
        let mut target = schema.clone();
        target["fk_info"] = keys.clone();
        std::borrow::Cow::Owned(target)
    } else {
        std::borrow::Cow::Borrowed(schema)
    }
}

pub(crate) fn definitions(schema: &Value, db: &str) -> Result<Vec<String>> {
    let schema = sink_schema(schema);
    Ok(parse(&schema, db)?
        .into_iter()
        .map(|key| {
            let mut definition = format!(
                "CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {}.{} ({})",
                quote(&key.name),
                key.columns
                    .iter()
                    .map(|s| quote(s))
                    .collect::<Vec<_>>()
                    .join(","),
                quote(&key.schema),
                quote(&key.table),
                key.references
                    .iter()
                    .map(|s| quote(s))
                    .collect::<Vec<_>>()
                    .join(","),
            );
            // TiDB retains an omitted action separately from explicit RESTRICT.
            // Preserve that distinction in SHOW CREATE TABLE and schema history.
            for (clause, action) in [("DELETE", key.on_delete), ("UPDATE", key.on_update)] {
                if let Some(action) = action {
                    definition.push_str(&format!(" ON {clause} {action}"));
                }
            }
            definition
        })
        .collect())
}

fn normalize_rule(rule: &str) -> String {
    // MySQL and TiDB expose different names for the same immediate check.
    if rule == "NO ACTION" {
        "RESTRICT"
    } else {
        rule
    }
    .into()
}

pub(crate) fn validate(table: &Table, schema: &Value, rows: Vec<MetadataRow>) -> Result<()> {
    let mut expected = Vec::new();
    for key in parse(&sink_schema(schema), &table.db)? {
        for (i, (column, reference)) in key.columns.iter().zip(&key.references).enumerate() {
            expected.push((
                key.name.clone(),
                i as u64 + 1,
                column.clone(),
                key.schema.clone(),
                key.table.clone(),
                reference.clone(),
                normalize_rule(key.on_delete.unwrap_or("NO ACTION")),
                normalize_rule(key.on_update.unwrap_or("NO ACTION")),
            ));
        }
    }
    let mut actual = rows
        .into_iter()
        .map(
            |(name, position, column, schema, table, reference, delete, update)| {
                (
                    name,
                    position,
                    column,
                    schema,
                    table,
                    reference,
                    normalize_rule(&delete),
                    normalize_rule(&update),
                )
            },
        )
        .collect::<Vec<_>>();
    expected.sort();
    actual.sort();
    ensure!(
        expected == actual,
        "foreign-key definition mismatch: expected {expected:?}, actual {actual:?}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn metadata_keeps_composite_keys_identifiers_and_referential_actions() {
        let mut schema = json!({"fk_info":[{"state":5,"fk_name":{"O":"fk`key"},
            "cols":[{"O":"a"},{"O":"b"}],"ref_cols":[{"O":"c"},{"O":"d`e"}],
            "ref_schema":{"O":"other`db"},"ref_table":{"O":"parent"},"on_delete":2,"on_update":3}]});
        assert_eq!(definitions(&schema,"local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `other``db`.`parent` (`c`,`d``e`) ON DELETE CASCADE ON UPDATE SET NULL"]);
        schema["fk_info"][0]["ref_schema"]["O"] = json!("");
        assert!(definitions(&schema, "local").unwrap()[0].contains("REFERENCES `local`.`parent`"));
        schema["fk_info"][0]["on_update"] = json!(0);
        assert_eq!(definitions(&schema, "local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `local`.`parent` (`c`,`d``e`) ON DELETE CASCADE"]);
        schema["fk_info"][0]["on_delete"] = json!(0);
        schema["fk_info"][0]["on_update"] = json!(2);
        assert_eq!(definitions(&schema, "local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `local`.`parent` (`c`,`d``e`) ON UPDATE CASCADE"]);
        schema["fk_info"][0]["on_update"] = json!(0);
        assert_eq!(definitions(&schema, "local").unwrap(), [
            "CONSTRAINT `fk``key` FOREIGN KEY (`a`,`b`) REFERENCES `local`.`parent` (`c`,`d``e`)"]);
        schema["fk_info"][0]["on_delete"] = json!(1);
        schema["fk_info"][0]["on_update"] = json!(1);
        assert!(definitions(&schema, "local").unwrap()[0]
            .ends_with("ON DELETE RESTRICT ON UPDATE RESTRICT"));
        schema["fk_info"][0]["ref_cols"] = json!([]);
        assert!(definitions(&schema, "local").is_err());
        assert!(definitions(&json!({"fk_info":{}}), "local").is_err());
        assert!(definitions(&json!({}), "local").unwrap().is_empty());
        for (value, expected) in [
            None,
            Some("RESTRICT"),
            Some("CASCADE"),
            Some("SET NULL"),
            Some("NO ACTION"),
            Some("SET DEFAULT"),
        ]
        .iter()
        .enumerate()
        {
            assert_eq!(action(&json!(value)).unwrap(), *expected);
        }
        assert!(action(&json!(6)).is_err());
        assert_eq!(normalize_rule("NO ACTION"), normalize_rule("RESTRICT"));
    }
}
