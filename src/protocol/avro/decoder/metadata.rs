use super::Datum;
use anyhow::{Context, Result};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub(super) struct Metadata {
    pub native: Value,
    #[cfg(test)]
    pub sql: [String; 3],
}
pub(super) fn names(schema: &Value) -> Result<(String, String)> {
    let namespace = schema["namespace"]
        .as_str()
        .context("Avro schema namespace")?;
    let database = namespace
        .split('.')
        .nth(1)
        .context("Avro schema namespace has no database")?;
    Ok((
        database.into(),
        schema["name"].as_str().context("Avro record name")?.into(),
    ))
}
fn identifier(name: &str) -> Value {
    json!({"O":name,"L":crate::filter::simple_lowercase(name)})
}
pub(super) fn holder(field: &Value) -> Result<&Value> {
    let kind = &field["type"];
    let kind = if let Some(union) = kind.as_array() {
        union
            .iter()
            .find(|v| v.is_object())
            .context("Avro union has no column type")?
    } else {
        kind
    };
    kind.get("connect.parameters")
        .context("Avro column has no TiDB type information")
}
pub(super) fn mysql_type(name: &str) -> Result<u64> {
    Ok(match name {
        "INT" | "INT UNSIGNED" => 3,
        "BIGINT" | "BIGINT UNSIGNED" => 8,
        "FLOAT" => 4,
        "DOUBLE" => 5,
        "BIT" => 16,
        "DECIMAL" => 246,
        "TEXT" => 15,
        "BLOB" => 251,
        "ENUM" => 247,
        "SET" => 248,
        "JSON" => 245,
        "DATE" => 10,
        "DATETIME" => 12,
        "TIMESTAMP" => 7,
        "TIME" => 11,
        "YEAR" => 13,
        "TiDBVECTORFloat32" => 225,
        other => anyhow::bail!("unknown Avro TiDB type {other}"),
    })
}
impl Metadata {
    pub fn build(
        id: i64,
        #[cfg(test)] database: &str,
        table: &str,
        schema: &Value,
        key: &BTreeMap<String, Datum>,
    ) -> Result<Self> {
        let defaults: Value =
            serde_json::from_str(include_str!("../../canal/decoder/metadata-defaults.json"))?;
        let mut native = defaults["table"].clone();
        native["id"] = json!(id);
        native["name"] = identifier(table);
        let mut columns = Vec::new();
        let mut indexes = Vec::new();
        #[cfg(test)]
        let mut names = Vec::new();
        for (offset, field) in schema["fields"]
            .as_array()
            .context("Avro schema fields")?
            .iter()
            .enumerate()
        {
            let name = field["name"].as_str().context("Avro schema field name")?;
            if matches!(name, "_tidb_op" | "_ticdc_before") {
                break;
            }
            let tidb = holder(field)?["tidb_type"]
                .as_str()
                .context("Avro TiDB type name")?;
            let mut col = defaults["column"].clone();
            col["id"] = json!(offset);
            col["name"] = identifier(name);
            col["offset"] = json!(0);
            col["state"] = json!(5);
            col["type"] = json!({"Tp":mysql_type(tidb)?,"Flag":if tidb.contains("UNSIGNED"){32}else{0},"Flen":0,"Decimal":0,"Charset":"","Collate":"","Elems":null,"ElemsIsBinaryLit":null,"Array":false});
            columns.push(col);
            #[cfg(test)]
            names.push(crate::codec::quote(name));
            if key.contains_key(name) {
                indexes.push(json!({"name":identifier(name),"offset":0,"length":0}));
            }
        }
        native["cols"] = if columns.is_empty() {
            Value::Null
        } else {
            json!(columns)
        };
        let mut index = defaults["index"].clone();
        index["id"] = json!(0);
        index["idx_name"] = identifier("primary");
        index["is_primary"] = json!(true);
        index["is_unique"] = json!(false);
        index["state"] = json!(5);
        index["idx_cols"] = if indexes.is_empty() {
            Value::Null
        } else {
            json!(indexes)
        };
        native["index_info"] = json!([index]);
        #[cfg(test)]
        let target = format!(
            "{}.{}",
            crate::codec::quote(database),
            crate::codec::quote(table)
        );
        #[cfg(test)]
        let sql = if names.is_empty() {
            let extra = format!("%!(EXTRA string={target})");
            [extra.clone(), extra.clone(), extra]
        } else {
            let columns = names.join(",");
            let placeholders = vec!["?"; names.len()].join(",");
            let assignments = names
                .iter()
                .map(|name| format!("{name} = ?"))
                .collect::<Vec<_>>()
                .join(",");
            [
                format!("INSERT INTO {target} ({columns}) VALUES ({placeholders})"),
                format!("REPLACE INTO {target} ({columns}) VALUES ({placeholders})"),
                format!("UPDATE {target} SET {assignments}"),
            ]
        };
        Ok(Self {
            native,
            #[cfg(test)]
            sql,
        })
    }
}
