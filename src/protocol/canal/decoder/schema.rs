//! Reconstruct the consumer's synthetic TiDB columns from Canal mysqlType.
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
#[cfg(test)]
use std::sync::OnceLock;

#[derive(Clone, Debug)]
pub(super) struct Field {
    pub name: String,
    pub tp: u8,
    pub flags: u64,
    pub length: i64,
    pub fraction: i64,
}

#[derive(Debug)]
pub(super) struct Schema {
    pub id: i64,
    pub schema: String,
    pub table: String,
    pub fields: Vec<Field>,
    pub native: Value,
    #[cfg(test)]
    sql: OnceLock<[String; 3]>,
}

impl Schema {
    #[cfg(test)]
    pub(super) fn pre_sqls(&self) -> &[String; 3] {
        self.sql.get_or_init(|| {
            let target = format!(
                "{}.{}",
                crate::codec::quote(&self.schema),
                crate::codec::quote(&self.table)
            );
            if self.fields.is_empty() {
                // The native empty column schema has no SQL format string;
                // fmt.Sprintf still receives the quoted target argument.
                let extra = format!("%!(EXTRA string={target})");
                return [extra.clone(), extra.clone(), extra];
            }
            let names = self
                .fields
                .iter()
                .map(|field| crate::codec::quote(&field.name))
                .collect::<Vec<_>>();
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
        })
    }
}

fn identifier(name: &str) -> Value {
    json!({"O":name,"L":crate::filter::simple_lowercase(name)})
}

fn basic_type(raw: &str) -> u8 {
    let raw = raw.strip_prefix("unsigned ").unwrap_or(raw);
    let end = raw.find(['(', ' ']).unwrap_or(raw.len());
    let basic = raw[..end]
        .replacen("blob", "text", 1)
        .replacen("binary", "char", 1);
    match basic.as_str() {
        "bit" => 16,
        "text" => 252,
        "date" => 10,
        "datetime" => 12,
        "decimal" => 246,
        "double" => 5,
        "enum" => 247,
        "float" => 4,
        "geometry" => 255,
        "vector" => 225,
        "mediumint" => 9,
        "json" => 245,
        "int" => 3,
        "bigint" => 8,
        "longtext" => 251,
        "mediumtext" => 250,
        "null" => 6,
        "set" => 248,
        "smallint" => 2,
        "char" => 254,
        "time" => 11,
        "timestamp" => 7,
        "tinyint" => 1,
        "tinytext" => 249,
        "varchar" => 15,
        "var_string" => 253,
        "year" => 13,
        _ => 0,
    }
}

fn default_dimensions(tp: u8) -> (i64, i64) {
    match tp {
        16 | 254 => (1, 0),
        1 | 13 => (4, 0),
        2 => (6, 0),
        9 => (9, 0),
        3 => (11, 0),
        8 => (20, 0),
        5 => (22, -1),
        4 => (12, -1),
        246 | 10 | 11 => (10, 0),
        7 | 12 => (19, 0),
        15 | 253 => (5, 0),
        249 => (255, 0),
        252 => (65_535, 0),
        250 => (16_777_215, 0),
        251 | 245 => (4_294_967_295, 0),
        6 => (0, 0),
        247 | 248 => (-1, 0),
        _ => (-1, -1),
    }
}

fn parentheses(raw: &str, last: bool) -> Result<Option<&str>> {
    let end = if last { raw.rfind(')') } else { raw.find(')') };
    let (Some(start), Some(end)) = (raw.find('('), end) else {
        return Ok(None);
    };
    ensure!(start < end, "invalid Canal mysqlType parentheses");
    Ok(Some(&raw[start + 1..end]))
}

fn dimensions(raw: &str, tp: u8) -> Result<(i64, i64)> {
    if raw.starts_with("enum") || raw.starts_with("set") {
        return Ok((0, 0));
    }
    let Some(content) = parentheses(raw, false)? else {
        return Ok(default_dimensions(tp));
    };
    let parts = content.split(',').collect::<Vec<_>>();
    let length = parts[0]
        .parse::<i64>()
        .context("invalid Canal field length")?;
    let fraction = if parts.len() == 2 {
        parts[1]
            .parse::<i64>()
            .context("invalid Canal decimal scale")?
    } else {
        6
    };
    Ok((length, fraction))
}

fn temporal_fraction(raw: &str) -> Result<i64> {
    parentheses(raw, false)?
        .map(|text| {
            text.parse::<i64>()
                .context("invalid Canal temporal precision")
        })
        .unwrap_or(Ok(6))
}

pub(super) fn build(
    id: i64,
    schema: &str,
    table: &str,
    mysql_types: &BTreeMap<String, String>,
    primary_keys: &BTreeSet<String>,
) -> Result<Schema> {
    let defaults: Value = serde_json::from_str(include_str!("metadata-defaults.json"))?;
    let mut metadata = defaults["table"].clone();
    metadata["id"] = json!(id);
    metadata["name"] = identifier(table);
    let mut columns = Vec::with_capacity(mysql_types.len());
    let mut fields = Vec::with_capacity(mysql_types.len());
    let mut index_columns = Vec::new();
    for (offset, (name, raw)) in mysql_types.iter().enumerate() {
        let tp = basic_type(raw);
        let binary = raw.contains("blob") || raw.contains("binary");
        let primary = primary_keys.contains(name);
        let flags = u64::from(binary) * 128
            | u64::from(primary) * 7
            | u64::from(raw.contains("unsigned")) * 32;
        let (length, mut fraction) = dimensions(raw, tp)?;
        if matches!(tp, 7 | 10 | 11 | 12) {
            fraction = temporal_fraction(raw)?;
        }
        let elements = if matches!(tp, 247 | 248) {
            parentheses(raw, true)?.map(|content| {
                // Match the original helper's literal comma split and quote trimming.
                content
                    .split(',')
                    .map(|part| part.trim_matches('\'').to_owned())
                    .collect::<Vec<_>>()
            })
        } else {
            None
        };
        let (mut charset, mut collation) = if binary {
            ("binary", "binary")
        } else {
            ("", "")
        };
        if raw.starts_with("char")
            || raw.starts_with("varchar")
            || raw.contains("text")
            || raw.contains("enum")
            || raw.contains("set")
        {
            charset = "utf8mb4";
            collation = "utf8mb4_bin";
        }
        let column_id = i64::try_from(offset).context("Canal column ID overflow")?;
        let mut column = defaults["column"].clone();
        column["id"] = json!(column_id);
        column["name"] = identifier(name);
        column["type"] = json!({"Tp":tp,"Flag":flags,"Flen":length,"Decimal":fraction,
            "Charset":charset,"Collate":collation,"Elems":elements,"ElemsIsBinaryLit":null,"Array":false});
        columns.push(column);
        if primary {
            index_columns.push(json!({"name":identifier(name),"offset":offset,"length":0}));
        }
        fields.push(Field {
            name: name.clone(),
            tp,
            flags,
            length,
            fraction,
        });
    }
    let primary = !index_columns.is_empty();
    metadata["cols"] = json!(columns);
    metadata["pk_is_handle"] = json!(primary);
    metadata["index_info"] = if primary {
        let mut index = defaults["index"].clone();
        index["idx_cols"] = json!(index_columns);
        json!([index])
    } else {
        json!([])
    };
    Ok(Schema {
        id,
        schema: schema.to_owned(),
        table: table.to_owned(),
        fields,
        native: metadata,
        #[cfg(test)]
        sql: OnceLock::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_mysql_metadata_preserves_all_27_schemas_and_24_type_codes() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/canal-schema-native.json"
        ))
        .unwrap();
        let mut types = BTreeSet::new();
        for case in &cases {
            let mysql_types = serde_json::from_value(case["mysql_types"].clone()).unwrap();
            let keys = serde_json::from_value(case["primary_keys"].clone()).unwrap();
            let actual = build(
                case["id"].as_i64().unwrap(),
                case["schema"].as_str().unwrap(),
                case["table"].as_str().unwrap(),
                &mysql_types,
                &keys,
            )
            .unwrap();
            assert_eq!(actual.native, case["native"], "{}", case["root"]);
            assert_eq!(
                actual.fields.len(),
                actual.native["cols"].as_array().unwrap().len()
            );
            for field in actual.fields {
                types.insert(field.tp);
            }
        }
        assert_eq!(cases.len(), 27);
        assert_eq!(types.len(), 24);
        println!("CANAL_NATIVE_SCHEMAS 27 schemas;24 MySQL type codes");
    }
}
