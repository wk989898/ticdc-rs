use anyhow::{Context, Result};
use serde_json::{json, Value};
#[cfg(test)]
use std::sync::OnceLock;

#[derive(Clone, Debug)]
pub struct Schema {
    pub id: i64,
    pub schema: String,
    pub table: String,
    pub version: u64,
    pub native: Value,
    #[cfg(test)]
    sql: OnceLock<[String; 3]>,
}
fn identifier(name: &str) -> Value {
    json!({"O":name,"L":crate::filter::simple_lowercase(name)})
}
fn mysql_type(name: &str) -> u8 {
    match name
        .replacen("blob", "text", 1)
        .replacen("binary", "char", 1)
        .as_str()
    {
        "tinyint" => 1,
        "smallint" => 2,
        "int" => 3,
        "float" => 4,
        "double" => 5,
        "null" => 6,
        "timestamp" => 7,
        "bigint" => 8,
        "mediumint" => 9,
        "date" => 10,
        "time" => 11,
        "datetime" => 12,
        "year" => 13,
        "varchar" => 15,
        "bit" => 16,
        "vector" => 225,
        "json" => 245,
        "decimal" => 246,
        "enum" => 247,
        "set" => 248,
        "tinytext" => 249,
        "mediumtext" => 250,
        "longtext" => 251,
        "text" => 252,
        "var_string" => 253,
        "char" => 254,
        "geometry" => 255,
        _ => 0,
    }
}
impl Schema {
    pub fn build(wire: &Value) -> Result<Self> {
        let defaults: Value =
            serde_json::from_str(include_str!("../../canal/decoder/metadata-defaults.json"))?;
        let mut native = defaults["table"].clone();
        let schema = wire["schema"]
            .as_str()
            .or_else(|| wire["database"].as_str())
            .unwrap_or_default()
            .to_owned();
        let table = wire["table"].as_str().unwrap_or_default().to_owned();
        let id = wire["tableID"].as_i64().unwrap_or(0);
        let version = wire["version"]
            .as_u64()
            .or_else(|| wire["version"].as_i64().map(|n| n as u64))
            .unwrap_or(0);
        native["id"] = json!(id);
        native["name"] = identifier(&table);
        // ToTiDBTableInfo intentionally omits the separately retained UpdateTS.
        native["cols"] = Value::Null;
        native["index_info"] = Value::Null;
        let empty = Vec::new();
        let indexes = wire["indexes"].as_array().unwrap_or(&empty);
        let mut columns = Vec::new();
        for (offset, raw) in wire["columns"]
            .as_array()
            .unwrap_or(&empty)
            .iter()
            .enumerate()
        {
            let name = raw["name"].as_str().context("Simple column name")?;
            let field = &raw["dataType"];
            let tp = mysql_type(field["mysqlType"].as_str().context("Simple MySQL type")?);
            let charset = field["charset"].as_str().unwrap_or_default();
            let mut flags = u64::from(field["unsigned"] == true) * 32
                | u64::from(field["zerofill"] == true) * 64
                | u64::from(raw["nullable"] != true);
            if charset == "binary"
                && matches!(tp, 7 | 10 | 11 | 12 | 14 | 15 | 225 | 245 | 249..=252 | 254)
            {
                flags |= 128;
            }
            for index in indexes {
                let names = index["columns"].as_array().unwrap_or(&empty);
                if names.iter().any(|n| n == name) {
                    flags |= if index["primary"] == true {
                        2
                    } else if index["unique"] != true {
                        8
                    } else if names.first().is_some_and(|n| n == name) {
                        if names.len() > 1 {
                            8
                        } else {
                            4
                        }
                    } else {
                        0
                    };
                }
            }
            let mut col = defaults["column"].clone();
            col["id"] = json!(offset + 1);
            col["name"] = identifier(name);
            let elements = if field["elements"].as_array().is_some_and(|v| !v.is_empty()) {
                field["elements"].clone()
            } else {
                Value::Null
            };
            col["type"] = json!({"Tp":tp,"Flag":flags,"Flen":field["length"].as_i64().unwrap_or(0),"Decimal":field["decimal"].as_i64().unwrap_or(0),"Charset":charset,"Collate":field["collate"].as_str().unwrap_or_default(),"Elems":elements,"ElemsIsBinaryLit":null,"Array":false});
            if !raw["default"].is_null() {
                let default = &raw["default"];
                if tp == 16 && default.is_number() {
                    let value = default.as_f64().context("Simple BIT default")? as u64;
                    let width = usize::try_from(
                        field["length"]
                            .as_i64()
                            .unwrap_or(0)
                            .checked_add(7)
                            .context("Simple BIT width overflow")?
                            >> 3,
                    )?;
                    anyhow::ensure!(width <= 8, "Simple BIT default width exceeds 64");
                    let bytes = value.to_be_bytes()[8 - width..].to_vec();
                    col["default"] = json!(String::from_utf8_lossy(&bytes));
                    col["default_bit"] = json!(base64::Engine::encode(
                        &base64::engine::general_purpose::STANDARD,
                        &bytes
                    ));
                } else {
                    col["default"] = json!(default
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| default.to_string()));
                    if tp == 16 {
                        use base64::Engine;
                        let bytes = if let Some(raw) = raw["_default_bytes"].as_str() {
                            base64::engine::general_purpose::STANDARD.decode(raw)?
                        } else {
                            default
                                .as_str()
                                .context("Simple BIT default string")?
                                .as_bytes()
                                .to_vec()
                        };
                        col["default_bit"] =
                            json!(base64::engine::general_purpose::STANDARD.encode(bytes));
                    }
                }
            }
            columns.push(col);
        }
        let mut native_indexes = Vec::new();
        for index in indexes {
            let mut result = defaults["index"].clone();
            result["idx_name"] = identifier(index["name"].as_str().unwrap_or_default());
            result["is_unique"] = json!(index["unique"] == true);
            result["is_primary"] = json!(index["primary"] == true);
            result["idx_cols"] = json!(index["columns"]
                .as_array()
                .unwrap_or(&empty)
                .iter()
                .map(|name| {
                    let text = name.as_str().unwrap_or_default();
                    let offset = columns
                        .iter()
                        .position(|c| c["name"]["O"] == text)
                        .unwrap_or(0);
                    json!({"name":identifier(text),"offset":offset,"length":0})
                })
                .collect::<Vec<_>>());
            native_indexes.push(result);
        }
        if !columns.is_empty() {
            native["cols"] = json!(columns);
        }
        if !native_indexes.is_empty() {
            native["index_info"] = json!(native_indexes);
        }
        Ok(Self {
            id,
            schema,
            table,
            version,
            native,
            #[cfg(test)]
            sql: OnceLock::new(),
        })
    }
    #[cfg(test)]
    pub fn pre_sqls(&self) -> &[String; 3] {
        self.sql.get_or_init(|| {
            let target = format!(
                "{}.{}",
                crate::codec::quote(&self.schema),
                crate::codec::quote(&self.table)
            );
            let names = self.native["cols"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|c| crate::codec::quote(c["name"]["O"].as_str().unwrap_or_default()))
                .collect::<Vec<_>>();
            if names.is_empty() {
                let value = format!("%!(EXTRA string={target})");
                return [value.clone(), value.clone(), value];
            }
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
